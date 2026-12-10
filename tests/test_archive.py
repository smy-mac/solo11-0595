import base64
import json
import os
import random
import signal
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from commit_journal.journal import Corruption, Journal, Rejected
from commit_journal.protocol import append_request, encode
from tests.support import Server
from tests.test_journal import transactions

SEED = 18041
CLIENTS = 2
PER_CLIENT = 256
BATCH = 4
RECORD_SIZE = 128
TOTAL = CLIENTS * PER_CLIENT
WARMUP = 1
REPETITIONS = 3
ROUND_TIMEOUT = 120


def consume(client, name):
    return client.call({'op': 'consume', 'name': name})


def confirm(client, name, sequence):
    return client.call({'op': 'confirm', 'name': name, 'sequence': sequence})


def read(client, name, limit=None):
    request = {'op': 'read', 'name': name}
    if limit is not None:
        request['limit'] = limit
    responses = list(client.responses(request))
    if not responses[-1]['ok'] or responses[-1]['type'] != 'end':
        raise AssertionError(responses[-1])
    return responses[:-1], responses[-1]['sequence']


def close(client):
    client.__exit__(None, None, None)


def workload_inputs():
    generator = random.Random(SEED)
    return [[[generator.randbytes(RECORD_SIZE) for _ in range(BATCH)]
             for _ in range(PER_CLIENT)] for _ in range(CLIENTS)]


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-archive-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.data = self.root / 'wal'

    def test_consumer_session_edges(self):
        with Server(self.data) as server:
            client, other = server.client(), server.client()
            try:
                # reading or confirming without a session is rejected
                self.assertFalse(client.call({'op': 'read', 'name': 'archiver'})['ok'])
                self.assertFalse(confirm(client, 'archiver', 1)['ok'])
                # invalid requests
                self.assertFalse(client.call({'op': 'consume'})['ok'])
                self.assertFalse(client.call({'op': 'consume', 'name': ''})['ok'])
                self.assertFalse(client.call({'op': 'consume', 'name': 5})['ok'])
                # a new consumer starts at sequence 1
                self.assertEqual(consume(client, 'archiver'), {'ok': True, 'sequence': 0})
                for i in (1, 2):
                    self.assertEqual(client.call(append_request(f'tx-{i}', [bytes([i])]))['sequence'], i)
                rows, _ = read(client, 'archiver', limit=1)
                self.assertEqual([row['sequence'] for row in rows], [1])
                self.assertEqual(rows[0]['id'], 'tx-1')
                # confirmation beyond the delivered prefix is explicitly rejected
                denied = confirm(client, 'archiver', 2)
                self.assertFalse(denied['ok'])
                self.assertIn('delivered', denied['error'])
                self.assertEqual(confirm(client, 'archiver', 1), {'ok': True, 'sequence': 1})
                # a duplicate confirmation does not move the position back
                self.assertEqual(confirm(client, 'archiver', 1), {'ok': True, 'sequence': 1})
                rows, _ = read(client, 'archiver')
                self.assertEqual([row['sequence'] for row in rows], [2])
                self.assertEqual(confirm(client, 'archiver', 2), {'ok': True, 'sequence': 2})
                self.assertEqual(confirm(client, 'archiver', 1), {'ok': True, 'sequence': 2})
                # another connection cannot drive the session
                self.assertFalse(confirm(other, 'archiver', 2)['ok'])
                self.assertFalse(other.call({'op': 'read', 'name': 'archiver'})['ok'])
                # invalid limit and sequence types
                self.assertFalse(client.call({'op': 'read', 'name': 'archiver', 'limit': 0})['ok'])
                self.assertFalse(client.call({'op': 'read', 'name': 'archiver', 'limit': True})['ok'])
                self.assertFalse(client.call({'op': 'confirm', 'name': 'archiver', 'sequence': 0})['ok'])
                self.assertFalse(client.call({'op': 'confirm', 'name': 'archiver', 'sequence': '2'})['ok'])
                # consumption does not allocate transaction sequences
                self.assertEqual(client.call(append_request('tx-3', [b'\x03']))['sequence'], 3)
                # a second name tracks its own independent position
                self.assertEqual(consume(other, 'audit'), {'ok': True, 'sequence': 0})
                rows, _ = read(other, 'audit', limit=2)
                self.assertEqual([row['sequence'] for row in rows], [1, 2])
                # a takeover fences the previous session even while it is online
                self.assertEqual(consume(other, 'archiver'), {'ok': True, 'sequence': 2})
                self.assertFalse(confirm(client, 'archiver', 3)['ok'])
            finally:
                close(client)
                close(other)
            # after the owner disconnects, a fresh connection takes over and
            # continues after the durable confirmed position
            with server.client() as fresh:
                self.assertEqual(consume(fresh, 'archiver'), {'ok': True, 'sequence': 2})
                rows, _ = read(fresh, 'archiver')
                self.assertEqual([row['sequence'] for row in rows], [3])
                self.assertEqual(confirm(fresh, 'archiver', 3), {'ok': True, 'sequence': 3})

    def test_takeover_handoff_overlap(self):
        batches = [[b'a'], [b'b'], [b'c']]
        with Server(self.data) as server:
            writer, alpha, beta = server.client(), server.client(), server.client()
            try:
                for i, records in enumerate(batches, 1):
                    self.assertEqual(writer.call(append_request(f'tx-{i}', records))['sequence'], i)
                self.assertEqual(consume(alpha, 'archiver'), {'ok': True, 'sequence': 0})
                rows, _ = read(alpha, 'archiver', limit=1)
                self.assertEqual([row['sequence'] for row in rows], [1])
                self.assertEqual(confirm(alpha, 'archiver', 1), {'ok': True, 'sequence': 1})
                rows, _ = read(alpha, 'archiver', limit=1)
                self.assertEqual([row['sequence'] for row in rows], [2])
                # Alpha's confirmation of transaction 2 is on the wire, not yet
                # durable and unanswered, when beta takes over the same name.
                alpha.sock.sendall(encode({'op': 'confirm', 'name': 'archiver', 'sequence': 2}))
                beta.sock.sendall(encode({'op': 'consume', 'name': 'archiver'}))
                alpha_reply = json.loads(alpha.reader.readline())
                beta_reply = json.loads(beta.reader.readline())
                self.assertTrue(beta_reply['ok'])
                # The overlap is serialized one way or the other; the caller
                # tells from the replies whether transaction 2 became durable.
                self.assertEqual(alpha_reply['ok'], beta_reply['sequence'] == 2)
                if alpha_reply['ok']:
                    self.assertEqual(alpha_reply['sequence'], 2)
                else:
                    self.assertIn('superseded', alpha_reply['error'])
                rows, _ = read(beta, 'archiver')
                first = rows[0]['sequence']
                self.assertEqual(first, beta_reply['sequence'] + 1)
                # transaction 1 was confirmed to alpha and never needs a redo
                self.assertGreaterEqual(first, 2)
                delivered = {row['sequence']: row for row in rows}
                self.assertEqual(delivered[first]['id'], f'tx-{first}')
                if first == 2:
                    # not durable: beta re-reads transaction 2 and confirms it
                    self.assertEqual(confirm(beta, 'archiver', 2), {'ok': True, 'sequence': 2})
                self.assertIn(3, delivered)
                self.assertEqual(delivered[3]['id'], 'tx-3')
                self.assertEqual(confirm(beta, 'archiver', 3), {'ok': True, 'sequence': 3})
                # the displaced session can no longer advance progress
                self.assertFalse(confirm(alpha, 'archiver', 3)['ok'])
                self.assertFalse(confirm(alpha, 'archiver', 1)['ok'])
                self.assertFalse(alpha.call({'op': 'read', 'name': 'archiver'})['ok'])
            finally:
                close(writer)
                close(alpha)
                close(beta)

    def check_archive_kill(self, phase, confirmed_after):
        marker = self.root / f'barrier-{phase}'
        batches = [[b'r1'], [b'r2'], [b'r3']]
        with Server(self.data, barrier=f'{phase}:2:{marker}') as server:
            client = server.client()
            try:
                for i, records in enumerate(batches, 1):
                    self.assertEqual(client.call(append_request(f'tx-{i}', records))['sequence'], i)
                self.assertEqual(consume(client, 'archiver'), {'ok': True, 'sequence': 0})
                rows, _ = read(client, 'archiver', limit=1)
                self.assertEqual([row['sequence'] for row in rows], [1])
                self.assertEqual(confirm(client, 'archiver', 1), {'ok': True, 'sequence': 1})
                rows, _ = read(client, 'archiver', limit=1)
                self.assertEqual([row['sequence'] for row in rows], [2])
                client.sock.sendall(encode({'op': 'confirm', 'name': 'archiver', 'sequence': 2}))
                deadline = time.monotonic() + 8
                while True:
                    stopped = os.waitid(os.P_PID, server.process.pid,
                                        os.WSTOPPED | os.WNOWAIT | os.WNOHANG)
                    if stopped:
                        self.assertEqual(stopped.si_status, signal.SIGSTOP)
                        break
                    if time.monotonic() >= deadline:
                        server.finish(signal.SIGKILL)
                        self.fail('archive barrier timeout')
                    time.sleep(0.005)
                self.assertEqual(marker.read_text(), f'{phase} 2\n')
                self.assertEqual(server.finish(signal.SIGKILL), -signal.SIGKILL)
            finally:
                close(client)
        with Server(self.data) as server, server.client() as client:
            # the successor continues after the durably confirmed position
            self.assertEqual(consume(client, 'archiver'), {'ok': True, 'sequence': confirmed_after})
            rows, _ = read(client, 'archiver')
            self.assertEqual([row['sequence'] for row in rows],
                             list(range(confirmed_after + 1, 4)))
            self.assertEqual([row['id'] for row in rows],
                             [f'tx-{i}' for i in range(confirmed_after + 1, 4)])
            self.assertEqual(confirm(client, 'archiver', 3), {'ok': True, 'sequence': 3})
            # a new append lands at sequence 4 and is delivered and confirmed
            self.assertEqual(client.call(append_request('tx-4', [b'r4']))['sequence'], 4)
            rows, _ = read(client, 'archiver')
            self.assertEqual([(row['sequence'], row['id']) for row in rows], [(4, 'tx-4')])
            self.assertEqual(confirm(client, 'archiver', 4), {'ok': True, 'sequence': 4})
            # plain replay still serves all four transactions
            seen, upper = transactions(client)
            self.assertEqual(upper, 4)
            self.assertEqual([row['sequence'] for row in seen], [1, 2, 3, 4])
            self.assertEqual([row['id'] for row in seen], ['tx-1', 'tx-2', 'tx-3', 'tx-4'])
            self.assertEqual([[base64.b64decode(value) for value in row['records']]
                              for row in seen], batches + [[b'r4']])
            # identical retries return the original sequences
            for i, records in enumerate(batches, 1):
                self.assertEqual(client.call(append_request(f'tx-{i}', records))['sequence'], i)

    def test_kill_before_archive_publish_loses_confirmation(self):
        # killed before the confirmation of 2 became durable: resume from 2
        self.check_archive_kill('before-archive-publish', 1)

    def test_kill_after_archive_publish_loses_reply(self):
        # killed after the confirmation of 2 was durable but before the reply
        self.check_archive_kill('after-archive-publish', 2)

    def test_confirm_capacity_registry_and_recovery(self):
        journal = Journal(self.data, 65536)
        try:
            self.assertEqual(journal.append(b'one', [b'x']), 1)
            self.assertEqual(journal.confirm(b'archiver', 1), 1)
            self.assertEqual(journal.confirm(b'archiver', 1), 1)
            with self.assertRaisesRegex(Rejected, 'committed prefix'):
                journal.confirm(b'archiver', 2)
            self.assertEqual(journal.append(b'two', [b'y']), 2)
            before = {path.name: path.read_bytes() for path in self.data.iterdir()}
            with patch('commit_journal.journal.CAPACITY', journal.used):
                with self.assertRaisesRegex(Rejected, 'capacity'):
                    journal.confirm(b'second-consumer', 2)
            self.assertEqual(before, {path.name: path.read_bytes() for path in self.data.iterdir()})
            journal.close()
            journal = Journal(self.data, 65536)
            self.assertEqual(journal.consumers_confirmed, {b'archiver': 1})
            self.assertEqual(journal.confirm(b'archiver', 2), 2)
            journal.close()
            # a corrupt registry refuses startup and an orphan staging file
            # left by an interrupted publication is removed
            path = self.data / 'consumers'
            data = path.read_bytes()
            path.write_bytes(data[:-1])
            with self.assertRaisesRegex(Corruption, 'consumers'):
                Journal(self.data, 65536)
            path.write_bytes(data)
            (self.data / 'consumers.tmp').write_bytes(b'abandoned staging')
            journal = Journal(self.data, 65536)
            self.assertEqual(journal.consumers_confirmed, {b'archiver': 2})
            self.assertFalse((self.data / 'consumers.tmp').exists())
        finally:
            journal.close()


class ArchiveLoadTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-load-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def archive_round(self, directory, inputs):
        deadline = time.monotonic() + ROUND_TIMEOUT
        stats = {'failures': 0, 'timeouts': 0, 'resends': 0}
        committed, delivered, errors = {}, {}, []
        gate = threading.Barrier(CLIENTS + 1)

        def writer(server, worker):
            client = None
            try:
                client = server.client(timeout=10)
                gate.wait(timeout=10)
                for index in range(PER_CLIENT):
                    txid = f'{worker}-{index}'
                    request = append_request(txid, inputs[worker][index])
                    attempts = 0
                    while True:
                        if time.monotonic() >= deadline:
                            raise AssertionError('performance round timed out')
                        try:
                            reply = client.call(request)
                        except (TimeoutError, EOFError, OSError):
                            # uncertain outcome: resend the same ID and bytes
                            stats['timeouts'] += 1
                            stats['resends'] += 1
                            attempts += 1
                            if attempts > 3:
                                raise
                            close(client)
                            client = server.client(timeout=10)
                            continue
                        break
                    if not reply.get('ok'):
                        stats['failures'] += 1
                        raise AssertionError(f'append rejected: {reply}')
                    committed[reply['sequence']] = (txid, inputs[worker][index])
            except BaseException as exc:
                errors.append(exc)
            finally:
                if client is not None:
                    close(client)

        def archiver(server):
            try:
                with server.client(timeout=10) as client:
                    gate.wait(timeout=10)
                    reply = consume(client, 'archiver')
                    if reply != {'ok': True, 'sequence': 0}:
                        raise AssertionError(f'unexpected takeover reply: {reply}')
                    confirmed, expected = 0, 1
                    while confirmed < TOTAL:
                        if time.monotonic() >= deadline:
                            raise AssertionError('archiver round timed out')
                        rows, _ = read(client, 'archiver')
                        for row in rows:
                            if row['sequence'] != expected:
                                raise AssertionError(
                                    f'delivery gap: {row["sequence"]} != {expected}')
                            delivered[row['sequence']] = (
                                row['id'], [base64.b64decode(value) for value in row['records']])
                            expected += 1
                        if rows:
                            reply = confirm(client, 'archiver', rows[-1]['sequence'])
                            if not reply.get('ok'):
                                raise AssertionError(f'confirm rejected: {reply}')
                            confirmed = reply['sequence']
                        else:
                            time.sleep(0.002)
            except BaseException as exc:
                errors.append(exc)

        with Server(directory) as server:
            threads = [threading.Thread(target=writer, args=(server, worker))
                       for worker in range(CLIENTS)]
            threads.append(threading.Thread(target=archiver, args=(server,)))
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(max(0.0, deadline - time.monotonic()) + 30)
            for thread in threads:
                if thread.is_alive():
                    raise AssertionError('round thread did not finish')
            if errors:
                raise errors[0]
            self.assertEqual(stats, {'failures': 0, 'timeouts': 0, 'resends': 0})
            self.assertEqual(sorted(committed), list(range(1, TOTAL + 1)))
            self.assertEqual(delivered, committed)
            with server.client() as client:
                self.assertEqual(client.call({'op': 'status'})['sequence'], TOTAL)
        # after a reopen the confirmed position is intact and the successor
        # picks up the next transaction at TOTAL + 1
        with Server(directory) as server, server.client() as client:
            self.assertEqual(consume(client, 'archiver'), {'ok': True, 'sequence': TOTAL})
            self.assertEqual(client.call(append_request('post-round', [b'post']))['sequence'],
                             TOTAL + 1)
            rows, _ = read(client, 'archiver')
            self.assertEqual([(row['sequence'], row['id']) for row in rows],
                             [(TOTAL + 1, 'post-round')])
            self.assertEqual(confirm(client, 'archiver', TOTAL + 1),
                             {'ok': True, 'sequence': TOTAL + 1})
        return stats

    def test_archive_load_during_backlog(self):
        inputs = workload_inputs()
        for index in range(WARMUP + REPETITIONS):
            stats = self.archive_round(self.root / f'load-{index}', inputs)
            print(json.dumps({'round': index, 'warmup': index < WARMUP, **stats}), flush=True)
