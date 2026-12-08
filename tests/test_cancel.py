import asyncio
import base64
import json
import os
import signal
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from commit_journal.journal import Journal, Rejected
from commit_journal.pipes import PipeConnection, PipeLoop, attach
from commit_journal.protocol import Client, Service, append_request, encode
from tests.support import (CANCEL_APPENDS, CANCEL_CANCELATIONS, Server,
                           cancel_request, cancel_workload_inputs,
                           mixed_cancel_round, socket_has_data, transport)
from tests.test_journal import transactions


def wait_for_data(client, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if socket_has_data(client, 0.05):
            return True
    return False


class InProcessService:
    """Runs the real asyncio Service in a worker thread, with a threading.Event
    barrier so a single in-flight append can be parked before its durable commit
    while the event loop keeps admitting later requests."""

    def __init__(self, directory, target=65536):
        self.directory = directory
        self.target = target
        self.release = threading.Event()
        self.entered = threading.Event()
        self.pipe_clients = []
        self.pipe_pairs = []
        self.pipe_tasks = []

    def barrier(self, phase, sequence):
        if phase == 'before-publish' and sequence == 1:
            self.entered.set()
            self.release.wait(timeout=15)

    def __enter__(self):
        self.journal = Journal(self.directory, self.target, self.barrier)
        self.stop = asyncio.Event()
        self.service = Service(self.journal, self.stop)
        self.loop = asyncio.new_event_loop()
        if transport() != 'tcp':
            self.loop = PipeLoop()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        self.ready_event = threading.Event()
        self.loop.call_soon_threadsafe(self._start)
        if not self.ready_event.wait(10):
            raise TimeoutError('in-process service did not start')
        return self

    def _run(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def _start(self):
        async def boot():
            self.worker = asyncio.create_task(self.service.work())
            if transport() == 'tcp':
                self.server = await asyncio.start_server(self.service.handle, '127.0.0.1', 0,
                                                         limit=65536)
                self.port = self.server.sockets[0].getsockname()[1]
            else:
                self.server = None
                for _ in range(4):
                    request_read, request_write = os.pipe()
                    response_read, response_write = os.pipe()
                    self.pipe_pairs.append((request_read, response_write))
                    self.pipe_clients.append((response_read, request_write))
                    self.pipe_tasks.append(
                        await attach(request_read, response_write, self.service.handle, 65536))
            self.ready_event.set()
        self.loop.create_task(boot())

    def client(self, timeout=10):
        if transport() == 'tcp':
            return Client(self.port, timeout)
        return Client(PipeConnection(*self.pipe_clients.pop()), timeout)

    def __exit__(self, *args):
        # The worker may be parked at the test barrier inside a journal call;
        # release it before asking the queue to drain and stop.
        self.release.set()

        async def shutdown():
            self.stop.set()
            if self.server is not None:
                self.server.close()
                await self.server.wait_closed()
            handlers = [task for task in asyncio.all_tasks()
                        if task is not asyncio.current_task() and task is not self.worker]
            for task in handlers:
                task.cancel()
            await asyncio.gather(*handlers, return_exceptions=True)
            await self.service.queue.put(None)
            await self.worker
            self.loop.call_soon(self.loop.stop)
        fut = asyncio.run_coroutine_threadsafe(shutdown(), self.loop)
        fut.result(timeout=10)
        self.thread.join(timeout=5)
        self.loop.close()
        self.journal.close()


class CancelSemanticsTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-cancel-')
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name) / 'wal'

    def test_cancel_before_append_blocks_all_later_appends(self):
        with Server(self.directory) as server, server.client() as client:
            self.assertEqual(client.call(cancel_request('b')), {'ok': True, 'canceled': True})
            # Idempotent: same ID, same conclusion, no sequence consumed.
            self.assertEqual(client.call(cancel_request('b')), {'ok': True, 'canceled': True})
            rejected = client.call(append_request('b', [b'original']))
            self.assertFalse(rejected['ok'])
            rejected = client.call(append_request('b', [b'different', b'payload']))
            self.assertFalse(rejected['ok'])
            first = client.call(append_request('a', [b'one']))
            self.assertEqual(first, {'ok': True, 'sequence': 1})
            # A canceled ID still cannot be used after other commits.
            self.assertFalse(client.call(append_request('b', [b'late']))['ok'])
            rows, upper = transactions(client)
            self.assertEqual(upper, 1)
            self.assertEqual([row['id'] for row in rows], ['a'])
            self.assertEqual(client.call({'op': 'status'})['sequence'], 1)

    def test_cancel_committed_id_refused_and_retries_preserve_outcome(self):
        with Server(self.directory) as server, server.client() as client:
            records = [b'keep']
            self.assertEqual(client.call(append_request('t', records))['sequence'], 1)
            refused = client.call(cancel_request('t'))
            self.assertFalse(refused['ok'])
            # Same-content retry still returns the original sequence.
            self.assertEqual(client.call(append_request('t', records))['sequence'], 1)
            # Different-content retry remains refused.
            self.assertFalse(client.call(append_request('t', [b'other']))['ok'])

    def test_cancel_does_not_consume_sequence_or_replay_record(self):
        with Server(self.directory) as server, server.client() as client:
            client.call(cancel_request('x'))
            client.call(cancel_request('y'))
            self.assertEqual(client.call(append_request('z', [b'v']))['sequence'], 1)
            rows, upper = transactions(client)
            self.assertEqual(upper, 1)
            self.assertEqual([row['id'] for row in rows], ['z'])

    def test_cancel_request_validation(self):
        with Server(self.directory) as server, server.client() as client:
            for bad in ({'op': 'cancel'}, {'op': 'cancel', 'id': ''},
                        {'op': 'cancel', 'id': 7}):
                self.assertFalse(client.call(bad)['ok'])

    def test_cancel_persists_with_checkpoint_and_old_directories(self):
        with Server(self.directory) as server, server.client() as client:
            client.call(append_request('keep', [b'k']))
            client.call(cancel_request('gone'))
            client.call({'op': 'checkpoint'})
        # Reopen: durable cancel survives, checkpoint index still valid.
        with Server(self.directory) as server, server.client() as client:
            self.assertEqual(client.call(cancel_request('gone')), {'ok': True, 'canceled': True})
            self.assertFalse(client.call(append_request('gone', [b'no']))['ok'])
            rows, upper = transactions(client)
            self.assertEqual([row['id'] for row in rows], ['keep'])
            self.assertEqual(client.call(append_request('next', [b'n']))['sequence'], 2)


class InterleavingTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-interleave-')
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name) / 'wal'

    def test_cancel_overtakes_waiting_append_without_sequence(self):
        with InProcessService(self.directory) as service:
            conn_a = service.client()
            conn_b = service.client()
            conn_c = service.client()

            # A's append reaches the worker and parks at the pre-commit barrier.
            conn_a.sock.sendall(encode(append_request('A', [b'aaa'])))
            self.assertTrue(service.entered.wait(8), 'A never reached the commit barrier')

            # B's full append request is then admitted and waits behind A.
            conn_b.sock.sendall(encode(append_request('B', [b'bbb'])))
            time.sleep(0.2)
            self.assertFalse(socket_has_data(conn_b), 'B was answered while A was paused')

            # The third connection requests cancellation of B while A is parked.
            cancel_started = time.monotonic()
            conn_c.sock.sendall(encode(cancel_request('B')))
            time.sleep(0.2)
            b_during_pause = socket_has_data(conn_b)
            c_during_pause = socket_has_data(conn_c)

            # No final answer can be delivered while the single writer is parked.
            self.assertFalse(b_during_pause, 'B received a final reply during the A pause')
            self.assertFalse(c_during_pause, 'cancel completed durably while A was paused')

            service.release.set()
            self.assertTrue(wait_for_data(conn_a), 'A never answered after resume')
            a_reply = json.loads(conn_a.reader.readline())
            self.assertEqual(a_reply, {'ok': True, 'sequence': 1})

            # Both queued requests settle after resume; capture the actual order.
            self.assertTrue(wait_for_data(conn_b), 'B append never answered')
            b_reply = json.loads(conn_b.reader.readline())
            self.assertTrue(wait_for_data(conn_c), 'B cancel never answered')
            c_reply = json.loads(conn_c.reader.readline())
            cancel_finished = time.monotonic()

            self.assertFalse(b_reply['ok'], f'waiting append must lose to cancel: {b_reply}')
            self.assertEqual(c_reply, {'ok': True, 'canceled': True})
            self.assertGreaterEqual(cancel_finished, cancel_started)

            # Re-cancel gives the same conclusion; B can never be appended.
            self.assertEqual(conn_c.call(cancel_request('B')), {'ok': True, 'canceled': True})
            self.assertFalse(conn_c.call(append_request('B', [b'bbb']))['ok'])
            self.assertFalse(conn_c.call(append_request('B', [b'other']))['ok'])

            # Checkpoint once the cancel is durable: only A is committed so far.
            self.assertEqual(conn_c.call({'op': 'checkpoint'})['sequence'], 1)
            # Replay from the beginning shows only A; B produced no record.
            rows, upper = transactions(conn_c, 1)
            self.assertEqual(upper, 1)
            self.assertEqual([(row['sequence'], row['id']) for row in rows], [(1, 'A')])

            # A remains retryable with its original sequence even after the cancel.
            self.assertEqual(conn_c.call(append_request('A', [b'aaa'])),
                             {'ok': True, 'sequence': 1})

            # B never consumed a sequence: a brand-new ID takes the sequence
            # immediately after A.
            self.assertEqual(conn_c.call(append_request('C', [b'ccc'])),
                             {'ok': True, 'sequence': 2})
            rows, upper = transactions(conn_c)
            self.assertEqual(upper, 2)
            self.assertEqual([(row['sequence'], row['id']) for row in rows],
                             [(1, 'A'), (2, 'C')])
            for conn in (conn_a, conn_b, conn_c):
                conn.reader.close()
                conn.sock.close()

    def test_disconnecting_waiting_writer_does_not_change_cancel_outcome(self):
        with InProcessService(self.directory) as service:
            conn_a = service.client()
            conn_b = service.client()
            conn_c = service.client()
            conn_a.sock.sendall(encode(append_request('A', [b'aaa'])))
            self.assertTrue(service.entered.wait(8))
            conn_b.sock.sendall(encode(append_request('B', [b'bbb'])))
            time.sleep(0.2)
            conn_b.reader.close()
            conn_b.sock.close()
            conn_c.sock.sendall(encode(cancel_request('B')))
            time.sleep(0.2)
            service.release.set()
            self.assertTrue(wait_for_data(conn_a))
            self.assertEqual(json.loads(conn_a.reader.readline())['sequence'], 1)
            self.assertTrue(wait_for_data(conn_c))
            self.assertEqual(json.loads(conn_c.reader.readline()),
                             {'ok': True, 'canceled': True})
            # Even with a fresh connection and the original ID, B stays dead.
            with service.client() as retry:
                self.assertFalse(retry.call(append_request('B', [b'bbb']))['ok'])
                self.assertEqual(retry.call(cancel_request('B')),
                                 {'ok': True, 'canceled': True})
            conn_a.reader.close()
            conn_a.sock.close()
            conn_c.reader.close()
            conn_c.sock.close()


class CancelKillTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-kill-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.directory = self.root / 'wal'
        self.marker = self.root / 'barrier'

    def _wait_stopped(self, server):
        deadline = time.monotonic() + 8
        while True:
            stopped = os.waitid(os.P_PID, server.process.pid,
                                os.WSTOPPED | os.WNOWAIT | os.WNOHANG)
            if stopped:
                self.assertEqual(stopped.si_status, signal.SIGSTOP)
                return
            if time.monotonic() >= deadline:
                server.finish(signal.SIGKILL)
                self.fail('cancel barrier timeout')
            time.sleep(0.005)

    def check_kill(self, phase, durable):
        with Server(self.directory) as server, server.client() as client:
            self.assertEqual(client.call(append_request('committed', [b'c']))['sequence'], 1)
        barrier = f'{phase}:0:{self.marker}'
        with Server(self.directory, barrier=barrier) as server:
            with server.client() as client:
                client.sock.sendall(encode(cancel_request('pending')))
                self._wait_stopped(server)
                try:
                    self.assertEqual(self.marker.read_text(), f'{phase} 0\n')
                    cancel_present = (self.directory / 'cancel').exists()
                    self.assertEqual(cancel_present, durable)
                finally:
                    self.assertEqual(server.finish(signal.SIGKILL), -signal.SIGKILL)
                self.assertEqual(client.reader.readline(), b'')
        with Server(self.directory) as server, server.client() as client:
            # Previously confirmed transactions remain replayable and retryable.
            rows, upper = transactions(client)
            self.assertEqual(upper, 1)
            self.assertEqual(rows[0]['id'], 'committed')
            self.assertEqual(client.call(append_request('committed', [b'c']))['sequence'], 1)

            if durable:
                # Re-cancel confirms the original durable result; append stays refused.
                self.assertEqual(client.call(cancel_request('pending')),
                                 {'ok': True, 'canceled': True})
                self.assertFalse(client.call(append_request('pending', [b'p']))['ok'])
            else:
                # The ID was never durable-canceled: append is still allowed.
                self.assertEqual(client.call(append_request('pending', [b'p']))['sequence'], 2)

            # New transactions continue to be accepted. When the kill predated
            # durability, 'pending' just claimed sequence 2; otherwise 'after' does.
            next_sequence = 3 if not durable else 2
            self.assertEqual(client.call(append_request('after', [b'a']))['sequence'],
                             next_sequence)
            self.assertEqual(client.call(cancel_request('future'))['ok'], True)
            self.assertFalse(client.call(append_request('future', [b'f']))['ok'])

    def test_kill_before_cancel_is_durable(self):
        self.check_kill('cancel-before-publish', False)

    def test_kill_after_cancel_durable_before_reply(self):
        self.check_kill('cancel-after-publish', True)


class MixedCancelWorkloadTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-mixed-')
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name) / 'wal'
        self.inputs = cancel_workload_inputs()

    def test_full_mixed_round_and_reopen_followups(self):
        with Server(self.directory) as server:
            stats = mixed_cancel_round(server, self.inputs)
        self.assertEqual(server.process.returncode, 0)
        self.assertEqual(stats['append_failures'], 0)
        self.assertEqual(stats['append_timeouts'], 0)
        self.assertEqual(stats['append_resends'], 0)
        self.assertEqual(stats['cancel_failures'], 0)
        self.assertEqual(stats['cancel_timeouts'], 0)
        self.assertEqual(stats['cancel_resends'], 0)

        with Server(self.directory) as server, server.client() as client:
            rows, upper = transactions(client)
            self.assertEqual(upper, CANCEL_APPENDS)
            self.assertEqual([row['sequence'] for row in rows],
                             list(range(1, CANCEL_APPENDS + 1)))
            by_id = {row['id']: row for row in rows}
            for index in range(CANCEL_APPENDS):
                row = by_id[f'append-{index}']
                self.assertEqual(
                    [base64.b64decode(value) for value in row['records']],
                    self.inputs[index])
            self.assertFalse(any(row['id'].startswith('cancel-') for row in rows))

            # Every canceled ID is refused, including with different records.
            for index in range(CANCEL_CANCELATIONS):
                refused = client.call(append_request(f'cancel-{index}', [b'stranger']))
                self.assertFalse(refused['ok'], index)
            # A brand-new ID takes the sequence immediately after the 1024 appends.
            self.assertEqual(client.call(append_request('brand-new', [b'n'])),
                             {'ok': True, 'sequence': CANCEL_APPENDS + 1})


class JournalCancelUnitTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-unit-')
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name) / 'wal'

    def test_capacity_rejection_leaves_cancel_state_intact(self):
        journal = Journal(self.directory, 65536)
        self.addCleanup(journal.close)
        self.assertTrue(journal.cancel(b'gone'))
        before = {path.name: path.read_bytes() for path in self.directory.iterdir()}
        with self.assertRaises(Rejected):
            with patch('commit_journal.journal.CAPACITY', journal.used):
                journal.cancel(b'no-room')
        self.assertEqual(before, {path.name: path.read_bytes()
                                  for path in self.directory.iterdir()})
        self.assertTrue(journal.cancel(b'gone'))
        with self.assertRaises(Rejected):
            journal.append(b'gone', [b'x'])

    def test_recovery_rejects_cancel_committed_intersection(self):
        from commit_journal.journal import U32, seal
        journal = Journal(self.directory, 65536)
        self.addCleanup(journal.close)
        journal.append(b'same', [b'x'])
        journal.close()
        # Forge a durable cancel file naming a committed ID, as torn storage would.
        payload = U32.pack(1) + U32.pack(4) + b'same'
        journal._publish('cancel', seal(b'CNCL', 0, payload))
        with self.assertRaises(Exception):
            Journal(self.directory, 65536)


if __name__ == '__main__':
    unittest.main()
