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
from commit_journal.pipes import PipeLoop
from commit_journal.protocol import MAX_PENDING, Service, append_request, encode
from tests.support import Server, transport


def transactions(client, first=1):
    responses = list(client.responses({'op': 'replay', 'from': first}))
    if not responses[-1]['ok'] or responses[-1]['type'] != 'end':
        raise AssertionError(responses[-1])
    return responses[:-1], responses[-1]['sequence']


class JournalTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='cj-test-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.data = self.root / 'wal'

    def test_cli_retry_limits_and_exclusive_lock(self):
        record = self.root / 'record'
        record.write_bytes(b'\x00\xff')
        with Server(self.data) as server, server.client() as client:
            result = server.cli('append', '--id', 'first', record)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), {'ok': True, 'sequence': 1})
            self.assertEqual(json.loads(server.cli('status').stdout)['sequence'], 1)
            replay = server.cli('replay', '--from', 1)
            self.assertEqual(replay.returncode, 0, replay.stderr)
            self.assertEqual(json.loads(replay.stdout.splitlines()[0])['records'], ['AP8='])
            self.assertEqual(json.loads(server.cli('checkpoint').stdout)['sequence'], 1)
            self.assertEqual(client.call(append_request('first', [record.read_bytes()]))['sequence'], 1)
            self.assertFalse(client.call(append_request('first', [b'other']))['ok'])
            self.assertFalse(client.call(append_request('bad', [b''] * 33))['ok'])
            self.assertFalse(client.call({'op': 'append', 'id': 'bad', 'records': ['!==']})['ok'])
            self.assertFalse(client.call({'op': 'replay', 'from': True})['ok'])
            with server.client() as oversized:
                self.assertFalse(oversized.call(append_request('bad', [b'x' * 65536]))['ok'])
            contender = Server(self.data)
            try:
                with self.assertRaisesRegex(RuntimeError, 'already locked'):
                    contender.ready()
                self.assertEqual(contender.finish(), 1)
            finally:
                contender.finish(signal.SIGKILL)
            self.assertEqual(client.call({'op': 'status'})['sequence'], 1)

    def test_checkpoint_rotation_replay_and_tail(self):
        expected = [[b'', bytes([i]) * 64] for i in range(1, 8)]
        with Server(self.data, target=220) as server, server.client() as client:
            for i, records in enumerate(expected, 1):
                self.assertEqual(client.call(append_request(str(i), records))['sequence'], i)
                if i == 4:
                    self.assertEqual(client.call({'op': 'checkpoint'})['sequence'], i)
            status = client.call({'op': 'status'})
            self.assertGreater(status['segments'], 2)
        active = sorted(self.data.glob('*.wal'))[-1]
        original = active.read_bytes()
        self.assertEqual(len(original), status['end_offset'])
        with active.open('ab') as stream:
            stream.write(b'broken active tail')
        with Server(self.data, target=220) as server, server.client() as client:
            self.assertEqual(active.read_bytes(), original)
            status = client.call({'op': 'status'})
            self.assertEqual(status['checkpoint_sequence'], 4)
            seen, upper = transactions(client, 3)
            self.assertEqual(upper, 7)
            self.assertEqual([row['sequence'] for row in seen], list(range(3, 8)))
            self.assertEqual([[base64.b64decode(value) for value in row['records']]
                              for row in seen], expected[2:])
            self.assertEqual(client.call(append_request('2', expected[1]))['sequence'], 2)
            self.assertEqual(transactions(client, 8), ([], 7))
        (self.data / 'checkpoint').unlink()
        with Server(self.data) as server, server.client() as client:
            self.assertEqual(client.call(append_request('4', expected[3]))['sequence'], 4)
            self.assertEqual(transactions(client)[1], 7)

    def test_replay_captures_commit_upper_bound(self):
        with Server(self.data) as server, server.client() as writer, server.client() as reader:
            for index in range(6):
                self.assertTrue(writer.call(append_request(str(index), [b'x' * 20000]))['ok'])
            stream = reader.responses({'op': 'replay', 'from': 4})
            first = next(stream)
            self.assertEqual(first['sequence'], 4)
            self.assertEqual(writer.call(append_request('later', [b'y']))['sequence'], 7)
            self.assertEqual([row['sequence'] for row in stream], [5, 6, 6])
            self.assertEqual(transactions(reader, 7)[0][0]['id'], 'later')

    def assert_startup_rejected(self, pattern):
        server = Server(self.data)
        try:
            with self.assertRaisesRegex(RuntimeError, pattern):
                server.ready()
            self.assertEqual(server.finish(), 1)
        finally:
            server.finish(signal.SIGKILL)

    def test_committed_middle_corruption_and_metadata_refusal(self):
        with Server(self.data, target=160) as server, server.client() as client:
            for i in range(3):
                self.assertTrue(client.call(append_request(str(i), [b'x' * 64]))['ok'])
            self.assertTrue(client.call({'op': 'checkpoint'})['ok'])
        middle = sorted(self.data.glob('*.wal'))[1]
        original = middle.read_bytes()
        damaged = original[:-5] + bytes([original[-5] ^ 1]) + original[-4:]
        middle.write_bytes(damaged)
        self.assert_startup_rejected(r'00000000000000000002\.wal:\d+: checksum mismatch')
        self.assertEqual(middle.read_bytes(), damaged)
        middle.write_bytes(original)
        checkpoint = self.data / 'checkpoint'
        data = checkpoint.read_bytes()
        checkpoint.write_bytes(data[:-1])
        self.assert_startup_rejected(r'checkpoint:0: invalid')
        checkpoint.write_bytes(data)
        boundary = self.data / 'commit'
        data = boundary.read_bytes()
        boundary.write_bytes(data[:-1])
        self.assert_startup_rejected(r'commit:0: invalid')
        boundary.write_bytes(data)
        middle.unlink()
        self.assert_startup_rejected('missing committed segment')

    def check_kill(self, phase, rotate):
        target = 160 if rotate else 65536
        with Server(self.data, target=target) as server, server.client() as client:
            self.assertEqual(client.call(append_request('prior', [b'first']))['sequence'], 1)
        original_boundary = (self.data / 'commit').read_bytes()
        prior_segment = next(self.data.glob('*.wal'))
        original_segment = prior_segment.read_bytes()
        marker = self.root / 'barrier'
        batch = [b'\x00' * 100, b'second', b'']
        request = append_request('uncertain', batch)
        with Server(self.data, target=target, barrier=f'{phase}:2:{marker}') as server:
            with server.client() as client:
                client.sock.sendall(encode(request))
                deadline = time.monotonic() + 8
                while True:
                    stopped = os.waitid(os.P_PID, server.process.pid,
                                        os.WSTOPPED | os.WNOWAIT | os.WNOHANG)
                    if stopped:
                        self.assertEqual(stopped.si_status, signal.SIGSTOP)
                        break
                    if time.monotonic() >= deadline:
                        server.finish(signal.SIGKILL)
                        self.fail('commit barrier timeout')
                    time.sleep(0.005)
                try:
                    self.assertEqual(marker.read_text(), f'{phase} 2\n')
                    self.assertEqual((self.data / 'commit').read_bytes() == original_boundary,
                                     phase == 'before-publish')
                    if rotate:
                        self.assertEqual(len(list(self.data.glob('*.wal'))), 2)
                    else:
                        self.assertGreater(prior_segment.stat().st_size, len(original_segment))
                finally:
                    self.assertEqual(server.finish(signal.SIGKILL), -signal.SIGKILL)
                self.assertEqual(client.reader.readline(), b'')
        committed = phase == 'after-publish'
        with Server(self.data, target=target) as server, server.client() as client:
            seen, upper = transactions(client)
            self.assertEqual(upper, 2 if committed else 1)
            self.assertEqual([row['id'] for row in seen], ['prior', 'uncertain'] if committed else ['prior'])
            if committed:
                self.assertEqual([base64.b64decode(value) for value in seen[-1]['records']], batch)
            else:
                self.assertEqual(prior_segment.read_bytes(), original_segment)
                self.assertEqual(len(list(self.data.glob('*.wal'))), 1)
            for _ in range(2):
                self.assertEqual(client.call(request), {'ok': True, 'sequence': 2})
            self.assertEqual(transactions(client)[1], 2)

    def test_kill_before_publish_active_tail(self):
        self.check_kill('before-publish', False)

    def test_kill_before_publish_rotation_candidate(self):
        self.check_kill('before-publish', True)

    def test_kill_after_publish_lost_response(self):
        self.check_kill('after-publish', True)

    def test_capacity_rejects_without_mutation(self):
        journal = Journal(self.data, 65536)
        self.addCleanup(journal.close)
        self.assertEqual(journal.append(b'first', [b'hello']), 1)
        before = {path.name: path.read_bytes() for path in self.data.iterdir()}
        with patch('commit_journal.journal.CAPACITY', journal.used):
            with self.assertRaisesRegex(Rejected, 'capacity'):
                journal.append(b'second', [b''])
            with self.assertRaisesRegex(Rejected, 'capacity'):
                journal.checkpoint()
            self.assertEqual(journal.append(b'first', [b'hello']), 1)
        self.assertEqual(before, {path.name: path.read_bytes() for path in self.data.iterdir()})


class QueueTests(unittest.TestCase):
    def test_bounded_admission_and_stop_on_sync_failure(self):
        with asyncio.Runner(loop_factory=PipeLoop if transport() != 'tcp' else None) as runner:
            runner.run(self.check_queue())

    async def check_queue(self):
        stop = asyncio.Event()
        service = Service(None, stop)
        entered, release = threading.Event(), threading.Event()

        def fail_sync():
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test failed to release writer')
            raise OSError('injected fsync failure')

        worker = asyncio.create_task(service.work())
        first = asyncio.create_task(service.write(fail_sync))
        waiting = []
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 5))
            waiting = [asyncio.create_task(service.write(self.fail, 'write after failure'))
                       for _ in range(MAX_PENDING - 1)]
            await asyncio.sleep(0)
            self.assertEqual(service.pending, MAX_PENDING)
            result = await service.write(self.fail, 'admitted request beyond limit')
            self.assertIn('queue is full', result['error'])
        finally:
            release.set()
            result, *queued = await asyncio.gather(first, *waiting)
            await service.queue.put(None)
            await worker
        self.assertIn('reopen', result['error'])
        self.assertTrue(all(not item['ok'] for item in queued))
        self.assertTrue(stop.is_set())
