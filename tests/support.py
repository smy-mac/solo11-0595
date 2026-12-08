import errno
import json
import os
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from commit_journal.pipes import PipeConnection
from commit_journal.protocol import Client

ROOT = Path(__file__).resolve().parents[1]
PYTHON = sys.executable or shutil.which('python3', path=os.environ.get('PATH', '/usr/local/bin:' + os.defpath))
MODULE = [PYTHON, '-B', '-m', 'commit_journal']
COMMANDS = []


def transport():
    try:
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
        return 'tcp'
    except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EPERM, errno.EAFNOSUPPORT):
            raise
        return 'inherited-pipes'


class Server:
    def __init__(self, directory, *, target=65536, barrier=None):
        self.directory = directory
        self.clients = []
        children = []
        endpoint_args = ['--port', '0']
        if transport() != 'tcp':
            endpoint_args = []
            for _ in range(8):
                request_read, request_write = os.pipe()
                response_read, response_write = os.pipe()
                self.clients.append((response_read, request_write))
                children.extend((request_read, response_write))
                endpoint_args.extend(('--pipe-fds', f'{request_read},{response_write}'))
        self.command = MODULE + ['--dir', str(directory), 'serve', '--segment-target', str(target)] + endpoint_args
        env = dict(os.environ, PYTHONPATH=str(ROOT), PYTHONDONTWRITEBYTECODE='1')
        env.pop('COMMIT_JOURNAL_TEST_BARRIER', None)
        if barrier:
            env['COMMIT_JOURNAL_TEST_BARRIER'] = barrier
        self.log = tempfile.TemporaryFile(mode='w+b')
        try:
            COMMANDS.append({'argv': self.command, 'cwd': str(ROOT), 'barrier': barrier})
            self.process = subprocess.Popen(self.command, cwd=ROOT, env=env,
                                            stdout=subprocess.PIPE, stderr=self.log,
                                            pass_fds=tuple(children))
        except BaseException:
            self.log.close()
            for read_fd, write_fd in self.clients:
                os.close(read_fd)
                os.close(write_fd)
            raise
        finally:
            for fd in children:
                os.close(fd)
        self.rss_kib = None
        self.stderr = ''

    def ready(self, timeout=10):
        if not select.select([self.process.stdout], [], [], timeout)[0]:
            raise TimeoutError('server readiness timeout')
        line = self.process.stdout.readline()
        if not line:
            self.finish()
            raise RuntimeError(self.stderr)
        ready = json.loads(line)
        self.address = ready.get('port')
        return self

    def finish(self, sig=None, timeout=5):
        if self.process.returncode is not None:
            return self.process.returncode
        if sig is not None:
            os.kill(self.process.pid, sig)
        deadline = time.monotonic() + timeout
        timed_out = False
        while True:
            pid, status, usage = os.wait4(self.process.pid, os.WNOHANG)
            if pid:
                break
            if time.monotonic() >= deadline:
                timed_out = True
                os.kill(self.process.pid, signal.SIGKILL)
                _, status, usage = os.wait4(self.process.pid, 0)
                break
            time.sleep(0.005)
        self.process.returncode = os.waitstatus_to_exitcode(status)
        self.rss_kib = usage.ru_maxrss / 1024 if sys.platform == 'darwin' else usage.ru_maxrss
        self.process.stdout.close()
        self.log.seek(0)
        self.stderr = self.log.read().decode('utf-8', 'replace')
        self.log.close()
        for read_fd, write_fd in self.clients:
            os.close(read_fd)
            os.close(write_fd)
        if self.stderr:
            print(self.stderr, file=sys.stderr, end='')
        if timed_out:
            raise TimeoutError('server exit timeout, process killed')
        return self.process.returncode

    def __enter__(self):
        try:
            return self.ready()
        except BaseException:
            self.finish(signal.SIGKILL)
            raise

    def __exit__(self, *args):
        self.finish(signal.SIGTERM)

    def client(self, timeout=10):
        return Client(self.address if self.address is not None else PipeConnection(*self.clients.pop()), timeout)

    def cli(self, op, *arguments):
        if self.address is not None:
            return self._cli(op, ['--port', str(self.address)], arguments)
        read_fd, write_fd = self.clients.pop()
        try:
            return self._cli(op, ['--pipe-fds', f'{read_fd},{write_fd}'], arguments, (read_fd, write_fd))
        finally:
            os.close(read_fd)
            os.close(write_fd)

    def _cli(self, op, endpoint, arguments, pass_fds=()):
        command = MODULE + [op] + endpoint + list(map(str, arguments))
        COMMANDS.append({'argv': command, 'cwd': str(ROOT)})
        return subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=10,
                              pass_fds=pass_fds)
