"""Inherited pipes for embedding behind a local supervisor."""
import asyncio
import os
import select
import time


class PipeLoop(asyncio.SelectorEventLoop):
    def _write_to_self(self):
        # The selector wakeup uses a local socketpair. Use descriptor I/O so
        # the pipe mode also works with socket send operations filtered out.
        if self._csock is not None:
            try:
                os.write(self._csock.fileno(), b'\0')
            except OSError:
                pass


async def attach(read_fd, write_fd, handler, limit):
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=limit)
    input_protocol = asyncio.StreamReaderProtocol(reader)
    read_transport, _ = await loop.connect_read_pipe(
        lambda: input_protocol, os.fdopen(read_fd, 'rb', buffering=0))
    output_protocol = asyncio.streams.FlowControlMixin(loop=loop)
    write_transport, _ = await loop.connect_write_pipe(
        lambda: output_protocol, os.fdopen(write_fd, 'wb', buffering=0))
    writer = asyncio.StreamWriter(write_transport, output_protocol, reader, loop)

    async def run():
        try:
            await handler(reader, writer)
        finally:
            read_transport.close()

    return asyncio.create_task(run())


class PipeConnection:
    def __init__(self, read_fd, write_fd):
        self.read_fd, self.write_fd = read_fd, write_fd
        os.set_blocking(read_fd, False)
        os.set_blocking(write_fd, False)
        self.buffer = bytearray()

    def settimeout(self, timeout):
        self.timeout = timeout

    def makefile(self, mode):
        return self

    def sendall(self, data):
        deadline = time.monotonic() + self.timeout
        data = memoryview(data)
        while data:
            _, writable, _ = select.select([], [self.write_fd], [], max(0, deadline - time.monotonic()))
            if not writable:
                raise TimeoutError('request pipe timed out')
            try:
                data = data[os.write(self.write_fd, data):]
            except BlockingIOError:
                continue

    def readline(self):
        deadline = time.monotonic() + self.timeout
        while True:
            end = self.buffer.find(b'\n')
            if end >= 0:
                end += 1
                line = bytes(self.buffer[:end])
                del self.buffer[:end]
                return line
            readable, _, _ = select.select([self.read_fd], [], [], max(0, deadline - time.monotonic()))
            if not readable:
                raise TimeoutError('response pipe timed out')
            data = os.read(self.read_fd, 65536)
            if not data:
                tail = bytes(self.buffer)
                self.buffer.clear()
                return tail
            self.buffer.extend(data)

    def close(self):
        if self.read_fd is not None:
            os.close(self.read_fd)
            os.close(self.write_fd)
            self.read_fd = self.write_fd = None


def pipe_fds(value):
    read, write = map(int, value.split(','))
    if min(read, write) < 3 or read == write:
        raise ValueError('expected two distinct inherited pipe descriptors >= 3')
    return read, write
