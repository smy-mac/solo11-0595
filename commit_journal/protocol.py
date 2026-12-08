import asyncio
import base64
import json
import socket

from .journal import Corruption, MAX_RECORDS, MAX_REQUEST, Rejected

MAX_PENDING = 32
MAX_CONNECTIONS = 128


def encode(message):
    return (json.dumps(message, ensure_ascii=True, separators=(',', ':')) + '\n').encode('ascii')


def reject(message):
    return {'ok': False, 'error': message}


def parse(line):
    try:
        request = json.loads(line.decode('utf-8'))
        if not isinstance(request, dict):
            raise ValueError
        return request
    except (ValueError, RecursionError) as exc:
        raise Rejected('expected a UTF-8 JSON object') from exc


class Client:
    def __init__(self, address, timeout=10):
        if isinstance(address, int):
            self.sock = socket.create_connection(('127.0.0.1', address), timeout=timeout)
        else:
            self.sock = address
            self.sock.settimeout(timeout)
        self.reader = self.sock.makefile('rb')

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.reader.close()
        self.sock.close()

    def responses(self, request):
        self.sock.sendall(encode(request))
        while True:
            line = self.reader.readline()
            if not line:
                raise EOFError('connection closed before final response')
            response = json.loads(line)
            yield response
            if response.get('type') != 'transaction':
                return

    def call(self, request):
        return next(self.responses(request))


def append_request(txid, records):
    return {'op': 'append', 'id': txid,
            'records': [base64.b64encode(record).decode('ascii') for record in records]}


class Service:
    def __init__(self, journal, stop):
        self.journal = journal
        self.stop = stop
        self.queue = asyncio.Queue(MAX_PENDING)
        self.pending = 0
        self.connections = set()
        self.failure = None
        # Append jobs waiting in the FIFO queue, keyed by transaction ID.
        # A cancel admitted while an append is queued marks its token so the
        # append is refused when the worker reaches it, without touching an
        # append whose execution has already begun.
        self.queued_appends = {}
        self.superseded = set()
        self.counter = 0

    async def work(self):
        while True:
            job = await self.queue.get()
            if job is None:
                return
            future, kind, token, operation, args = job
            try:
                if self.stop.is_set():
                    raise Rejected('service is stopping')
                if kind == 'append':
                    waiting = self.queued_appends.get(args[0])
                    if waiting is not None:
                        waiting.discard(token)
                        if not waiting:
                            del self.queued_appends[args[0]]
                    if token in self.superseded:
                        self.superseded.discard(token)
                        raise Rejected(
                            'transaction ID was canceled before the append executed')
                outcome = await asyncio.to_thread(operation, *args)
                if kind == 'cancel':
                    result = {'ok': True, 'canceled': outcome}
                else:
                    result = {'ok': True, 'sequence': outcome}
            except Rejected as exc:
                result = reject(str(exc))
            except (OSError, Corruption) as exc:
                self.failure = str(exc)
                self.stop.set()
                result = reject(f'journal failure, reopen to determine outcome: {exc}')
            finally:
                self.pending -= 1
            if not future.done():
                future.set_result(result)

    async def _submit(self, kind, operation, *args):
        if self.pending >= MAX_PENDING:
            return reject('write queue is full')
        future = asyncio.get_running_loop().create_future()
        self.pending += 1
        token = None
        if kind == 'append':
            self.counter += 1
            token = self.counter
            self.queued_appends.setdefault(args[0], set()).add(token)
        elif kind == 'cancel':
            for waiting in self.queued_appends.get(args[0], ()):
                self.superseded.add(waiting)
        self.queue.put_nowait((future, kind, token, operation, args))
        return await future

    async def write(self, operation, *args):
        return await self._submit('write', operation, *args)

    async def append_write(self, txid, records):
        return await self._submit('append', self.journal.append, txid, records)

    async def cancel_write(self, txid):
        return await self._submit('cancel', self.journal.cancel, txid)

    @staticmethod
    async def send(writer, response):
        writer.write(encode(response))
        await asyncio.wait_for(writer.drain(), 10)

    async def dispatch(self, request, writer):
        op = request.get('op')
        if op == 'append':
            txid, values = request.get('id'), request.get('records')
            if (not isinstance(txid, str) or not isinstance(values, list)
                    or not 1 <= len(values) <= MAX_RECORDS
                    or any(not isinstance(value, str) for value in values)):
                raise Rejected('expected a string ID and 1 to 32 base64 record strings')
            try:
                records = [base64.b64decode(value, validate=True) for value in values]
                key = txid.encode('utf-8')
            except ValueError as exc:
                raise Rejected('invalid UTF-8 ID or base64 record') from exc
            return await self.append_write(key, records)
        if op == 'cancel':
            txid = request.get('id')
            if not isinstance(txid, str) or not txid:
                raise Rejected('expected a nonempty string ID')
            try:
                key = txid.encode('utf-8')
            except UnicodeEncodeError as exc:
                raise Rejected('invalid UTF-8 ID') from exc
            return await self.cancel_write(key)
        if op == 'checkpoint':
            return await self.write(self.journal.checkpoint)
        if op == 'status':
            return self.journal.status
        if op == 'replay':
            boundary = self.journal.boundary
            first = request.get('from', 1)
            if type(first) is not int or first < 1:
                raise Rejected('from must be a positive integer')
            if first <= boundary[0]:
                transactions = self.journal.replay(boundary, first)
                try:
                    for seq, txid, records in transactions:
                        response = append_request(txid, records)
                        del response['op']
                        await self.send(writer, {'ok': True, 'type': 'transaction',
                                                 'sequence': seq, **response})
                finally:
                    transactions.close()
            return {'ok': True, 'type': 'end', 'sequence': boundary[0]}
        raise Rejected('unknown operation')

    async def handle(self, reader, writer):
        if len(self.connections) >= MAX_CONNECTIONS or self.stop.is_set():
            writer.close()
            return
        self.connections.add(writer)
        try:
            while not self.stop.is_set():
                try:
                    line = await asyncio.wait_for(reader.readline(), 30)
                except ValueError:
                    await self.send(writer, reject('request exceeds 64 KiB'))
                    break
                if not line:
                    break
                if len(line) > MAX_REQUEST or not line.endswith(b'\n'):
                    await self.send(writer, reject('expected a newline within the 64 KiB request limit'))
                    break
                try:
                    result = await self.dispatch(parse(line), writer)
                except Rejected as exc:
                    result = reject(str(exc))
                except (OSError, Corruption) as exc:
                    if isinstance(exc, ConnectionError) or isinstance(exc, TimeoutError):
                        break
                    self.failure = str(exc)
                    self.stop.set()
                    result = reject(f'journal failure: {exc}')
                await self.send(writer, result)
        except (ConnectionError, TimeoutError):
            pass
        finally:
            self.connections.discard(writer)
            writer.close()
