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


class ConsumerSession:
    """In-memory state of one named consumption session.

    Owned by a single connection. `delivered` is the highest sequence this
    session has been sent; it starts at the durable confirmed position, so a
    duplicate confirmation within the already-confirmed prefix stays a no-op.
    """

    def __init__(self, owner, delivered):
        self.owner = owner
        self.delivered = delivered


class Service:
    def __init__(self, journal, stop):
        self.journal = journal
        self.stop = stop
        self.queue = asyncio.Queue(MAX_PENDING)
        self.pending = 0
        self.connections = set()
        self.sessions = {}
        self.failure = None

    async def work(self):
        while True:
            job = await self.queue.get()
            if job is None:
                return
            future, operation, args = job
            try:
                if self.stop.is_set():
                    raise Rejected('service is stopping')
                seq = await asyncio.to_thread(operation, *args)
                result = {'ok': True, 'sequence': seq}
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

    async def write(self, operation, *args):
        if self.pending >= MAX_PENDING:
            return reject('write queue is full')
        future = asyncio.get_running_loop().create_future()
        self.pending += 1
        self.queue.put_nowait((future, operation, args))
        return await future

    @staticmethod
    async def send(writer, response):
        writer.write(encode(response))
        await asyncio.wait_for(writer.drain(), 10)

    @staticmethod
    def consumer_name(request):
        name = request.get('name')
        if not isinstance(name, str) or not name:
            raise Rejected('expected a nonempty string consumer name')
        try:
            return name.encode('utf-8')
        except ValueError as exc:
            raise Rejected('invalid UTF-8 consumer name') from exc

    def consumer_session(self, key, writer):
        session = self.sessions.get(key)
        if session is None or session.owner is not writer:
            raise Rejected('connection does not hold the consumer session')
        return session

    def takeover(self, name, owner):
        # Runs on the single writer, serialized with confirmations, so the
        # reported position never trails a confirmation already made durable.
        confirmed = self.journal.consumers_confirmed.get(name, 0)
        self.sessions[name] = ConsumerSession(owner, confirmed)
        return confirmed

    def confirm(self, name, session, sequence):
        # Runs on the single writer; the session identity check fences off
        # any session displaced by a later takeover, even if still connected.
        if self.sessions.get(name) is not session:
            raise Rejected('consumer session has been superseded by a takeover')
        if sequence > session.delivered:
            raise Rejected('confirmation exceeds the delivered prefix')
        return self.journal.confirm(name, sequence)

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
            return await self.write(self.journal.append, key, records)
        if op == 'checkpoint':
            return await self.write(self.journal.checkpoint)
        if op == 'status':
            return self.journal.status
        if op == 'consume':
            return await self.write(self.takeover, self.consumer_name(request), writer)
        if op == 'confirm':
            key = self.consumer_name(request)
            sequence = request.get('sequence')
            if type(sequence) is not int or sequence < 1:
                raise Rejected('sequence must be a positive integer')
            session = self.consumer_session(key, writer)
            return await self.write(self.confirm, key, session, sequence)
        if op == 'read':
            key = self.consumer_name(request)
            session = self.consumer_session(key, writer)
            limit = request.get('limit')
            if limit is not None and (type(limit) is not int or limit < 1):
                raise Rejected('limit must be a positive integer')
            boundary = self.journal.boundary
            first = session.delivered + 1
            if first <= boundary[0]:
                transactions = self.journal.replay(boundary, first)
                sent = 0
                try:
                    for seq, txid, records in transactions:
                        if limit is not None and sent >= limit:
                            break
                        response = append_request(txid, records)
                        del response['op']
                        await self.send(writer, {'ok': True, 'type': 'transaction',
                                                 'sequence': seq, **response})
                        session.delivered = seq
                        sent += 1
                finally:
                    transactions.close()
            return {'ok': True, 'type': 'end', 'sequence': boundary[0]}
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
            for key, session in list(self.sessions.items()):
                if session.owner is writer:
                    del self.sessions[key]
            writer.close()
