import fcntl
import hashlib
import hmac
import os
import re
import struct
from pathlib import Path

CAPACITY = 128 * 1024 * 1024
MAX_REQUEST = 64 * 1024
MAX_RECORDS = 32
HEADER = struct.Struct('>4sBIQ')  # magic, version, total length, sequence
POSITION = struct.Struct('>QQ')  # segment number, offset
U32 = struct.Struct('>I')
U64 = struct.Struct('>Q')
OVERHEAD = HEADER.size + 32
SEGMENT_HEADER_SIZE = OVERHEAD + U64.size
SEGMENT_NAME = re.compile(r'(\d{20})\.wal', re.ASCII)


class JournalError(Exception):
    pass


class Corruption(JournalError):
    pass


class Rejected(JournalError):
    pass


def seal(magic, sequence, payload):
    data = HEADER.pack(magic, 1, OVERHEAD + len(payload), sequence) + payload
    return data + hashlib.sha256(data).digest()


def unseal(stream, magic, limit, maximum):
    start = stream.tell()
    location = f'{stream.name}:{start}'
    header = stream.read(HEADER.size)
    if len(header) != HEADER.size:
        raise Corruption(f'{location}: incomplete header')
    kind, version, size, sequence = HEADER.unpack(header)
    if (kind != magic or version != 1 or not OVERHEAD <= size <= maximum
            or start + size > limit):
        raise Corruption(f'{location}: invalid type, version or length')
    body = stream.read(size - HEADER.size)
    if len(body) != size - HEADER.size or not hmac.compare_digest(
            hashlib.sha256(header + body[:-32]).digest(), body[-32:]):
        raise Corruption(f'{location}: checksum mismatch')
    return sequence, body[:-32]


def encode_transaction(txid, records):
    if not txid or not 1 <= len(records) <= MAX_RECORDS:
        raise Rejected('provide a nonempty ID and 1 to 32 records')
    size = 8 + len(txid) + sum(4 + len(record) for record in records)
    if size > MAX_REQUEST:
        raise Rejected('transaction exceeds 64 KiB')
    return (U32.pack(len(txid)) + txid + U32.pack(len(records))
            + b''.join(U32.pack(len(record)) + record for record in records))


def decode_transaction(payload, location):
    offset = 0

    def number():
        nonlocal offset
        value, = U32.unpack_from(payload, offset)
        offset += 4
        return value

    def blob(size):
        nonlocal offset
        if offset + size > len(payload):
            raise ValueError
        value = payload[offset:offset + size]
        offset += size
        return value

    try:
        txid = blob(number())
        txid.decode('utf-8')
        count = number()
        if not txid or not 1 <= count <= MAX_RECORDS:
            raise ValueError
        records = [blob(number()) for _ in range(count)]
        if offset != len(payload):
            raise ValueError
        return txid, records
    except (ValueError, struct.error) as exc:
        raise Corruption(f'{location}: invalid transaction payload') from exc


class Journal:
    def __init__(self, directory, segment_target, barrier=None):
        self.directory = Path(directory).resolve()
        self.segment_target = segment_target
        self.barrier = barrier
        self.index = {}
        self.directory.mkdir(exist_ok=True)
        self.lock = (self.directory / 'lock').open('a+b')
        try:
            try:
                fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise Rejected('data directory is already locked') from exc
            self._sync_directory(self.directory.parent)
            self._recover()
            self._update_status()
        except BaseException:
            self.close()
            raise

    def close(self):
        self.lock.close()

    @staticmethod
    def _sync_directory(path):
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _segment(self, number):
        return self.directory / f'{number:020d}.wal'

    def _publish(self, name, data):
        pending = self.directory / (name + '.tmp')
        with pending.open('xb') as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(pending, self.directory / name)
        self._sync_directory(self.directory)

    def _metadata(self, name, magic, maximum):
        with (self.directory / name).open('rb') as stream:
            length = os.fstat(stream.fileno()).st_size
            sequence, payload = unseal(stream, magic, length, maximum)
            if stream.tell() != length:
                raise Corruption(f'{stream.name}: trailing metadata bytes')
            return sequence, payload

    def _recover(self):
        files = {path.name: path for path in self.directory.iterdir()}
        segments = {}
        metadata = {'lock', 'commit', 'commit.tmp', 'checkpoint', 'checkpoint.tmp',
                    'consumers', 'consumers.tmp'}
        for name, path in files.items():
            match = SEGMENT_NAME.fullmatch(name)
            if match:
                segments[int(match[1])] = path
            elif name not in metadata:
                raise Corruption(f'{path}: unexpected directory entry')
        if 'commit' not in files:
            if segments or {'checkpoint', 'checkpoint.tmp', 'consumers', 'consumers.tmp'} & files.keys():
                raise Corruption(f'{self.directory}/commit: missing durable boundary')
            if 'commit.tmp' in files:
                files.pop('commit.tmp').unlink()
            self._publish('commit', seal(b'CMIT', 0, POSITION.pack(0, 0)))
        sequence, payload = self._metadata('commit', b'CMIT', OVERHEAD + POSITION.size)
        if len(payload) != POSITION.size:
            raise Corruption(f'{self.directory}/commit: invalid boundary length')
        active, end = POSITION.unpack(payload)
        if ((sequence == 0 and (active or end)) or
                (sequence and (not 1 <= active <= sequence or end <= SEGMENT_HEADER_SIZE))):
            raise Corruption(f'{self.directory}/commit: invalid boundary position')
        committed_count = sum(1 for number in segments if 1 <= number <= active)
        if committed_count != active:
            raise Corruption(f'{self.directory}: missing committed segment (boundary {active})')
        if any(number not in range(1, active + 2) for number in segments):
            raise Corruption(f'{self.directory}: unexpected segment beyond the rotation candidate')

        self.boundary = (sequence, active, end)
        self.used = (self.directory / 'commit').stat().st_size
        self.checkpoint_sequence = 0
        self.consumers_confirmed = {}
        self.consumers_size = 0
        self.consumer_generation = 0
        if 'consumers' in files:
            self.consumer_generation, self.consumers_confirmed = self._load_consumers()
        checkpoint = self._load_checkpoint() if 'checkpoint' in files else None
        last = (0, 0, 0)
        for seq, segment, start, stop, txid, _ in self._scan(self.boundary):
            if txid in self.index:
                raise Corruption(f'{self._segment(segment)}:{start}: duplicate transaction ID')
            self.index[txid] = (seq, segment, start)
            last = (seq, segment, stop)
            if checkpoint and seq == checkpoint[0]:
                position, entries = checkpoint[1:]
                if position != (segment, stop) or entries != self.index:
                    raise Corruption(f'{self.directory}/checkpoint: position or index mismatch')
                self.index = entries
        if last != self.boundary:
            raise Corruption(f'{self.directory}/commit: boundary disagrees with committed frames')
        if checkpoint:
            self.checkpoint_sequence = checkpoint[0]
        for number in range(1, active + 1):
            self.used += end if number == active else segments[number].stat().st_size
        if active and segments[active].stat().st_size > end:
            with segments[active].open('r+b') as stream:
                stream.truncate(end)
                os.fsync(stream.fileno())
        removed = False
        for path in (segments.get(active + 1), files.get('commit.tmp'),
                     files.get('checkpoint.tmp'), files.get('consumers.tmp')):
            if path is not None:
                path.unlink()
                removed = True
        if removed:
            self._sync_directory(self.directory)

    def _update_status(self):
        sequence, segments, end = self.boundary
        self.status = {'ok': True, 'sequence': sequence, 'segments': segments,
                       'end_offset': end, 'bytes': self.used,
                       'checkpoint_sequence': self.checkpoint_sequence}

    def _scan(self, boundary):
        upper, active, end = boundary
        expected = 1
        for segment in range(1, active + 1):
            with self._segment(segment).open('rb') as stream:
                length = os.fstat(stream.fileno()).st_size
                limit = end if segment == active else length
                if limit > length:
                    raise Corruption(f'{stream.name}:{length}: committed bytes missing')
                number, payload = unseal(stream, b'SEGM', limit, SEGMENT_HEADER_SIZE)
                if number != segment or payload != U64.pack(expected):
                    raise Corruption(f'{stream.name}:0: invalid segment sequence')
                if stream.tell() == limit:
                    raise Corruption(f'{stream.name}: empty committed segment')
                while stream.tell() < limit:
                    start = stream.tell()
                    seq, payload = unseal(stream, b'TRAN', limit, OVERHEAD + MAX_REQUEST)
                    if seq != expected or seq > upper:
                        raise Corruption(f'{stream.name}:{start}: invalid transaction sequence')
                    txid, records = decode_transaction(payload, f'{stream.name}:{start}')
                    yield seq, segment, start, stream.tell(), txid, records
                    expected += 1

    def replay(self, boundary, first):
        for seq, _, _, _, txid, records in self._scan(boundary):
            if seq >= first:
                yield seq, txid.decode('utf-8'), records

    def append(self, txid, records):
        payload = encode_transaction(txid, records)
        prior = self.index.get(txid)
        if prior:
            seq, segment, offset = prior
            with self._segment(segment).open('rb') as stream:
                stream.seek(offset)
                stored_seq, stored = unseal(stream, b'TRAN', os.fstat(stream.fileno()).st_size,
                                            OVERHEAD + MAX_REQUEST)
            if stored_seq != seq:
                raise Corruption(f'{self._segment(segment)}:{offset}: index sequence mismatch')
            if stored != payload:
                raise Rejected('transaction ID already exists with different records')
            return seq
        seq, segment, offset = self.boundary
        seq += 1
        frame = seal(b'TRAN', seq, payload)
        rotate = not segment or offset + len(frame) > self.segment_target
        header = b''
        if rotate:
            segment += 1
            header = seal(b'SEGM', segment, U64.pack(seq))
            offset = len(header)
        end = offset + len(frame)
        metadata = seal(b'CMIT', seq, POSITION.pack(segment, end))
        growth = len(header) + len(frame)
        if self.used + growth + len(metadata) > CAPACITY:
            raise Rejected('journal capacity of 128 MiB reached')

        with self._segment(segment).open('xb' if rotate else 'r+b') as stream:
            if stream.seek(0, os.SEEK_END) != (0 if rotate else offset):
                raise Corruption(f'{stream.name}: unexpected file length before append')
            stream.write(header + frame)
            stream.flush()
            os.fsync(stream.fileno())
        if rotate:
            self._sync_directory(self.directory)
        if self.barrier:
            self.barrier('before-publish', seq)
        self._publish('commit', metadata)
        if self.barrier:
            self.barrier('after-publish', seq)
        self.index[txid] = (seq, segment, offset)
        self.used += growth
        self.boundary = (seq, segment, end)
        self._update_status()
        return seq

    def _load_checkpoint(self):
        sequence, payload = self._metadata('checkpoint', b'CKPT', CAPACITY)
        path = self.directory / 'checkpoint'
        self.used += path.stat().st_size
        try:
            segment, end = POSITION.unpack_from(payload)
            if sequence > self.boundary[0] or (not sequence and (segment or end)):
                raise ValueError
            entries = {}
            offset = POSITION.size
            for expected in range(1, sequence + 1):
                number, start = POSITION.unpack_from(payload, offset)
                size, = U32.unpack_from(payload, offset + POSITION.size)
                offset += POSITION.size + U32.size
                txid = payload[offset:offset + size]
                if not size or len(txid) != size or txid in entries:
                    raise ValueError
                entries[txid] = (expected, number, start)
                offset += size
            if offset != len(payload):
                raise ValueError
            return sequence, (segment, end), entries
        except (ValueError, struct.error) as exc:
            raise Corruption(f'{path}: invalid checkpoint index') from exc

    def checkpoint(self):
        sequence, segment, end = self.boundary
        size = OVERHEAD + POSITION.size + sum(POSITION.size + U32.size + len(key)
                                              for key in self.index)
        if self.used + size > CAPACITY:
            raise Rejected('checkpoint exceeds available journal capacity')
        path = self.directory / 'checkpoint'
        old_size = path.stat().st_size if path.exists() else 0
        payload = bytearray(POSITION.pack(segment, end))
        for txid, (_, number, offset) in self.index.items():
            payload.extend(POSITION.pack(number, offset))
            payload.extend(U32.pack(len(txid)))
            payload.extend(txid)
        self._publish('checkpoint', seal(b'CKPT', sequence, payload))
        self.used += size - old_size
        self.checkpoint_sequence = sequence
        self._update_status()
        return sequence

    def _load_consumers(self):
        sequence, payload = self._metadata('consumers', b'CONS', OVERHEAD + MAX_REQUEST)
        path = self.directory / 'consumers'
        size = path.stat().st_size
        try:
            count, = U32.unpack_from(payload)
            offset = U32.size
            entries = {}
            for _ in range(count):
                name_size, = U32.unpack_from(payload, offset)
                offset += U32.size
                name = payload[offset:offset + name_size]
                if not name_size or len(name) != name_size or name in entries:
                    raise ValueError
                name.decode('utf-8')
                offset += name_size
                confirmed, = U64.unpack_from(payload, offset)
                offset += U64.size
                if not 1 <= confirmed <= self.boundary[0]:
                    raise ValueError
                entries[name] = confirmed
            if offset != len(payload):
                raise ValueError
        except (ValueError, struct.error) as exc:
            raise Corruption(f'{path}: invalid consumer registry') from exc
        self.used += size
        self.consumers_size = size
        return sequence, entries

    def confirm(self, name, sequence):
        if not name:
            raise Rejected('provide a nonempty consumer name')
        current = self.consumers_confirmed.get(name, 0)
        if sequence <= current:
            return current
        if sequence > self.boundary[0]:
            raise Rejected('confirmation exceeds the committed prefix')
        entries = dict(self.consumers_confirmed)
        entries[name] = sequence
        payload = U32.pack(len(entries)) + b''.join(
            U32.pack(len(key)) + key + U64.pack(value)
            for key, value in sorted(entries.items()))
        if len(payload) > MAX_REQUEST:
            raise Rejected('consumer registry exceeds 64 KiB')
        data = seal(b'CONS', self.consumer_generation + 1, payload)
        if self.used + len(data) - self.consumers_size > CAPACITY:
            raise Rejected('journal capacity of 128 MiB reached')
        if self.barrier:
            self.barrier('before-archive-publish', sequence)
        self._publish('consumers', data)
        if self.barrier:
            self.barrier('after-archive-publish', sequence)
        self.used += len(data) - self.consumers_size
        self.consumers_size = len(data)
        self.consumers_confirmed = entries
        self.consumer_generation += 1
        return sequence
