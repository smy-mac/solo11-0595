import argparse
import asyncio
import json
import os
import signal
import sys
from pathlib import Path

from .journal import CAPACITY, Journal, JournalError, MAX_REQUEST
from .pipes import PipeConnection, PipeLoop, attach, pipe_fds
from .protocol import Client, Service, append_request


def test_barrier():
    setting = os.environ.get('COMMIT_JOURNAL_TEST_BARRIER')
    if setting is None:
        return None
    phase, sequence, marker = setting.split(':', 2)
    sequence = int(sequence)

    def stop_at_barrier(current_phase, current_sequence):
        if (current_phase, current_sequence) == (phase, sequence):
            with Path(marker).open('x') as stream:
                stream.write(f'{phase} {sequence}\n')
            os.kill(os.getpid(), signal.SIGSTOP)

    return stop_at_barrier


async def serve(args):
    journal = Journal(args.dir, args.segment_target, test_barrier())
    stop = asyncio.Event()
    service = Service(journal, stop)
    try:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        pipe_tasks = []
        if args.pipe_fds:
            for fds in args.pipe_fds:
                pipe_tasks.append(await attach(*fds, service.handle, MAX_REQUEST))
            server = None
            address = {'transport': 'inherited-pipes'}
        else:
            server = await asyncio.start_server(service.handle, '127.0.0.1', args.port or 0,
                                                limit=MAX_REQUEST)
            address = {'host': '127.0.0.1', 'port': server.sockets[0].getsockname()[1]}
        worker = asyncio.create_task(service.work())
        print(json.dumps(address), flush=True)
        await stop.wait()
        if server is not None:
            server.close()
            await server.wait_closed()
        await service.queue.put(None)
        await worker
        await asyncio.sleep(0)
        for writer in tuple(service.connections):
            writer.close()
        for task in pipe_tasks:
            task.cancel()
        if pipe_tasks:
            await asyncio.gather(*pipe_tasks, return_exceptions=True)
        if service.failure:
            raise JournalError(service.failure)
    finally:
        journal.close()


def main():
    parser = argparse.ArgumentParser(description='Segmented transaction journal')
    parser.add_argument('--dir', help='journal directory (serve only)')
    sub = parser.add_subparsers(dest='op', required=True)
    server = sub.add_parser('serve')
    endpoint = server.add_mutually_exclusive_group()
    endpoint.add_argument('--port', type=int)
    endpoint.add_argument('--pipe-fds', type=pipe_fds, action='append')
    server.add_argument('--segment-target', type=int, default=65536)
    for op in ('append', 'replay', 'checkpoint', 'status', 'cancel'):
        client = sub.add_parser(op)
        endpoint = client.add_mutually_exclusive_group(required=True)
        endpoint.add_argument('--port', type=int)
        endpoint.add_argument('--pipe-fds', type=pipe_fds)
        if op == 'append':
            client.add_argument('--id', required=True)
            client.add_argument('files', nargs='+', type=Path)
        if op == 'cancel':
            client.add_argument('--id', required=True)
        if op == 'replay':
            client.add_argument('--from', dest='first', type=int, default=1)
    args = parser.parse_args()
    if args.port is not None and not (0 if args.op == 'serve' else 1) <= args.port <= 65535:
        parser.error('invalid port')
    try:
        if args.op == 'serve':
            if not args.dir or not 1 <= args.segment_target <= CAPACITY:
                parser.error('serve requires --dir and a segment target between 1 and 128 MiB')
            with asyncio.Runner(loop_factory=PipeLoop if args.pipe_fds else None) as runner:
                runner.run(serve(args))
            return 0
        request = {'op': args.op}
        if args.op == 'append':
            records = []
            remaining = MAX_REQUEST
            if len(args.files) > 32:
                parser.error('append accepts up to 32 record files')
            for path in args.files:
                with path.open('rb') as stream:
                    data = stream.read(remaining + 1)
                remaining -= len(data)
                if remaining < 0:
                    raise JournalError('record files exceed 64 KiB')
                records.append(data)
            request = append_request(args.id, records)
        elif args.op == 'cancel':
            request = {'op': 'cancel', 'id': args.id}
        elif args.op == 'replay':
            request['from'] = args.first
        address = PipeConnection(*args.pipe_fds) if args.pipe_fds else args.port
        with Client(address) as client:
            for response in client.responses(request):
                print(json.dumps(response), flush=True)
                if not response['ok']:
                    return 1
        return 0
    except (OSError, EOFError, ValueError, JournalError) as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
