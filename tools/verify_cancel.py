#!/usr/bin/env python3
"""Online acceptance for transaction ID cancellation.

Each round starts from an independent empty directory. Two connections each
issue 512 ordinary appends (four 128-byte records, seed 18041) while a third
connection sequentially cancels 256 disjoint new IDs. One warmup round is
followed by three measured rounds. After each round the service is reopened
and the replay, canceled-ID rejection and next-sequence rules are checked.

The run is expected under a fixed 2 CPU / 2048 MiB / 128 PID environment, the
same interpreter, local file system and transport in every round.
"""
import base64
import contextlib
import hashlib
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYTHON = (sys.executable
          or shutil.which('python3',
                          path=os.environ.get('PATH', '/usr/local/bin:' + os.defpath)))
WARMUP = 1
REPETITIONS = 3
ROUND_TIMEOUT = 60
EXPECTED_LIMITS = {'cpu.max': '200000 100000', 'memory.max': str(2048 * 1024 * 1024),
                   'pids.max': '128'}
WORKLOAD = {'writers': 2, 'appends_per_writer': 512, 'total_appends': 1024,
            'cancellations': 256, 'records_per_append': 4, 'bytes_per_record': 128,
            'seed': 18041, 'warmup': WARMUP, 'measured_rounds': REPETITIONS,
            'expected_cpus': 2, 'expected_memory_mib': 2048, 'expected_pids': 128}


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def cgroup_limits():
    limits = {}
    for name in ('cpu.max', 'memory.max', 'pids.max'):
        path = Path('/sys/fs/cgroup') / name
        limits[name] = path.read_text().strip() if path.is_file() else 'unknown'
    return limits


def verify_round(directory, inputs, transport_name):
    from tests.support import (CANCEL_APPENDS, CANCEL_CANCELATIONS, Server,
                               mixed_cancel_round)
    from tests.test_journal import transactions

    started = time.monotonic()
    with Server(directory) as server:
        stats = mixed_cancel_round(server, inputs)
    require(server.process.returncode == 0, 'service returned a nonzero exit status')
    elapsed = time.monotonic() - started

    # Zero failed, timed out or resent ordinary appends; all cancels succeed.
    for key in ('append_failures', 'append_timeouts', 'append_resends'):
        require(stats[key] == 0, f'{key} was {stats[key]}, expected zero')
    for key in ('cancel_failures', 'cancel_timeouts', 'cancel_resends'):
        require(stats[key] == 0, f'{key} was {stats[key]}, expected zero')

    # Reopen from the same directory in a fresh process.
    with Server(directory) as server, server.client(timeout=8) as client:
        rows, upper = transactions(client)
        require(upper == CANCEL_APPENDS, f'replay upper bound {upper} != {CANCEL_APPENDS}')
        sequences = [row['sequence'] for row in rows]
        require(sequences == list(range(1, CANCEL_APPENDS + 1)),
                'replayed sequences are not contiguous 1..1024')
        by_id = {row['id']: row for row in rows}
        for index in range(CANCEL_APPENDS):
            row = by_id.get(f'append-{index}')
            require(row is not None, f'missing append-{index} after reopen')
            require([base64.b64decode(value) for value in row['records']] == inputs[index],
                    f'replayed payload diverged for append-{index}')
        require(not any(row['id'].startswith('cancel-') for row in rows),
                'a canceled ID appeared in the replay')

        # Every canceled ID is refused with either its original or different bytes.
        for index in range(CANCEL_CANCELATIONS):
            txid = f'cancel-{index}'
            refused = client.call({'op': 'append', 'id': txid,
                                   'records': [base64.b64encode(b'stranger').decode('ascii')]})
            require(refused.get('ok') is False, f'canceled ID {txid} was accepted')
        # A brand-new ID takes the sequence immediately after the 1024 appends.
        fresh = client.call({'op': 'append', 'id': 'brand-new',
                             'records': [base64.b64encode(b'n').decode('ascii')]})
        require(fresh == {'ok': True, 'sequence': CANCEL_APPENDS + 1},
                f'new ID did not take sequence 1025: {fresh}')

    return {'elapsed_seconds': elapsed, 'transport': transport_name, **stats}


def run_copy(artifact):
    sys.path.insert(0, str(ROOT))
    from tests.support import COMMANDS, cancel_workload_inputs, transport
    import commit_journal.journal as journal

    require(Path(journal.__file__).resolve().is_relative_to(ROOT), 'import escaped isolated copy')
    result = {'isolated_module': str(Path(journal.__file__).resolve()),
              'transport': transport(), 'rounds': [], 'checks': []}
    try:
        inputs = cancel_workload_inputs()
        with tempfile.TemporaryDirectory(prefix='cancel-workload-') as folder:
            for index in range(WARMUP + REPETITIONS):
                directory = Path(folder) / f'round-{index}'
                round_result = verify_round(directory, inputs, transport())
                round_record = {'round': index, 'warmup': index < WARMUP, **round_result}
                print(json.dumps(round_record), flush=True)
                result['rounds'].append(round_record)
        result['checks'].append({'name': 'mixed cancel workload and reopen follow-ups',
                                 'passed': True})
        return 0
    except Exception:
        traceback.print_exc()
        result['checks'].append({'name': 'mixed cancel workload and reopen follow-ups',
                                 'passed': False})
        return 1
    finally:
        result['commands'] = COMMANDS
        (artifact / 'execution.json').write_text(json.dumps(result, indent=2) + '\n')


def main():
    artifact = Path(tempfile.mkdtemp(prefix='commit-journal-cancel-'))
    log_path = artifact / 'cancel.log'
    commands = [{'argv': [PYTHON, '-B', str(Path(__file__).resolve())], 'cwd': str(Path.cwd())}]
    limits = cgroup_limits()
    limit_checks = {name: {'observed': value, 'expected': EXPECTED_LIMITS[name],
                           'matches': value == EXPECTED_LIMITS[name]}
                   for name, value in limits.items()}
    report = {'kind': 'systems-cancel-v1', 'workload': WORKLOAD,
              'runtime': {'machine': platform.node(), 'os': platform.system(),
                          'release': platform.release(), 'architecture': platform.machine(),
                          'python': platform.python_version(),
                          'image': os.environ.get('BASELINE_IMAGE') or 'unknown',
                          'image_digest': os.environ.get('BASELINE_IMAGE_DIGEST') or 'unknown',
                          'cgroup_limits': limits, 'cgroup_limit_checks': limit_checks},
              'checks': [], 'artifacts': str(artifact)}
    status = 1
    with log_path.open('wb') as log:
        def execute(args, cwd, env, timeout):
            commands.append({'argv': args, 'cwd': str(cwd)})
            with subprocess.Popen(args, cwd=cwd, env=env, stdout=log, stderr=log,
                                  start_new_session=True) as process:
                try:
                    return process.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
                    raise

        try:
            sys.path.insert(0, str(ROOT))
            import commit_journal.journal as original
            imported = Path(original.__file__).resolve()
            require(imported.is_relative_to(ROOT), 'unexpected original module location')
            report['source_module'] = str(imported)
            with tempfile.TemporaryDirectory(prefix='build-', dir=artifact) as scratch:
                scratch = Path(scratch)
                copy = scratch / 'source'
                for folder in ('commit_journal', 'tools', 'tests'):
                    shutil.copytree(ROOT / folder, copy / folder,
                                    ignore=shutil.ignore_patterns('__pycache__'))
                tmp = scratch / 'run'
                tmp.mkdir()
                env = dict(os.environ, PYTHONPATH=str(copy), TMPDIR=str(tmp),
                           PYTHONPYCACHEPREFIX=str(scratch / 'bytecode'),
                           PYTHONDONTWRITEBYTECODE='1')
                build = execute([PYTHON, '-B', '-m', 'compileall', '-q',
                                 'commit_journal', 'tests', 'tools'], copy, env, 30)
                report['checks'].append(
                    {'name': 'offline bytecode build of isolated source', 'passed': build == 0})
                if build == 0:
                    status = execute([PYTHON, '-B', 'tools/verify_cancel.py',
                                      '--run-copy', str(artifact)], copy, env,
                                     ROUND_TIMEOUT * (WARMUP + REPETITIONS) + 120)
        except Exception:
            with contextlib.redirect_stderr(
                    open(os.dup(log.fileno()), 'w', closefd=True)):
                traceback.print_exc()
            report['checks'].append({'name': 'cancel acceptance execution', 'passed': False})
    execution = artifact / 'execution.json'
    if execution.is_file():
        result = json.loads(execution.read_text())
        report['checks'].extend(result.pop('checks'))
        commands.extend(result.pop('commands'))
        report.update(result)
    report['commands'] = commands
    report['log_sha256'] = hashlib.sha256(log_path.read_bytes()).hexdigest()
    report['passed'] = (status == 0 and all(c['passed'] for c in report['checks'])
                        and all(item['matches'] or item['observed'] == 'unknown'
                                for item in limit_checks.values()))
    line = json.dumps(report, allow_nan=False, separators=(',', ':'))
    report_path = artifact / 'report.json'
    report_path.write_text(line + '\n')
    digest = hashlib.sha256(report_path.read_bytes()).hexdigest()
    (artifact / 'report.sha256').write_text(f'{digest}  report.json\n')
    print(line, flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(run_copy(Path(sys.argv[2])) if sys.argv[1:2] == ['--run-copy'] else main())
