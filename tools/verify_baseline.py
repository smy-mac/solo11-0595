#!/usr/bin/env python3
"""Build and measure the journal offline in a temporary source copy."""
import base64
import contextlib
import hashlib
import json
import math
import os
import platform
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SEED = 18041
CONCURRENCY = 2
TRANSACTIONS = 512
BATCH = 4
RECORD_SIZE = 128
TARGET = 65536
WARMUP = 1
REPETITIONS = 3
ROUND_TIMEOUT = 45
ROOT = Path(__file__).resolve().parents[1]
PYTHON = sys.executable or shutil.which('python3', path=os.environ.get('PATH', '/usr/local/bin:' + os.defpath))
WORKLOAD = {'records': TRANSACTIONS * BATCH, 'transactions': TRANSACTIONS,
            'concurrency': CONCURRENCY, 'warmup': WARMUP, 'repetitions': REPETITIONS,
            'seed': SEED, 'records_per_transaction': BATCH, 'bytes_per_record': RECORD_SIZE,
            'segment_target_bytes': TARGET, 'round_timeout_seconds': ROUND_TIMEOUT}


class TestResults(unittest.TextTestResult):
    def __init__(self, *args):
        super().__init__(*args)
        self.checks = []

    def stopTest(self, test):
        bad = self.failures + self.errors + self.skipped + self.expectedFailures
        self.checks.append({'name': test.id().split('.')[-1],
                            'passed': all(item != test for item, _ in bad)})
        super().stopTest(test)


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def performance_round(directory, inputs):
    from commit_journal.protocol import append_request
    from tests.support import Server
    from tests.test_journal import transactions

    deadline = time.monotonic() + ROUND_TIMEOUT
    barrier = threading.Barrier(CONCURRENCY + 1)
    with Server(directory, target=TARGET) as server:
        def generate(worker):
            result = []
            with server.client(timeout=4) as client:
                barrier.wait(timeout=5)
                for index in range(worker, TRANSACTIONS, CONCURRENCY):
                    require(time.monotonic() < deadline, 'performance round timed out')
                    request = append_request(str(index), inputs[index])
                    start = time.monotonic_ns()
                    reply = client.call(request)
                    elapsed_ms = (time.monotonic_ns() - start) / 1e6
                    require(reply.get('ok') is True, f'append failed: {reply}')
                    result.append((reply['sequence'], index, elapsed_ms))
            return result

        with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
            futures = [pool.submit(generate, worker) for worker in range(CONCURRENCY)]
            start = time.monotonic_ns()
            barrier.wait(timeout=5)
            submitted = sorted(item for future in futures for item in future.result())
            elapsed = (time.monotonic_ns() - start) / 1e9
        expected = list(range(1, TRANSACTIONS + 1))
        require([seq for seq, _, _ in submitted] == expected, 'missing or duplicate commit sequence')
        with server.client(timeout=4) as client:
            status = client.call({'op': 'status'})
            require(status['segments'] > 1, 'workload failed to rotate segments')
            rows, upper = transactions(client)
        require(upper == TRANSACTIONS and [row['sequence'] for row in rows] == expected,
                'replay did not match captured commit boundary')
        for row, (_, index, _) in zip(rows, submitted):
            require(time.monotonic() < deadline, 'performance verification timed out')
            require(row['id'] == str(index) and
                    [base64.b64decode(value) for value in row['records']] == inputs[index],
                    'replay diverged from acknowledged payload')
    require(server.process.returncode == 0, 'service returned a nonzero exit status')
    latencies = sorted(item[2] for item in submitted)
    return {'throughput': TRANSACTIONS / elapsed,
            'p95_ms': latencies[math.ceil(0.95 * len(latencies)) - 1],
            'peak_rss_kib': server.rss_kib, 'segments': status['segments']}


def run_copy(artifact):
    sys.path.insert(0, str(ROOT))
    from tests.support import COMMANDS, transport
    import commit_journal.journal as journal

    require(Path(journal.__file__).resolve().is_relative_to(ROOT), 'import escaped isolated copy')
    result = {'isolated_module': str(Path(journal.__file__).resolve()),
              'transport': transport(), 'checks': [], 'rounds': [], 'measurements': []}
    try:
        tests = unittest.defaultTestLoader.discover(str(ROOT / 'tests'), top_level_dir=str(ROOT))
        run = unittest.TextTestRunner(verbosity=2, resultclass=TestResults).run(tests)
        result['checks'].extend(run.checks)
        with tempfile.TemporaryDirectory(prefix='workload-') as folder:
            generator = random.Random(SEED)
            inputs = [[generator.randbytes(RECORD_SIZE) for _ in range(BATCH)]
                      for _ in range(TRANSACTIONS)]
            for index in range(WARMUP + REPETITIONS):
                measured = performance_round(Path(folder) / str(index), inputs)
                print(json.dumps({'round': index, 'warmup': index < WARMUP, **measured}), flush=True)
                result['rounds'].append({'warmup': index < WARMUP, **measured})
        rounds = result['rounds'][WARMUP:]
        for name, unit, value in (
            ('throughput', 'ops/s', statistics.median(r['throughput'] for r in rounds)),
            ('commit_p95', 'ms', statistics.median(r['p95_ms'] for r in rounds)),
            ('peak_rss', 'KiB', max(r['peak_rss_kib'] for r in rounds)),
        ):
            require(math.isfinite(value) and value > 0, f'invalid {name} measurement')
            result['measurements'].append({'name': name, 'unit': unit, 'value': value})
        result['checks'].append({'name': 'concurrent acknowledgements and cross-segment replay', 'passed': True})
        return 0 if run.wasSuccessful() else 1
    except Exception:
        traceback.print_exc()
        result['checks'].append({'name': 'concurrent workload and measurement', 'passed': False})
        return 1
    finally:
        result['commands'] = COMMANDS
        (artifact / 'execution.json').write_text(json.dumps(result, indent=2) + '\n')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def runtime():
    limits = {}
    for name in ('cpu.max', 'memory.max', 'pids.max'):
        path = Path('/sys/fs/cgroup') / name
        limits[name] = path.read_text().strip() if path.is_file() else 'unknown'
    return {'machine': platform.node(), 'os': platform.system(), 'release': platform.release(),
            'architecture': platform.machine(), 'python': platform.python_version(),
            'image': os.environ.get('BASELINE_IMAGE') or 'unknown',
            'image_digest': os.environ.get('BASELINE_IMAGE_DIGEST') or 'unknown',
            'cgroup_limits': limits}


def main():
    artifact = Path(tempfile.mkdtemp(prefix='commit-journal-baseline-'))
    log_path = artifact / 'baseline.log'
    commands = [{'argv': [PYTHON, '-B', str(Path(__file__).resolve())], 'cwd': str(Path.cwd())}]
    report = {'kind': 'systems-baseline-v1', 'workload': WORKLOAD, 'runtime': runtime(),
              'checks': [], 'measurements': [], 'artifacts': str(artifact),
              'measurement_scope': ('Median round throughput and median of round nearest-rank '
                                    'p95 client append latencies. Peak RSS is max of measured '
                                    'service subprocess wait4 ru_maxrss, Linux KiB '
                                    '(Darwin bytes converted to KiB).')}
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
                    shutil.copytree(ROOT / folder, copy / folder, ignore=shutil.ignore_patterns('__pycache__'))
                tmp = scratch / 'run'
                tmp.mkdir()
                env = dict(os.environ, PYTHONPATH=str(copy), TMPDIR=str(tmp),
                           PYTHONPYCACHEPREFIX=str(scratch / 'bytecode'), PYTHONDONTWRITEBYTECODE='1')
                build = execute([PYTHON, '-B', '-m', 'compileall', '-q', 'commit_journal', 'tests', 'tools'],
                                copy, env, 30)
                report['checks'].append({'name': 'offline bytecode build of isolated source', 'passed': build == 0})
                if build == 0:
                    status = execute([PYTHON, '-B', 'tools/verify_baseline.py', '--run-copy', str(artifact)],
                                     copy, env, 300)
        except Exception:
            with os.fdopen(os.dup(log.fileno()), 'w') as text, contextlib.redirect_stderr(text):
                traceback.print_exc()
            report['checks'].append({'name': 'baseline execution', 'passed': False})
    result_path = artifact / 'execution.json'
    if result_path.is_file():
        result = json.loads(result_path.read_text())
        report['checks'].extend(result.pop('checks'))
        commands.extend(result.pop('commands'))
        report.update(result)
    report['commands'] = commands
    report['log_sha256'] = digest(log_path)
    report['passed'] = status == 0 and bool(report['measurements']) and all(c['passed'] for c in report['checks'])
    line = json.dumps(report, allow_nan=False, separators=(',', ':'))
    report_path = artifact / 'report.json'
    report_path.write_text(line + '\n')
    (artifact / 'report.sha256').write_text(f'{digest(report_path)}  report.json\n')
    print(line, flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(run_copy(Path(sys.argv[2])) if sys.argv[1:2] == ['--run-copy'] else main())
