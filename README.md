# commit-journal

`commit-journal` is a segmented transaction write-ahead log for an embedded database. It runs on Python 3.11 or later on POSIX systems and uses only the standard library.

## Run the service

```sh
python3 -B -m commit_journal --dir /tmp/example-journal serve --port 0
```

The service takes an exclusive lock on the data directory and prints a JSON object with the actual port and `127.0.0.1`. Use that port in a second terminal. Each file passed to `append` supplies one binary record in argument order.

```sh
python3 -B -m commit_journal append --port "$PORT" --id transaction-1 /tmp/record-a /tmp/record-b
python3 -B -m commit_journal cancel --port "$PORT" --id transaction-2
python3 -B -m commit_journal status --port "$PORT"
python3 -B -m commit_journal checkpoint --port "$PORT"
python3 -B -m commit_journal replay --port "$PORT" --from 1
```

The CLI exits 0 on success, 1 on rejection, an I/O or protocol failure, or a missing reply, and 2 on command-line usage errors. On a missing reply, retry with the same ID and bytes. Identical retries return the original sequence. Reusing an ID with different records returns an error. A restarted service uses the same transaction IDs and sequences.

## Protocol

Send one UTF-8 JSON object per line, including a terminating LF. A connection can carry successive requests. Read each response through its final line before sending the next request on that connection.

| Operation | Request | Successful response |
| --- | --- | --- |
| Append | `{"op":"append","id":"tx-1","records":["AAE=","/w=="]}` | `{"ok":true,"sequence":1}` |
| Cancel | `{"op":"cancel","id":"tx-2"}` | `{"ok":true,"canceled":true}` |
| Status | `{"op":"status"}` | Sequence, committed segment count, active end offset, journal bytes, and checkpoint sequence |
| Checkpoint | `{"op":"checkpoint"}` | `{"ok":true,"sequence":1}` |
| Replay | `{"op":"replay","from":1}` | One `type: "transaction"` object per transaction with `sequence`, `id`, and `records`, followed by a `type: "end"` object whose `sequence` is the captured upper bound |

IDs are nonempty UTF-8 strings and records are standard base64 strings, including the empty string for a zero-byte record. The request limit is 65,536 wire bytes including LF. A batch contains 1 to 32 records. Each replay transaction arrives in a single JSON line. Replay starts at the requested positive sequence, inclusive, and captures the upper bound before streaming. Errors use `{"ok":false,"error":"…"}`. An overlong request receives an error and the server closes the connection. The single writer admits up to 32 writes including the active operation, and rejects further writes when full. Append, cancel and checkpoint share the queue.

### Cancellation

`cancel` withdraws a transaction ID before its append executes. It applies to IDs that have not started appending, and may arrive before that ID's append request does. A successful reply means the result is durable:

- The canceled ID is rejected by every later append, whether the records match the original request or differ. Automatic retries carrying the original ID can never enter the log.
- Re-sending a cancel for the same ID returns the same successful conclusion; cancellation is idempotent and durable across restarts.
- Cancels consume no transaction sequence, produce no replay records and do not appear in checkpoints.
- An ID whose append has already committed is explicitly refused cancellation; retrying the original bytes still returns the original sequence, while different bytes remain rejected.
- An append that has already started executing when the cancel is admitted still runs to its existing commit or failure; the cancel cannot interrupt it. A cancel admitted while an append for the same ID is still queued behind an in-flight write supersedes that queued append, which is rejected without consuming a sequence.

The caller may only stop tracking an ID after receiving the durable `{"ok":true,"canceled":true}` reply; a dropped connection conveys no conclusion until the outcome is confirmed after reopening.

A local supervisor can use `--pipe-fds READ,WRITE` on either CLI endpoint to carry the same protocol over inherited anonymous pipes. Give the server one pair per connection by repeating the flag, with the read descriptor carrying requests and the write descriptor carrying replies. Pass the opposite endpoints to each client. `serve` reports `{"transport":"inherited-pipes"}` in this mode.

## Files and recovery

The segment target defaults to 64 KiB and can be set with `serve --segment-target BYTES`. A frame stays within one segment, even when its size exceeds the target. Each segment header, transaction frame, durable boundary, cancel index and checkpoint uses a versioned, length-delimited big-endian envelope with a sequence field and a SHA-256 checksum. The segment header also identifies the first transaction sequence. The durable boundary identifies the last committed sequence and the active segment and end offset. The checkpoint records the verified position and the transaction ID index at its sequence. The cancel index, published atomically as `cancel` with envelope magic `CNCL` and sequence zero, holds the durable set of canceled transaction IDs; directories created before cancellation existed simply have no such file and are accepted as before.

Append writes and synchronizes the segment first. For a new segment it then synchronizes the data directory before staging the commit boundary. Publishing the boundary synchronizes the staged file, atomically replaces `commit`, and synchronizes the parent directory. The server acknowledges after publication. Cancel stages and atomically publishes `cancel` the same way, with barriers before and after publication for fault tests, and acknowledges only after the replacement and directory sync. An I/O or integrity error stops the service, so recovery can resolve any uncertain outcome from the stored boundary or cancel file.

Startup validates every committed segment and frame, including sequences, frame lengths and checksums. It compares a present checkpoint against the committed prefix and uses its verified index to incorporate later frames. A present cancel file is parsed and checksummed; its IDs may not intersect committed transaction IDs, or startup exits with the affected location. A corrupt committed range or invalid published metadata causes startup to exit with the affected location. After validation, recovery truncates the uncommitted active suffix and removes any orphan next-segment candidate or abandoned metadata staging files (`commit.tmp`, `checkpoint.tmp`, `cancel.tmp`). History is retained. The 128 MiB limit includes segment and metadata bytes — including the cancel index — and reserves room for each staged publication before writing. Capacity errors leave the existing commit boundary and cancel index intact.

## Offline verification

```sh
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_cancel.py
```

The baseline checks the original module path, compiles the source in an isolated temporary copy, runs the standard-library tests, and starts real service subprocesses for the workload. The fault suite stops children at commit barriers, sends `SIGKILL`, then restarts and checks raw files and client-visible transactions. Tests also cover queue backpressure, corrupt committed data, retry semantics, checkpoints, tail cleanup and captured replay boundaries. The cancel suite adds the deterministic three-connection interleave (an append parked at its commit barrier, a full append queued behind it, and a cancel of the queued ID from a third connection), cancellation before and after the durable publication kill points, cancel capacity refusal, cancel-index recovery and a mixed append/cancel workload with reopen follow-ups.

Each round uses seed 18041, two clients, 512 transactions, and four 128-byte records per transaction. Each round uses a new data directory. One warmup precedes three measured rounds. The report records the median throughput and median of per-round nearest-rank p95 append latencies from the monotonic clock, plus the maximum service-process RSS from `wait4` across measured rounds. Linux reports that RSS in KiB. On Darwin it is converted from bytes to KiB. The fault suite is outside the timed rounds.

The final stdout line is the `systems-baseline-v1` JSON object. Its artifact directory contains the execution log, command details, report and SHA-256 digest. The runner reports the observed machine and cgroup limits. Set `BASELINE_IMAGE` and `BASELINE_IMAGE_DIGEST` from the verified execution environment if available. These fields otherwise report `unknown`. The baseline uses TCP loopback when available and inherited pipes when the sandbox denies TCP creation or bind. The report identifies the transport used. For comparable measurements, run with the same interpreter, transport and resource limits, using an isolated environment with two CPUs, 2048 MiB of memory, a 128-PID limit and external networking disabled.

The cancel acceptance (`systems-cancel-v1`) runs under the same fixed two-CPU, 2048-MiB, 128-PID environment and records the observed cgroup limits in its report. Each of one warmup and three measured rounds uses a fresh empty directory and the same interpreter, local file system and transport. Two connections each issue 512 ordinary appends of four 128-byte records generated with seed 18041, while a third connection sequentially cancels 256 new IDs disjoint from the append IDs. Each round requires zero append failures, timeouts and resends and 256 successful cancels; after reopening, the replay must contain exactly the 1024 appends with contiguous sequences and complete records, all 256 canceled IDs must be rejected, and a new ID must take sequence 1025.
