# commit-journal

`commit-journal` is a segmented transaction write-ahead log for an embedded database. It runs on Python 3.11 or later on POSIX systems and uses only the standard library.

## Run the service

```sh
python3 -B -m commit_journal --dir /tmp/example-journal serve --port 0
```

The service takes an exclusive lock on the data directory and prints a JSON object with the actual port and `127.0.0.1`. Use that port in a second terminal. Each file passed to `append` supplies one binary record in argument order.

```sh
python3 -B -m commit_journal append --port "$PORT" --id transaction-1 /tmp/record-a /tmp/record-b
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
| Status | `{"op":"status"}` | Sequence, committed segment count, active end offset, journal bytes, and checkpoint sequence |
| Checkpoint | `{"op":"checkpoint"}` | `{"ok":true,"sequence":1}` |
| Replay | `{"op":"replay","from":1}` | One `type: "transaction"` object per transaction with `sequence`, `id`, and `records`, followed by a `type: "end"` object whose `sequence` is the captured upper bound |
| Consume | `{"op":"consume","name":"archiver"}` | `{"ok":true,"sequence":0}` with the durable confirmed sequence; the connection now owns the consumer session |
| Read | `{"op":"read","name":"archiver","limit":32}` | Same stream shape as replay, delivered from the session position; `limit` is optional |
| Confirm | `{"op":"confirm","name":"archiver","sequence":7}` | `{"ok":true,"sequence":7}` with the durable confirmed sequence |

A named consumer is held by one connection at a time. `consume` takes over the name: the connection becomes the session owner, and the previous session — even if still connected — can no longer read or confirm. The reply sequence is the durably confirmed position; a new name starts at 0, so its first read delivers from sequence 1. `read` streams transactions committed when the request starts, in order and with their original sequences, IDs and records, and advances the session position past what it delivered. `confirm` records that the continuous prefix up to the given sequence has been processed; it is rejected when it exceeds what the current session has been delivered, and re-confirming an already-confirmed sequence is a no-op that never moves the position back. Confirmations share the bounded write queue with appends and are durable before their reply, so a confirmed prefix survives an immediate service exit. Consumption never allocates transaction sequences.

IDs are nonempty UTF-8 strings and records are standard base64 strings, including the empty string for a zero-byte record. The request limit is 65,536 wire bytes including LF. A batch contains 1 to 32 records. Each replay transaction arrives in a single JSON line. Replay starts at the requested positive sequence, inclusive, and captures the upper bound before streaming. Errors use `{"ok":false,"error":"…"}`. An overlong request receives an error and the server closes the connection. The single writer admits up to 32 writes including the active operation, and rejects further writes when full. Append and checkpoint share the queue.

A local supervisor can use `--pipe-fds READ,WRITE` on either CLI endpoint to carry the same protocol over inherited anonymous pipes. Give the server one pair per connection by repeating the flag, with the read descriptor carrying requests and the write descriptor carrying replies. Pass the opposite endpoints to each client. `serve` reports `{"transport":"inherited-pipes"}` in this mode.

## Files and recovery

The segment target defaults to 64 KiB and can be set with `serve --segment-target BYTES`. A frame stays within one segment, even when its size exceeds the target. Each segment header, transaction frame, durable boundary and checkpoint uses a versioned, length-delimited big-endian envelope with a sequence field and a SHA-256 checksum. The segment header also identifies the first transaction sequence. The durable boundary identifies the last committed sequence and the active segment and end offset. The checkpoint records the verified position and the transaction ID index at its sequence. Named-consumer confirmations live in a `consumers` envelope of the same form, mapping each consumer name to its confirmed sequence, and are published like the commit boundary.

Append writes and synchronizes the segment first. For a new segment it then synchronizes the data directory before staging the commit boundary. Publishing the boundary synchronizes the staged file, atomically replaces `commit`, and synchronizes the parent directory. The server acknowledges after publication. An I/O or integrity error stops the service, so recovery can resolve any uncertain outcome from the stored boundary.

Startup validates every committed segment and frame, including sequences, frame lengths and checksums. It compares a present checkpoint against the committed prefix and uses its verified index to incorporate later frames. With no checkpoint, startup rebuilds the index from the retained log. A present consumer registry is validated against the committed prefix as well. A corrupt committed range or invalid published metadata causes startup to exit with the affected location. After validation, recovery truncates the uncommitted active suffix and removes any orphan next-segment candidate or abandoned metadata staging files. History is retained. The 128 MiB limit includes segment and metadata bytes and reserves room for each staged publication before writing. Capacity errors leave the existing commit boundary intact.

## Offline verification

```sh
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
```

The baseline checks the original module path, compiles the source in an isolated temporary copy, runs the standard-library tests, and starts real service subprocesses for the workload. The fault suite stops children at commit barriers, sends `SIGKILL`, then restarts and checks raw files and client-visible transactions. Tests also cover queue backpressure, corrupt committed data, retry semantics, checkpoints, tail cleanup and captured replay boundaries. The consumer suite covers takeover handoffs with an overlapping confirmation, `SIGKILL` before and after a confirmation becomes durable, and an archiving consumer running concurrently with the write workload.

Each round uses seed 18041, two clients, 512 transactions, and four 128-byte records per transaction. Each round uses a new data directory. One warmup precedes three measured rounds. The report records the median throughput and median of per-round nearest-rank p95 append latencies from the monotonic clock, plus the maximum service-process RSS from `wait4` across measured rounds. Linux reports that RSS in KiB. On Darwin it is converted from bytes to KiB. The fault suite is outside the timed rounds.

The final stdout line is the `systems-baseline-v1` JSON object. Its artifact directory contains the execution log, command details, report and SHA-256 digest. The runner reports the observed machine and cgroup limits. Set `BASELINE_IMAGE` and `BASELINE_IMAGE_DIGEST` from the verified execution environment if available. These fields otherwise report `unknown`. The baseline uses TCP loopback when available and inherited pipes when the sandbox denies TCP creation or bind. The report identifies the transport used. For comparable measurements, run with the same interpreter, transport and resource limits, using an isolated environment with two CPUs, 2048 MiB of memory, a 128-PID limit and external networking disabled.
