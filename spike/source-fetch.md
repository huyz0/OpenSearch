# Stored source fetch spike

Stock is OpenSearch 3.9.0 (4ee42a94e87f66fbf1e62a9871b1b87f91e02472) with
[huyz0/lucene-rust main at a7cba9b1](https://github.com/huyz0/lucene-rust/tree/a7cba9b16635e2d7c0204ab7999f63efc2e4771d).
The comparison uses this branch's server, core and XContent changes and
[the fetch-only plugin patch](source-fetch.patch) applied to that same main.
The earlier ingest plugin patch is excluded. Both nodes loaded the same optimized
mimalloc native library (SHA-256 db4ef955bb034140ba18e0e7ebc7c623a0813159c25cd35e775a9bd687532872).

## Ownership and copy budget

* Rust fills native output on a downcall. The existing batch reader can already hand a
  retired heap array to a FieldsVisitor. The plugin now marks that ownership explicitly.
  For large individual reads it bypasses replay scratch and copies the source directly
  into a dedicated heap array. Derived, deferred and fallback paths can do extra work.
* For eligible JSON objects of at least 1,024 bytes the REST builder writes framing into
  channel pages. It records source positions after flushing Jackson, then interleaves
  the stable slices after the last buffer growth. Netty can wrap the components.
  The channel releases its framing pages on completion. No borrowed native pointer
  or recyclable plugin buffer crosses the asynchronous boundary.
* Direct search bypasses the REST builder. Its JSON writer retains the hit array and
  the visitor retires it before the next read. This avoids growing a contiguous
  response around each large source.
* The target is one native-to-heap payload transfer and zero additional source copies
  into JSON framing for eligible reads. Storage decoding, native staging, remote
  shards, compression, TLS and socket writes are outside that budget. No source
  bytes travel through a Rust-to-Java upcall. Existing breaker grants and lifecycle
  callbacks remain possible. This experiment did not count all process upcalls.
* Only exact known retaining visitors can lend their arrays. The REST optimization
  skips pretty printing, XContent filtering, compressed inputs and format conversion.
  Source filtering can materialize a separate result. Each response retains at most
  256 slices before reverting to normal writes. A slice can pin its whole batch
  until the response completes. Slow clients and multi-shard workloads need testing.

## Loopback HTTP results

Each cell gives the median across eight alternating pairs. Rates are requests/s.
Changes are medians of within-pair ratios, so they may differ from ratios of medians.
Intervals are descriptive 95% paired bootstrap intervals (5,000 resamples).
The longer run used 64 KiB payloads and 16 documents per request except single GET.

| API | Stock | Spike | Paired change | Interval | p95 ms stock → spike | Server CPU µs/request stock → spike |
|---|---:|---:|---:|---:|---:|---:|
| Regular search | 1,346 | 1,414 | +5.4% | +3.7 to +6.2% | 3.91 → 3.66 | 1,391 → 1,242 |
| Direct search | 1,121 | 1,451 | +30.1% | +28.8 to +30.3% | 5.63 → 3.60 | 1,680 → 1,070 |
| Multi-get | 1,385 | 1,448 | +4.6% | +2.2 to +7.6% | 3.72 → 3.55 | 1,223 → 1,070 |
| GET | 7,069 | 7,152 | +1.2% | −0.4 to +1.7% | 0.745 → 0.756 | 193 → 182 |

In the shorter 64 KiB run the corresponding changes were +5.5%, +6.2%, +4.7%
and +0.6%. Direct search was particularly sensitive to trial length and JVM state.
The stock rate decreased in the longer run. Treat 30% as workload-specific.
At 1 KiB the changes were −0.8%, −1.9%, +1.9% and +0.4% respectively.
All four small-payload intervals included zero.

## Separate JFR runs

Approximate JVM allocation in KiB per request from first-to-last thread allocation
counter deltas sampled every 100 ms, including background JVM work. Each node
served 2,400 requests per 16-hit case or 14,000 GETs with 64 KiB payloads.

| API | Stock | Spike | Savings |
|---|---:|---:|---:|
| Regular search | 1,130.1 | 1,110.0 | 1.8% |
| Direct search | 2,109.0 | 1,085.8 | 48.5% |
| Multi-get | 1,166.1 | 1,146.0 | 1.7% |
| GET | 88.1 | 86.7 | 1.5% |

Regular REST responses reuse pages. Removing a 1 MiB copy can save only about
20 KiB of freshly allocated heap. In regular search, JFR recorded 104 inclusive
samples in BytesStreamOutput.writeBytes on stock and none on the spike.
Direct search grew fresh arrays. JsonOut.room appeared in 115 inclusive samples
on stock and none on the spike. Samples are statistical and do not count copies.

## Reproduction

Apply `git apply /path/to/OpenSearch/spike/source-fetch.patch` in the pinned
Lucene Rust checkout. Build the plugin against this branch's jars. The experiment
compiled changed Java classes into private copies of the stock jars and used
Gradle bundlePlugin and Cargo's dist profile. Run two isolated single-node
instances on Linux with 2 GiB heaps, 8 active processors, CPUs 2–9, accelerated
engine enabled and a 512 MiB native indexing buffer. Use ports 19271 and 19272,
with nodectl node names main and spike. Set NODE_HOME for their PID files.

Run from the fetch directory on fresh dedicated nodes with the client pinned
to CPUs 10–17. The setup creates src-1024 and src-65536, each with 1,024
deterministic documents on one primary, no replicas, refreshed, flushed and
force-merged. The JSON payload field contains the target number of bytes plus a
small envelope. Four keep-alive clients read the entire HTTP response. Search
uses varying ranges with request caching disabled. Requesting version forces
regular search. GET and multi-get use realtime=false. Plugin counters checked
direct requests and native document fetches in every timed trial.

```sh
taskset -c 10-17 python3 run.py setup
taskset -c 10-17 python3 run.py bench > timed.jsonl
# For profiling, place a JFR configuration named detailed.jfc in this directory.
# Set ThreadAllocationStatistics to 100 ms and ExecutionSample to 2 ms.
taskset -c 10-17 python3 run.py profile > profile.jsonl
taskset -c 10-17 python3 run.py long > long.jsonl
python3 stats.py timed.jsonl
python3 stats.py long.jsonl
python3 verify.py
```

Short trials discard three warm-up pairs. Longer trials discard one pair and
measure 1,280 requests or 7,000 GETs per node per pair. No recordings ran during
timed trials. Outside timing, both nodes passed ID and source comparisons,
pretty printing, source includes, source suppression, response filtering,
concurrent reads and 300-document multi-get across the slice cap. A focused
JUnit test checks backing-array identity, offsets, framing growth, reset and
fallbacks. The full OpenSearch test suite was not run.
