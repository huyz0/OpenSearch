# Direct search CPU experiment

Apply [unified-plugin.patch](unified-plugin.patch), then [decoded-source.patch](decoded-source.patch) to huyz0/lucene-rust at 8af8e878adc13f9493e17e141fd81676325a5a1e. The overlay changes five plugin classes including one new class. It needs no further core API, reflection, new Rust callback or native ABI. The original unified patch still works on its own.

## What changes

For a node serving repeated large unfiltered hits on the spike, set `search.accelerated.direct.source_cache_mb: 80` in opensearch.yml and restart. The default is 0. This experiment keeps the existing Rust-owned document result, which already contains the stored fields, in an access-ordered map. A hit still runs the query and replays the fields through the visitor. It avoids the per-hit document downcall, repeated decoding and regeneration of the native buffer. It still writes the entire payload to the socket.

Only the direct transport path for non-live, non-derived, unfiltered source can retain results. The key is the exact Lucene leaf reader cache key and document ID. Closing that reader drops its entries. The map and pending responses hold separate references. The last reference returns the original pointer and size to Rust. The source is read-only while shared. The limit covers retained native payloads, in addition to the existing 128 MiB in-flight limit, map metadata and allocator overhead. This is a node-wide cache with a synchronized LRU. It retains plaintext across requests, so evaluate data-retention requirements and cross-index contention before use.

Check `decoded_hits`, `decoded_misses`, `decoded_bytes`, `decoded_evictions` and `native_source_live` at `/_plugins/accelerated/stats`. Small results under 8 KiB can register misses but are never admitted. Leave the setting at zero for scans and low-reuse traffic.

## Measurement

OpenSearch 3.9.0, JDK 25, WSL2 on i5-13600KF, one primary, no replicas, force-merged. Each server had 2 GiB heap and CPUs 2–9. Four keep-alive clients on CPUs 10–17 read complete HTTP responses over loopback, without TLS, compression or request caching. The primary workload varies the lower bound of a range query over 1,024 documents and returns 16 hits with 64 KiB of deterministic hex per source, about 1 MiB per request. The 80 MiB setting holds the full working set of about 64 MiB. Short runs on a shared host are sensitive to load.

The initial Python client run showed only 1% higher throughput for a hot cache. After further JVM warmup, a C socket driver reduced client overhead. Compare within a series only. Timing runs exclude JFR. Medians use eight rotated and reversed rounds, with startup and warmup excluded. CPU is process user plus system time per request from Linux procfs, including JVM background threads. P95 is the median of round p95s. Raw paired changes and bootstrap intervals are in [results.txt](direct-cpu/results.txt). Intervals describe round variability on this host.

## Identical plugin binary

All three Rust configurations ran the rebuilt Linux x86-64 ZIP with SHA-256 `511b484229d7c800f234259a97919639fece0ceb32e51ef3d585bc943782270d`. The no-plugin baseline used plain OpenSearch with Java Lucene. Checked IDs and sources against Java and verified direct-search counter deltas on every Rust run.

| Configuration | Requests/s | CPU µs/request | User µs | Kernel µs | p95 ms |
|---|---:|---:|---:|---:|---:|
| Plain Java | 1,200 | 2,515 | 2,268 | 247 | 3.83 |
| Stock core + Rust | 2,094 | 1,139 | 927 | 215 | 2.34 |
| Spike + Rust, disabled | 2,374 | 1,146 | 814 | 332 | 2.07 |
| Spike + Rust, hot | 3,458 | 647 | 289 | 358 | 1.49 |

The core alone gained 12.3% in paired throughput. Its paired CPU change was +2.3% with a bootstrap interval from −4.4% to +6.1%. The warm cache added 46.8% paired throughput and saved 44.6% paired CPU versus the disabled spike. Ratios of medians differ slightly from medians of paired ratios. Absolute throughput is specific to this driver and machine.

## Why the allocation win is larger than the CPU win

The earlier 6.5% CPU increase compared two Rust nodes. Both already ran the native query. Deleting the final heap staging allocation removed about 1 MiB per request from Java allocation accounting. It did not remove the native fetch, earlier copies, response framing, TCP transfer or kernel copy. Stock staged bytes and used write. The spike used writev across interleaved source slices and JSON framing. In the first C-driver series, median system CPU rose from 208 to 320 microseconds even as user CPU fell from 1,006 to 798. The historical total CPU increase is not a fixed penalty. The measurements isolate a higher socket cost but cannot reconstruct the exact historical split.

Separate JFR CPU profiles of 5,400 requests each found 781 inclusive samples under NativeSearch.document on the original spike, 72 under NativeSearch.search and 333 under SocketDispatcher.writev0. On the warm cache path the document call disappeared, with 58 query samples and 275 in writev0. Plain Java had 1,863 top-frame samples in LZ4.decompress. The native downcall samples include time inside Rust and do not distinguish decompression from other work inside Rust. Thread allocation deltas were about 62.1 kB/request on the original spike and 62.5 kB with the warm cache. The CPU gain came without another heap reduction.

## Other workloads

The first series compared plain Java, the original unified ZIP on stock and spike, and the new ZIP with the cache enabled. The original spike delivered 2,382 requests/s versus 1,223 on Java and 2,099 on stock plus Rust. The warm cache delivered 3,504. Small responses were noisy.

| Workload | Java req/s | Original spike req/s | Cache enabled req/s |
|---|---:|---:|---:|
| Count only, exact total | 11,986 | 15,251 | 14,957 |
| 16 IDs, source disabled | 1,899 | 5,662 | 5,648 |
| 16 × 1 KiB | 7,118 | 9,309 | 9,339 |

A separate 128 MiB sequential sweep with four measured rounds caused 146,496 evictions including warmup. Only 752 of 147,456 lookups hit. Median throughput was 1,509 versus 1,523 requests/s and CPU rose from 1,764 to 1,947 microseconds/request. Closing the index brought retained and in-flight counters back to zero. Four updates with refresh and repeated reads returned the current source and a subsequent delete returned no hits. This is a spike. Slow-client cancellation, high concurrency, secured clusters and long-duration memory behavior need further tests.

## Counterexample on a larger query

On 131,072 documents, an exact count of two varying numeric range filters with request and index query caching disabled ran at 4,784 requests/s on Java and 2,446 on the Rust plugin. Six alternating rounds of 4,000 requests followed separate profiling. Five representative counts matched independently computed results. Every measured plugin request used direct search with zero fetches. JFR placed 2,186 CPU samples in NativeSearch.search during a 12,000-request profile. The next investigation here is the native execution of the range intersection. JFR cannot separate its internal operations. This result rules out assuming a universal 2–3× speedup or attributing the slowdown to response copies.

## Reproduction

Use disposable local test nodes. From [direct-cpu](direct-cpu), set NODE_HOME so that $NODE_HOME/nodes/<name>/pid holds each Linux process ID. Build the client with `gcc -O3 -pthread http.c -o http`. For the identical ZIP trial, use the ports and node names in same-run.py. Set run.ports to that mapping and call run.setup(65536) once against empty nodes. Then run `taskset -c 10-17 python3 same-run.py > same.jsonl` followed by `python3 paired.py same.jsonl`. The summary fields are variant, rounds, requests/s, total CPU, user CPU, system CPU and p95 ms. Pair lines show median paired percent change and approximate 95% bootstrap intervals for throughput then CPU.

For the first series, the defaults in run.py map corestock and corespike to the original ZIP, plain to Java and fast to the new ZIP. Populate both sizes with run.setup and run `taskset -c 10-17 python3 measure.py corestock plain corespike fast > final.jsonl`. The compute.py control creates a separate compute index on plain and fast. CPUTimeSample stacks from JDK 25 recordings can be summarized with `java Analyze.java recording.jfr`.
