# Buffer ownership decision

**Use Rust-owned results for the direct source path.** Keep the Java page
implementation as an optional experiment. It saves CPU for predictable large
documents, but the measured throughput difference there is inconclusive and
the variable-size case costs more CPU and retained space.

Both variants use the same [direct Netty channel and completion protocol](native-source-fetch.md).
Rust returns a complete owned document and Java attaches a scoped view.
The last release invokes the Rust deallocator by downcall. This keeps allocation
and deallocation in the same allocator. Rust allocation and growth can still
copy internally. Ordinary source delivery needs no callback into Java.

The Java variant checks out 260 KiB direct pages, packs successive documents
into them and passes the remaining region to Rust via a synchronous downcall.
A new FFI function encodes into that region using the existing bounded batch
sink. The older single-document caller-buffer function first built a Rust Vec.
Overflow discards partial output and retries with a fresh page or falls back to
Rust ownership. Pages reenter the pool only after response and transport release.
The idle pool can hold 64 pages (16.25 MiB) outside the live lease gauge. Java
direct memory also has its own JVM limit. Neither implementation eliminates
decoding, framing, or kernel work.

## Paired direct search measurements

Four clients, 16 hits per response, alternating order, one local shard. Rates
and CPU are per-variant medians. Java throughput change is the median of paired
ratios, with a descriptive bootstrap interval. Absolute rates vary across runs.
The 1 KiB case exercises fallback because the native source threshold is 8 KiB.
It measures the overhead of each policy for small documents.

| Payload | Rust req/s | Java req/s | Java vs Rust | 95% interval | CPU µs/request Rust → Java |
|---|---:|---:|---:|---:|---:|
| 1 KiB | 5,892 | 5,691 | −5.8% | −9.4% to −0.7% | 277 → 387 |
| 64 KiB | 1,318 | 1,372 | +0.5% | −2.7% to +4.2% | 1,234 → 1,137 |
| Mixed | 384 | 380 | −1.1% | −4.6% to +10.2% | 4,203 → 4,922 |

Mixed requests rotated across 1, 60, 225 and 384 KiB fields. Over 2,560
requests per variant including warm-ups, Java recorded 9,600 page retries and
10,240 oversized fallbacks. Accounted live high-water marks were 10.48 MiB
for Rust and 14.65 MiB for Java. Both drained to zero. These figures exclude
pool capacity after release and are not process RSS.

JFR thread allocation deltas at 64 KiB were 162,716,496 bytes (Rust) and
163,975,160 bytes (Java) for 2,400 requests each, about 66 KiB per request
either way. At 1 KiB they were 560,651,640 and 563,319,304 bytes over 6,000
requests. Separate profiles ran after warm-up and explicit GC. Correctness checks
compared IDs and full sources including concurrent reads, filtering and mixed sizes.

## Repeat

Use the native experiment's stock and spike nodes. Add a third node named
java on port 19274 with the same OpenSearch core. For that node only apply
[java-direct-overlay.patch](java-direct-overlay.patch) **after**
[native-source-fetch.patch](native-source-fetch.patch) to Lucene Rust 8af8e878.
Rebuild both the native dist library and plugin. Use the same one-shard setup
for java. Run owners.py check, bench and profile separately, then mixed.py
on fresh scratch nodes. The scripts use spike for Rust and java for Java pages.
The [fixed trials](fetch/owner-results.jsonl) use three warm-ups and eight
measured pairs. The [mixed trials](fetch/mixed-results.jsonl) use two warm-ups
and six measured pairs. Negative repetitions are warm-ups. The mixed workload
label replaces the generic runner's numeric size placeholder.
