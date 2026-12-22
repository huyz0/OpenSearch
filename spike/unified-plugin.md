# Single accelerated-search plugin for both OpenSearch 3.9.0 cores

Use [unified-plugin.patch](unified-plugin.patch) **alone** on
[huyz0/lucene-rust 8af8e878](https://github.com/huyz0/lucene-rust/tree/8af8e878adc13f9493e17e141fd81676325a5a1e).
It includes the ingest and Rust-owned fetch changes. The experimental Java
page overlay is excluded. The server changes on this branch already expose
the required fast paths. This step adds no further OpenSearch APIs.

## Dispatch

The plugin constructor initializes CoreAccess before document processing.
Unbound Java method references link SourceToParse.uid and FieldsVisitor.ownedBinaryField
independently. Each try block contains one optional symbol and handles only
NoSuchMethodError. The direct response capability uses the DirectResponseBytes
class literal. Only a missing definition of that exact class selects fallback.
The JVM bytecode uses invokedynamic and ldc. There is no reflective lookup,
per-document exception probe or new native callback.

The native response subtype and the conversion to its superclass stay inside
SourceLease.Body. Stock code calls the common BytesReference/Releasable
interfaces. Stock never has to verify the missing superclass. UID reuse, owned
stored fields and direct responses use startup-initialized static final values.
This relies on the tested 3.9.0 symbols. A different distribution with a
same-named but incompatible class is outside this compatibility claim.

| Capability | Stock 3.9.0 | Spike 3.9.0 |
|---|---|---|
| core_uid_reuse | Encode ID with existing Uid | Borrow SourceToParse UID |
| core_owned_source | Existing FieldsVisitor | Hand off stable heap slices |
| core_direct_response | Heap components for eligible hits | Rust allocations held through Netty release |

The existing stats endpoint exposes those flags and native_source_wraps,
native_source_live and native_source_fallbacks. The stock direct response can
still retain heap arrays via the standard composite API. On both cores a hit
allocates its source array only on demand. Direct native framing starts with
a smaller per-hit estimate and can grow for long IDs or fields.

## Build and installation

Build once against the **spike** distribution and use the same ZIP on both
cores. Compile against jars that include the modified server, core and
XContent APIs. Use the matching OpenSearch modules and the plugin's normal
build prerequisites. For example, from the pinned Lucene Rust checkout

```sh
git apply /path/to/OpenSearch/spike/unified-plugin.patch
cargo build --locked --profile dist -p lucene-ffi --features mimalloc
gradle --max-workers 3 -p opensearch-plugin \
  -PopensearchLib="$SPIKE_DIST/lib" \
  -PnativeLib="$PWD/target/dist/liblucene_ffi.so" bundlePlugin -x cargoBuild
```

The local Linux x86-64 artifact has SHA-256
`0dea94f5623843918ee96240ce5043465efe611d607a7090931f54b4ee7c0546`.
This measurement used Gradle 9.7.1 bundlePlugin and appended the prebuilt
native library to the archive at native/linux-x86_64/liblucene_ffi.so.
Archive timestamps can change on rebuild. The OpenSearch descriptor still
pins 3.9.0. No version bypass is required.

## Compatibility checks

On two isolated Linux nodes the installed files were compared against every
file in the same ZIP, then each node was restarted. The class hierarchy after
requests contained SourceLease.Body on spike only. All three flags were false
on stock and true on spike. The smoke suite exercised generated and explicit
IDs, accelerated bulk counts, refresh and source retrieval, direct and regular
search, GET, multi-get, pretty output, includes, disabled source and response
filtering. It checked the full returned source and ID against the generated
document for 1 KiB and 64 KiB payloads. The full OpenSearch suite, multi-node
traffic, other OpenSearch versions and other native targets were not tested.

## Final paired HTTP measurements

The stock pair compares the main Lucene Rust build (stock) with the unified
ZIP (legacy) on unmodified OpenSearch 3.9.0. The main Java plugin at a7cba9b1
was reused because 8af8e878 changed only docs and an ML check. The spike pair
compares the previous hard-linked ingest plus Rust-owned fetch patches (hard)
with the unified ZIP (spike) on the modified server. Both spike builds used
the same Rust library. Each pair used the same core jars. Compare within a
pair because separate runs had different host and JVM conditions.

Each cell shows baseline and unified median rates followed by the median
paired change and a descriptive 95% bootstrap interval. Ratios of separate
medians will differ. The first three rows are documents/s and the last two
are requests/s. Negative repetitions in the raw files are warm-ups.

| Workload | [Stock pair](fetch/unified-stock.jsonl) | [Spike pair](fetch/unified-spike.jsonl) |
|---|---|---|
| 1 KiB bulk, generated IDs | 143369 → 140589, +0.4% [−9.0, +7.8] | 136568 → 142353, +2.6% [−4.9, +9.8] |
| 1 KiB bulk, explicit IDs | 147319 → 148759, −0.3% [−5.5, +7.7] | 161480 → 160619, −2.0% [−3.1, +1.2] |
| 64 KiB bulk, generated IDs | 6735 → 6843, −1.1% [−3.6, +2.7] | 7089 → 6984, −0.4% [−1.8, +1.7] |
| 1 KiB direct search | 6044 → 6002, −1.7% [−2.7, +2.1] | 6035 → 6069, −1.2% [−1.8, +0.5] |
| 64 KiB direct search | 1513 → 1638, +8.9% [+7.0, +12.4] | 1829 → 1805, −0.3% [−2.4, +1.4] |

No measured rate showed a statistically clear slowdown. This does not establish
a 1% non-regression bound. Explicit ID bulk p95 on spike increased from 15.71
to 16.60 ms. Large direct search p95 moved from 2.75 to 2.77 ms on spike and
from 3.29 to 2.98 ms on stock. The stock fallback retains heap slices and
does not use the native response class.

For each variant, the final timing covered 492,288 documents and 24,192
search requests after warm-up. All bulk documents used accelerated parsing.
The spike pair saw the same native wrap count and zero retained bytes after
completion. No native wraps occurred on stock. Separate 3,200-request JFR
profiles of 16-hit 64 KiB responses measured approximately 2,112 → 1,087 KiB
of JVM allocation per request on stock and 67.2 → 62.4 KiB on spike.

JFR ingest recordings covered 120,000 explicit-ID documents including index
creation, refresh, verification and deletion. The single final recordings
measured 6,502 → 4,594 bytes/document on stock and 6,198 → 6,295 on spike.
Those whole-JVM figures varied with background work. Two earlier reverse-order
profiles with identical ingest code were close to 6.3 KB/document on all four
nodes, so do not infer an ingest allocation improvement from one recording.

## Run the checks

Use dedicated fresh nodectl nodes named stock, legacy, hard and spike on
19301–19304 respectively, one pair at a time. Follow the [fetch setup](source-fetch.md)
for node flags, NODE_HOME and detailed.jfc. The hard build uses the earlier
lucene-rust.patch and native-source-fetch.patch together. The unified build
requires only unified-plugin.patch. Four keep-alive clients were pinned to
CPUs 10–17, the servers to 2–9 with 2 GiB heaps. Index refresh was disabled
during timing, request translog durability was enabled, and all bulk responses
were checked. Direct searches consumed full HTTP bodies with caching disabled.

Run from spike/fetch. Setup creates the source indices and checks responses.
Use check instead of setup if the test data is already present. Run release
and releaseprofile separately. Use the spike group for the hard/spike pair.

```sh
group=stock
python3 gates.py "$group" setup
taskset -c 10-17 python3 gates.py "$group" release > "$group.jsonl"
taskset -c 10-17 python3 gates.py "$group" releaseprofile > "$group-profile.jsonl"
python3 compare.py "$group.jsonl"
```
