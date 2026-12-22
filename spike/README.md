# Lucene Rust ingest copy spike

Base OpenSearch 3.9.0 at 4ee42a94e87f66fbf1e62a9871b1b87f91e02472. The companion patch targets
[huyz0/lucene-rust at 1e6c9a79e](https://github.com/huyz0/lucene-rust/tree/1e6c9a79e6afee696fcbe01c1e4f87198262f6ea).
Apply it in that checkout with `git apply /path/to/OpenSearch/spike/lucene-rust.patch`
and build the plugin against the modified server. The patched plugin requires the
new server API. The composite optimization works independently on the server.

## Copy budget

| Input to SourceToParse | Stock | Spike |
| --- | --- | --- |
| Array-backed source with offset | Borrow slice | Borrow slice |
| Composite source of N bytes | Gather N, copy N out of builder | Gather N once |
| Encoded ID for accelerated ingest | Encode and copy in plugin, encode again and copy into engine Term | Encode once and borrow the Term's compact array |

NativeWriter.ingestPrepare already passes heap segments to a critical FFM
downcall. The source offset and length are preserved. No Rust ABI changes are
needed. Lucene still copies the ID when constructing a Term. The plugin keeps
a defensive fallback for a noncompact Term. Java holds the arrays for retries.
The native code may only borrow their addresses during the call. Readers must
never mutate the shared term. A different parsed ID gets its own engine term.

These counts cover Java staging for native ingest. They exclude network
buffers, parsing, Rust-owned state, translog, fetch and responses. A truly
fragmented source needs contiguous storage for the current ABI and stored
field. Avoiding that gather would require changes to both consumers.

The companion Rust change skips cloning prepared.id() on plain adds.
Soft updates still need an owned term after prepared.finish consumes the document.

## Upcall boundary

The parser pushes the source, encoded ID and output slots into
`ffi_jvm_ingest_prepare`. NativeWriter binds it with `critical(true)`.
The Rust function takes no callback pointer. It returns status, a token,
document count, weight and object ordinals via the return value and slots.
A refusal returns to Java before fallback. A stale token leads to another
Java-initiated prepare. Lazy fragment reads use the existing critical
`ffi_jvm_ingest_parse` call. Never invoke Java or block for Java work in
either critical section. Keep the writer apply call noncritical.

The zero-upcall scope is document preparation. Commit data, merge events,
warming and search memory grants still have their own callbacks. Disabling
those globally would change correctness or resource accounting.

## Verification

Run `./gradlew :server:test --tests '*SourceToParseCopyTests'`.
Before adopting, compare bulk indexing with the same document sizes, ID mix,
fragmentation and native acceptance rate. Check retry and fallback behavior,
allocation per document, GC pauses and p99 latency.

## Allocation check

On the bundled OpenSearch 3.9.0 JDK, a 64 KiB nested composite measured
139,565 bytes/op stock and 65,792 bytes/op patched (about 53% lower).
The check used ThreadMXBean with a volatile sink, 2,000 warmups and 4,000
measured calls in separate JVMs. It measures Java allocation for toBytesRef,
not native allocations or end-to-end indexing speed. To repeat the loop
with the distribution's JDK and OS_HOME set to its root, run from this checkout

```sh
mkdir -p build/spike
javac -proc:none -cp "$OS_HOME/lib/*" -d build/spike \
  libs/core/src/main/java/org/opensearch/core/common/bytes/CompositeBytesReference.java \
  spike/CompositeAllocation.java
java -ea -cp "$OS_HOME/lib/*:build/spike" CompositeAllocation
java -ea -cp "build/spike:$OS_HOME/lib/*" CompositeAllocation
```

## Original staging model with volatile UID

This initial model assumed term reuse on success. The original patch missed
that reuse in SourceParsing.prepare. The follow-up below corrects it and
measures the prior behavior separately.

Three fresh JVMs per variant ran in stock, spike, spike, stock, stock, spike
order. Each case has four warmup rounds followed by seven measured rounds
per JVM. Medians across 21 observations on WSL with the bundled JDK follow.
Inputs alternate numeric, base64 and UTF-8 IDs. A split input has two equal
parts and the contiguous case uses an offset into a single array.

| Source | Stock CPU ns/op | Spike CPU ns/op | Stock bytes/op | Spike bytes/op |
| --- | ---: | ---: | ---: | ---: |
| 1 KiB contiguous | 44 | 33 | 255 | 175 |
| 1 KiB split | 186 | 112 | 2,584 | 1,408 |
| 64 KiB contiguous | 50 | 38 | 279 | 247 |
| 64 KiB split | 10,023 | 4,944 | 139,671 | 65,919 |

IngestProfile exercises construction of SourceToParse, source and ID staging
and creation or reuse of the engine term. Volatile sinks keep the results
observable. The two contiguous cases do the same amount of work and the
small variations reflect JVM optimization and measurement noise. Thread CPU
excludes GC worker time. This loop does not enter Rust or measure throughput,
tail latency, upcall frequency or the cost of native parsing.

```sh
javac -proc:none -cp "build/spike:$OS_HOME/lib/*" -d build/spike \
  server/src/main/java/org/opensearch/index/mapper/SourceToParse.java spike/IngestProfile.java
for mode in stock spike spike stock stock spike; do
  cp="$OS_HOME/lib/*:build/spike"
  if [ "$mode" = spike ]; then cp="build/spike:$OS_HOME/lib/*"; fi
  java -Xms512m -Xmx512m -XX:ActiveProcessorCount=4 -cp "$cp" IngestProfile "$mode"
done
```

## UID ownership audit

Bulk primary and replica operations construct separate SourceToParse instances.
Mapping retries re-enter the item preparation path. IndexShard also creates a
fresh instance for translog replay. EngineBackedIndexer forwards the source
synchronously. Engine.prepareIndex and the deprecated IndexShard.prepareIndex
consume the UID after parsing. Data-format-aware overrides either create their
own terms or reject indexing. Get, term vectors, percolation, Painless,
field inference, tombstones and streaming ingestion use parse-local sources.
ParseContext retains the object while parsing. No audited production caller
requires simultaneous UID initialization.

AcceleratedEngine.prepareIndex calls SourceParsing.prepare. NativeIngest
borrows the term during the synchronous downcall. On success SourceParsing
now uses that same term for Engine.Index when IDs match. The previous patch
only covered the superclass fallback. A changed ID still gets a new term.

SourceToParse is public and accessible to plugins. Lucene 10.6.1 Term has
non-final field and bytes references, so a plain racy lazy cache would not
guarantee safe publication. The field now uses VarHandle release stores and
acquire loads. Racing readers can still build equivalent terms as before.
The cached term and backing bytes must remain read-only. This change does
not make the rest of the parser thread-safe.

## UID reprofile

Run `OS_HOME=/path/to/opensearch-3.9.0 bash spike/profile-uid.sh` with
commit 15b5bd85 available locally. The script runs all six orderings of
three variants in separate JVMs. Values are medians of 42 observations per
case. Prior models the former duplicate ID encoding. Volatile fixes reuse
but keeps the old field. Release fixes reuse and uses acquire/release.
All variants include the spike's composite gather. These are Java staging
costs and exclude the native call.

| Source | Prior ns/op | Volatile ns/op | Release ns/op | Prior B/op | Volatile and release B/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 KiB contiguous | 51 | 33 | 35 | 279 | 175 |
| 1 KiB split | 126.5 | 118 | 124 | 1,440 | 1,408 |
| 64 KiB contiguous | 47 | 40 | 36 | 279 | 247 |
| 64 KiB split | 5,278.5 | 5,123 | 5,237.5 | 65,951 | 65,919 |

Reusing the term reduced allocations. Changing the memory ordering alone
showed mixed CPU results and identical allocations. The contiguous cases
exercise the same code regardless of size, so small timing differences
should be treated cautiously. No indexing throughput gain is established.
