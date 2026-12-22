# Lucene Rust ingest copy spike

Base OpenSearch 3.9.0 at 4ee42a94e87f66fbf1e62a9871b1b87f91e02472. The companion patch targets
[huyz0/lucene-rust at 92242ec6c](https://github.com/huyz0/lucene-rust/tree/92242ec6cf53c4509873f6dba389fa5b9530c33c).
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
