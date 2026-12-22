# Sending stored source directly from Rust

This follow-up to [the one-copy experiment](source-fetch.md) covers unfiltered
direct search. It targets owned document results of at least 8 KiB. The earlier
one-copy work still handles regular search, GET and multi-get. General search
hits may outlive the HTTP response and do not give the plugin exclusive ownership.

## Data path

1. Rust returns owned document allocations from the existing FFI downcall.
   The plugin registers each exact pointer and length with a shared arena.
   The direct hit visitor retains a slice of that allocation instead of copying
   the JSON into a Java array. Borrowed scratch and batch views cannot be adopted.
2. The plugin assembles small JSON framing separately in a direct buffer.
   DirectResponseBytes presents read-only components. Standard non-NIO consumers
   can still materialize bytes when required.
3. Netty wraps the direct slices in a composite with its own lifetime reference.
   The REST completion and last Netty release both have to finish before the
   arena closes. Cleanup calls the existing Rust free downcall. Source delivery
   requires no Rust-to-Java callbacks. Existing breaker and lifecycle upcalls
   are outside this change.
4. Profiling the first version showed that CopyBytesSocketChannel staged direct
   data again. The socket change uses gathering writes for a buffer list with
   a direct region of at least 8 KiB and at most 4 KiB of heap data. It relies
   on the socket to advance positions once. This also affects other eligible
   writes on that channel. Small tails and larger heap mixes can still be staged.

The cap is 128 MiB of retained document and direct framing bytes per plugin JVM.
It is separate from the request breaker. Heap fallback, decoder storage, Rust
output construction, Netty metadata, HTTP headers and OS buffers are outside
this count. TLS, compression, multi-node traffic and kernel zero-copy were not tested.

## Results

Four keep-alive HTTP clients read 16 hits per request. The large workload carried
64 KiB per payload field, about 1 MiB of source per response. Three warm-up rounds
preceded eight measured rounds of 1,280 requests per variant in rotating order.
The [raw trials](fetch/native-results.jsonl) include warm-ups with negative rep.
Medians below summarize individual variants. Rate changes use within-round ratios.

| Direct search | Requests/s | p95 ms | Server CPU µs/request | JVM allocation KiB/request |
|---|---:|---:|---:|---:|
| Stock + main | 1,016 | 5.241 | 1,762 | 2,110.7 |
| One-copy | 1,047 | 4.995 | 1,590 | 1,087.7 |
| Native send | 1,060 | 5.073 | 1,641 | 66.0 |

The paired throughput change was +5.5% versus stock (95% bootstrap interval
−2.3% to +8.9%) and +5.6% versus one-copy (−2.2% to +8.7%). Neither comparison
establishes a repeatable throughput gain. At 1 KiB with 2,400 requests per round,
native send stayed inactive and the change versus stock was −0.3% (−4.2% to +1.6%).
Compare within this run because host load varied across experiments.

JFR measured 5,187,168,288, 2,673,094,920 and 162,126,968 bytes respectively
from JVM thread allocation counter deltas over separate 2,400-request recordings.
That is 96.9% less heap allocation than stock and 93.9% less than one-copy.
The counters include background work and exclude native allocations. A first
longer profiling run tripped the stock parent breaker. The figures here use
fresh recordings with an explicit GC before recording on every node. No JFR
or manual GC ran inside timed trials. CopyBytesSocketChannel.copyBytes appeared
in 93 stock and 50 one-copy samples, with zero observed on native send.
SocketDispatcher.writev appeared in the native recording. Samples are statistical.

Across warm-up and timing the native wrap count increased by 14,080, exactly
the number of large spike requests. The counter recorded 14,769,338,831 source
bytes handed to Netty. Live retention returned to zero with no additional cap
fallbacks. A separate 26-client stall and disconnect test reached 134,214,218
bytes of the 134,217,728-byte cap, logged 369 refused reservations, then drained
to zero. The cap includes direct framing after an early stress run exposed that
mixed heap fallbacks could otherwise bypass it. No claim is made about total RSS.

Focused tests passed for backing memory identity and release, gather selection
and socket send/receive. HTTP checks covered IDs, source content, filtered and
pretty responses, concurrent fetch, multi-get and recovery after disconnect.
The full OpenSearch suite was not run.

## Reproduce

Use [Lucene Rust 8af8e878](https://github.com/huyz0/lucene-rust/tree/8af8e878adc13f9493e17e141fd81676325a5a1e).
The two changes since the previous baseline touched documentation and an ML
check script only. The stock Java plugin build was reused from a7cba9b1.
All three installed native libraries matched SHA-256
`db4ef955bb034140ba18e0e7ebc7c623a0813159c25cd35e775a9bd687532872`.

Use the [previous setup](source-fetch.md) and three dedicated nodes with the
same 2 GiB heap and CPU affinity. Use the unmodified plugin on stock 3.9.0
(main 19271), the previous source-fetch.patch with core 039d0351 (heap 19273)
and [native-source-fetch.patch](native-source-fetch.patch) with this branch
(spike 19272). The native patch includes the one-copy changes. Apply it alone
with git apply in the pinned plugin checkout. The experiment compiled modified
classes into private copies of stock jars, including the netty4 library and
transport client jar. The ingest plugin patch is excluded.

From spike/fetch, run run.py setup for main and spike. Use the same setup
function for heap with only the 65536 index. Ensure NODE_HOME/nodes has PID
files for all three. Run verify.py and slow.py outside timing. The latter
deliberately stalls 26 local clients and resets their sockets. Run finalab.py
with CPUs 10–17 and capture stdout. Pass that JSONL file to stats.py for the
stock comparison. For the one-copy comparison select heap and spike at size
65536 and relabel heap as main. Run flight.py separately with detailed.jfc
as described in the earlier report. JFR requires the jcmd tool and the
target JVM's attach permissions.

The zero-copy claim applies to the source payload from the owned Rust result
through the eligible socket write. It does not cover the storage decoder or
eliminate the operating system’s transfer into kernel buffers.
