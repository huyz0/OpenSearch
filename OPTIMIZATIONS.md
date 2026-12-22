# Local search on OpenSearch 3.9.0

This is a development branch based on 4ee42a94. It preserves the benchmarked implementation so contributors can split the work for upstream review. No upstream PR has been opened. Both local fetch settings default to zero. Leave them disabled on production nodes pending broader validation.

## Proposed upstream work

1. Start with exact fetch for simple first pages on local shards. Rank globally before loading stored fields. Release readers of losing shards and send the normal authorized fetch action to each winning shard. The direct repeat against accelerated conventional fetch reduced median round p95 by 3.72% at ten hits and 1.96% at fifty.
2. Review inline reduction and same-worker dispatch separately. They remove a pool submission in eligible requests. Preserve rejection behavior, cancellation, task accounting, thread context restoration and listener ordering. The p95 benefit varied across runs.
3. Evaluate reuse of reader-independent prepared queries behind the same limit. Verify reader ID, parent task, mapping version and request key. Fetch must acquire a freshly secured reader. The 20-round comparison improved p95 by 2.99% and 5.27%. In 48 short rounds both improvements were under 1% and inconclusive.
4. Isolate ThreadContext snapshots and general dispatch changes before proposing them. The eight-entry snapshot allocated 63% less. Neither change established a repeatable client p95 win. Review their effects outside search because these changes are not all gated by the fetch settings.

## Experiments to keep separate

- Speculative local query and fetch uses `search.local_query_fetch.max_docs`. With a limit of 150 it fetched 30 documents for ten hits and about 101–104 for fifty. It can overlap work but spends extra CPU on discarded hits. Exclude it from the proposed exact-fetch PR.
- Retaining the complete context through reduction is isolated on [the resume branch](https://github.com/huyz0/OpenSearch/tree/experiment/resume-exact-3.9). The authorization-preserving version produced no reliable latency improvement and holds more state.

## Reproduction and acceptance

For the exact build set `search.local_exact_fetch.max_docs` to 50 and keep `search.local_query_fetch.max_docs` at 0. For the control set both to 0. Use a stock-written snapshot with 100,000 documents, three primary shards, no replicas and one segment per shard. About 2% of documents contain 512 extra numeric fields. Use four persistent HTTPS clients, exact totals and no request cache. Rotate the build order and measure through response body read. Search a title term with a team filter. Omit source for ten hits and request it for fifty.

On a single WSL host with [the Security changes](https://github.com/huyz0/security/blob/perf/reader-privileges-3.9/OPTIMIZATIONS.md) and [lucene-rust](https://github.com/huyz0/lucene-rust), the 18-round repeat measured admin p95 of 1.352 and 1.473 ms against stock 1.531 and 2.099 ms. Restricted p95 was 1.344 and 1.536 ms against stock 1.459 and 2.182 ms. Those are combined results. They cannot be attributed to core alone.

Before upstreaming, rebase individual changes on current upstream, run the full core and Security suites, and compare stock and accelerated engines on mixed local and remote shards. Exercise reader expiry, disconnects, retries, role changes, document and field filtering, masking, circuit breakers and queue saturation. Check hit order, scores, source visibility, response headers, rejection counts and open contexts. Require document fetch counts to match the globally selected hits on the eligible path. Repeat with real query mixes, heap pressure and concurrent indexing before proposing any default change.

## Context retention experiment

This branch adds `search.local_exact_fetch.resume`, disabled by default. With exact fetch capped at 50, winning shards reclaim their own context after validation and rebind the fetch task, secured searcher and field lookup. Reader cleanup closes unclaimed contexts. Authorization decisions remain request-specific.

Over 211,200 measured requests the two builds fetched exactly the selected document counts. Admin client p95 changed by −0.21% and −2.02% for 10 and 50 hits. Restricted p95 changed by +1.44% and −0.36%. All four confidence intervals crossed zero. A shorter repeat was also inconclusive. JFR confirmed that 50-hit context construction fell from about five to three per request, while secured acquisitions remained at five. The six focused suites passed 134 tests. Keep this out of the upstream proposal unless a new experiment measures retained heap, cancellation under load and a reproducible latency gain.
