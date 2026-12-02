/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.documents;

import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.node.NodeContext;
import org.opensearch.serverless.nodelog.WalRecord;
import org.opensearch.serverless.ops.Fanout;
import org.opensearch.serverless.ops.ShardOperations;
import org.opensearch.serverless.ops.UpdateDecision;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;

/**
 * Serves the {@code update} items of a batch with the batch: each item's document is read and the update API's own
 * decision made on it (the {@code doc} merged or the script run), and the item becomes the index, create or delete that
 * decision writes, conditional on the sequence number read. It is then written with the batch's other items, in the
 * same shard groups and the same log append, so a batch of updates costs what a batch of index items costs plus one
 * realtime get an item. Filters see the batch once, under the bulk action, as core's bulk shows its items.
 *
 * <p>An update reads before its round writes, so an update of a document an earlier item of the batch also addresses
 * waits for that item: the batch is written in rounds, and such an update starts the next round of its document. A
 * batch with no such update is one round. A lost condition between the read and the write is read and written again,
 * as many times as the item's {@code retry_on_conflict} says, at most {@link #MAX_RETRIES}, unless a later item of the same
 * document was written in the same round: retrying then would land the update after it, so the item keeps its 409.
 *
 * <p>An update runs no ingest pipeline, its upsert document included; core runs the index's pipelines over an upsert.
 */
final class BulkUpdates {

    /** The most rounds one batch is written in; an update past it is refused, to send again in a later request. */
    static final int MAX_ROUNDS = 8;
    /** The most times one item is read and written again after a lost condition, whatever its retry_on_conflict asks. */
    static final int MAX_RETRIES = 16;

    private BulkUpdates() {}

    /** Whether an item is an update not yet turned into the write it decides. */
    static boolean unplanned(BulkItem item) {
        return item.isUpdate() && item.planned == false;
    }

    /**
     * Splits the batch's open items into the rounds they are written in, keeping batch order inside each. An unplanned
     * update follows every earlier item of its document; any other item goes in its document's current round.
     *
     * @param items the batch, or the slice of it being written
     * @return the rounds; one when no update follows another item of its document
     */
    static List<List<BulkItem>> rounds(List<BulkItem> items) {
        final List<BulkItem> open = new ArrayList<>(items.size());
        boolean updates = false;
        for (BulkItem item : items) {
            if (item.failed() == false && item.status == null) {
                open.add(item);
                updates |= unplanned(item);
            }
        }
        if (updates == false) {
            return open.isEmpty() ? List.of() : List.of(open);
        }
        final Map<String, Integer> round = new HashMap<>();
        final Set<String> refused = new HashSet<>();
        final List<List<BulkItem>> rounds = new ArrayList<>();
        for (BulkItem item : open) {
            final String key = key(item);
            final Integer current = round.get(key);
            final int at = current == null ? 0 : (unplanned(item) ? current + 1 : current);
            if (at >= MAX_ROUNDS || refused.contains(key)) {
                // Every later item of the document too, so one sent again cannot land before one already written.
                refused.add(key);
                item.fail(
                    RestStatus.TOO_MANY_REQUESTS,
                    "too_many_updates_of_one_document",
                    "["
                        + item.operation.id()
                        + "]: more than "
                        + (MAX_ROUNDS - 1)
                        + " updates of this document follow other writes of it in this request; send this and the "
                        + "document's later items in a later request"
                );
                continue;
            }
            round.put(key, at);
            while (rounds.size() <= at) {
                rounds.add(new ArrayList<>());
            }
            rounds.get(at).add(item);
        }
        return rounds;
    }

    private static String key(BulkItem item) {
        return item.writtenIndex + "[" + item.shard + "]/" + item.operation.id();
    }

    /**
     * Reads the document of every unplanned update in {@code round} and turns the item into the write its update
     * decides, or answers it: a noop, or its failure. Reads run side by side, a few at a time.
     *
     * @param serving the node
     * @param metadata the metadata plane
     * @param round the items of one round
     * @throws IOException if interrupted
     */
    static void plan(NodeContext serving, MetadataPlane metadata, List<BulkItem> round) throws IOException {
        final List<BulkItem> open = new ArrayList<>();
        for (BulkItem item : round) {
            if (unplanned(item) && item.failed() == false && item.status == null) {
                open.add(item);
            }
        }
        if (open.isEmpty()) {
            return;
        }
        final ShardOperations operations = new ShardOperations(serving, metadata, true);
        final String localNode = serving.localNode().getId();
        final List<Callable<Void>> tasks = new ArrayList<>(open.size());
        for (BulkItem item : open) {
            tasks.add(() -> {
                plan(operations, item, localNode);
                return null;
            });
        }
        try {
            Fanout.run(serving.threadPool().executor(org.opensearch.serverless.node.WritePools.POOL), Fanout.DEFAULT_CONCURRENCY, tasks);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while reading the documents a batch updates", e);
        }
    }

    /** Decides one update item and records on it the write it makes, or its answer. Never throws: a failure is the item's. */
    static void plan(ShardOperations operations, BulkItem item, String localNode) {
        if (item.update == null) {
            item.update = item.operation;
            item.updateIfSeqNo = item.ifSeqNo;
            item.updateIfPrimaryTerm = item.ifPrimaryTerm;
        }
        try {
            final UpdateDecision decided = operations.decideInBatch(request(item, false));
            final var read = decided.read();
            if (decided.writes() == false) {
                item.nodeId = read.servedBy() == null ? localNode : read.servedBy();
                item.seqNo = read.document().seqNo();
                item.primaryTerm = read.document().primaryTerm();
                item.version = read.document().version();
                item.result = "noop";
                item.status = RestStatus.OK;
                return;
            }
            final WalRecord write = decided.deletion()
                ? WalRecord.deletion(item.update.id())
                : new WalRecord(item.update.id(), decided.source());
            item.operation = write.withRouting(item.update.routing());
            item.ifSeqNo = decided.ifSeqNo();
            item.ifPrimaryTerm = decided.ifPrimaryTerm();
            item.requireAbsent = decided.requireAbsent();
            item.planned = true;
        } catch (Exception e) {
            fail(item, e, localNode);
        }
    }

    /**
     * Refuses for back-pressure, as the earlier one was, each item of a round whose document had an item refused so in
     * an earlier round, so a caller sending the refused items again sends them in batch order.
     *
     * @param round the items of one round
     * @param deferred the documents with an item refused for back-pressure
     * @return the items of the round still to write
     */
    static List<BulkItem> deferring(List<BulkItem> round, Set<String> deferred) {
        if (deferred.isEmpty()) {
            return round;
        }
        final List<BulkItem> open = new ArrayList<>(round.size());
        for (BulkItem item : round) {
            if (deferred.contains(key(item))) {
                item.fail(
                    RestStatus.TOO_MANY_REQUESTS,
                    BulkDispatch.THROTTLED,
                    "an earlier write of this document was refused for back-pressure"
                );
            } else {
                open.add(item);
            }
        }
        return open;
    }

    /**
     * Notes the documents of the items a pass had refused for back-pressure, and makes each such update unplanned
     * again: when it is sent again it reads its document again, rather than writing what an older read decided.
     *
     * @param pass the items of one pass, written
     * @param deferred the documents with an item refused for back-pressure, added to
     */
    static void throttled(List<BulkItem> pass, Set<String> deferred) {
        for (BulkItem item : pass) {
            if (BulkDispatch.THROTTLED.equals(item.errorType)) {
                deferred.add(key(item));
                if (item.planned) {
                    unplan(item);
                }
            }
        }
    }

    private static void unplan(BulkItem item) {
        item.planned = false;
        item.operation = item.update;
        item.ifSeqNo = item.updateIfSeqNo;
        item.ifPrimaryTerm = item.updateIfPrimaryTerm;
        item.requireAbsent = false;
    }

    /**
     * Makes each planned update whose write lost its condition, and that has retries left, an unplanned one again, so
     * it is read and written once more.
     *
     * @param round the items of one round, written
     * @return the items to read and write again; empty when none
     */
    static List<BulkItem> retries(List<BulkItem> round) {
        final List<BulkItem> again = new ArrayList<>();
        // Walked from the end: an update a later item of its document followed in the round is not retried, since that
        // item is written already and the update would land after it.
        final Set<String> followed = new HashSet<>();
        for (int i = round.size() - 1; i >= 0; i--) {
            final BulkItem item = round.get(i);
            if (followed.add(key(item)) == false) {
                continue;
            }
            if (item.planned
                && item.status == RestStatus.CONFLICT
                && "version_conflict_engine_exception".equals(item.errorType)
                && item.retryOnConflict > 0
                && item.retriesSpent < MAX_RETRIES) {
                item.retryOnConflict--;
                item.retriesSpent++;
                item.clearRefusal();
                unplan(item);
                again.add(item);
            }
        }
        java.util.Collections.reverse(again);
        return again;
    }

    /**
     * Records an update item's failure as the update API reports it.
     *
     * @param item the item
     * @param e what failed
     * @param localNode this node, named by a refusal that says where the shard is
     */
    static void fail(BulkItem item, Exception e, String localNode) {
        if (e instanceof org.opensearch.serverless.shard.DocumentMissingException) {
            item.fail(RestStatus.NOT_FOUND, "document_missing_exception", e.getMessage());
        } else if (e instanceof org.opensearch.serverless.shard.SystemIndexException) {
            item.fail(RestStatus.FORBIDDEN, "system_index", e.getMessage());
        } else if (e instanceof org.opensearch.serverless.shard.NotHereException notHere) {
            item.fail(notHere.restStatus(), notHere.restType(localNode), e.getMessage());
        } else if (e instanceof org.opensearch.index.engine.VersionConflictEngineException) {
            item.fail(RestStatus.CONFLICT, "version_conflict_engine_exception", e.getMessage());
        } else if (e instanceof org.opensearch.serverless.shard.NoSuchIndexException missing) {
            item.fail(RestStatus.NOT_FOUND, "index_not_found", "no such index: " + missing.index());
        } else if (e instanceof org.opensearch.OpenSearchException status) {
            item.fail(status.status(), org.opensearch.OpenSearchException.getExceptionName(status), e.getMessage());
        } else if (e instanceof IllegalArgumentException) {
            item.fail(RestStatus.BAD_REQUEST, "illegal_argument_exception", e.getMessage());
        } else {
            item.fail(RestStatus.INTERNAL_SERVER_ERROR, "update_failed", e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    /** The update API's request for an item: its body as the update API reads it, and the action line's options. */
    static org.opensearch.action.update.UpdateRequest request(BulkItem item, boolean refresh) throws IOException {
        final WalRecord body = item.update != null ? item.update : item.operation;
        final String index = item.writtenIndex != null ? item.writtenIndex : item.index;
        final var request = new org.opensearch.action.update.UpdateRequest(index, body.id()).routing(body.routing())
            .retryOnConflict(item.retryOnConflict)
            .setRefreshPolicy(
                refresh
                    ? org.opensearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE
                    : org.opensearch.action.support.WriteRequest.RefreshPolicy.NONE
            );
        final long ifSeqNo = item.update != null ? item.updateIfSeqNo : item.ifSeqNo;
        final long ifPrimaryTerm = item.update != null ? item.updateIfPrimaryTerm : item.ifPrimaryTerm;
        if (ifSeqNo >= 0L && ifPrimaryTerm > 0L) {
            request.setIfSeqNo(ifSeqNo).setIfPrimaryTerm(ifPrimaryTerm);
        }
        try (
            XContentParser parser = org.opensearch.common.xcontent.json.JsonXContent.jsonXContent.createParser(
                org.opensearch.core.xcontent.NamedXContentRegistry.EMPTY,
                org.opensearch.core.xcontent.DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                body.source()
            )
        ) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new IllegalArgumentException("an update body must be an object");
            }
            request.fromXContent(parser);
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("unexpected content after the update body");
            }
        }
        if (request.fetchSource() != null && request.fetchSource().fetchSource()) {
            throw new org.opensearch.OpenSearchStatusException("_source on an update is not supported", RestStatus.NOT_IMPLEMENTED);
        }
        return request;
    }
}
