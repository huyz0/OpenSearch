/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.documents;

import org.opensearch.core.rest.RestStatus;
import org.opensearch.serverless.nodelog.WalRecord;
import org.opensearch.test.OpenSearchTestCase;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** How a batch with updates is split into rounds, held back after back-pressure, and retried after a lost condition. */
public class BulkUpdatesTests extends OpenSearchTestCase {

    private static BulkItem item(String action, String id) {
        final BulkItem item = new BulkItem(
            action,
            "alpha",
            new WalRecord(id, "update".equals(action) ? "{\"doc\":{\"n\":1}}" : "{\"n\":1}")
        );
        item.writtenIndex = "alpha";
        item.shard = 0;
        return item;
    }

    private static BulkItem planned(String id, int retries) {
        final BulkItem item = item("update", id);
        item.update = item.operation;
        item.operation = new WalRecord(id, "{\"n\":2}");
        item.ifSeqNo = 4L;
        item.ifPrimaryTerm = 1L;
        item.planned = true;
        item.retryOnConflict = retries;
        return item;
    }

    public void testABatchWithNoUpdateFollowingItsDocumentIsOneRound() {
        final List<BulkItem> items = List.of(item("index", "a"), item("update", "b"), item("index", "a"), item("delete", "c"));
        final var rounds = BulkUpdates.rounds(items);
        assertEquals(1, rounds.size());
        assertEquals(items, rounds.get(0));
    }

    public void testAnUpdateFollowsTheEarlierItemsOfItsDocument() {
        final BulkItem a1 = item("index", "a");
        final BulkItem ua = item("update", "a");
        final BulkItem a3 = item("index", "a");
        final BulkItem ua2 = item("update", "a");
        final BulkItem b = item("index", "b");
        final var rounds = BulkUpdates.rounds(List.of(a1, ua, a3, ua2, b));
        assertEquals(List.of(List.of(a1, b), List.of(ua, a3), List.of(ua2)), rounds);
    }

    public void testUpdatesPastTheRoundLimitAreRefusedToBeSentAgain() {
        final List<BulkItem> items = new java.util.ArrayList<>(List.of(item("index", "hot")));
        for (int i = 0; i < BulkUpdates.MAX_ROUNDS; i++) {
            items.add(item("update", "hot"));
        }
        final var rounds = BulkUpdates.rounds(items);
        assertEquals(BulkUpdates.MAX_ROUNDS, rounds.size());
        final BulkItem last = items.get(items.size() - 1);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, last.status);
        assertEquals("too_many_updates_of_one_document", last.errorType);
    }

    public void testTheItemsAfterARefusedUpdateOfItsDocumentAreRefusedToo() {
        final List<BulkItem> items = new java.util.ArrayList<>(List.of(item("index", "hot")));
        for (int i = 0; i < BulkUpdates.MAX_ROUNDS; i++) {
            items.add(item("update", "hot"));
        }
        final BulkItem trailing = item("index", "hot");
        final BulkItem other = item("index", "cold");
        items.add(trailing);
        items.add(other);
        final var rounds = BulkUpdates.rounds(items);
        assertEquals(
            "sent again, it must not land before the update refused ahead of it",
            "too_many_updates_of_one_document",
            trailing.errorType
        );
        assertTrue(rounds.get(0).contains(other));
    }

    public void testADocumentRefusedForBackPressureIsHeldBackInLaterRoundsAndReadAgain() {
        final BulkItem a1 = item("index", "a");
        final BulkItem ua = planned("u", 0);
        a1.fail(RestStatus.TOO_MANY_REQUESTS, BulkDispatch.THROTTLED, "busy");
        ua.fail(RestStatus.TOO_MANY_REQUESTS, BulkDispatch.THROTTLED, "busy");
        final Set<String> deferred = new HashSet<>();
        BulkUpdates.throttled(List.of(a1, ua), deferred);
        assertFalse("a refused update reads its document again when sent again", ua.planned);
        assertEquals(ua.update, ua.operation);
        assertEquals(org.opensearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO, ua.ifSeqNo);

        final BulkItem a3 = item("index", "a");
        final BulkItem b = item("index", "b");
        assertEquals(List.of(b), BulkUpdates.deferring(List.of(a3, b), deferred));
        assertEquals(BulkDispatch.THROTTLED, a3.errorType);
        final List<BulkItem> open = List.of(item("index", "a"));
        assertSame("nothing deferred, nothing held", open, BulkUpdates.deferring(open, new HashSet<>()));
    }

    public void testALostConditionIsRetriedAsTheItemAsksAndNoMore() {
        final BulkItem once = planned("a", 1);
        once.fail(RestStatus.CONFLICT, "version_conflict_engine_exception", "lost");
        assertEquals(List.of(once), BulkUpdates.retries(List.of(once)));
        assertFalse(once.planned);
        assertNull(once.status);
        once.planned = true;
        once.fail(RestStatus.CONFLICT, "version_conflict_engine_exception", "lost");
        assertEquals("its one retry is spent", List.of(), BulkUpdates.retries(List.of(once)));

        final BulkItem greedy = planned("b", Integer.MAX_VALUE);
        for (int i = 0; i < BulkUpdates.MAX_RETRIES; i++) {
            greedy.planned = true;
            greedy.fail(RestStatus.CONFLICT, "version_conflict_engine_exception", "lost");
            assertEquals(1, BulkUpdates.retries(List.of(greedy)).size());
        }
        greedy.planned = true;
        greedy.fail(RestStatus.CONFLICT, "version_conflict_engine_exception", "lost");
        assertEquals("retries are bounded whatever the item asks", 0, BulkUpdates.retries(List.of(greedy)).size());
    }

    public void testAnUpdateALaterItemOfItsDocumentFollowedInTheRoundIsNotRetried() {
        final BulkItem update = planned("a", 3);
        update.fail(RestStatus.CONFLICT, "version_conflict_engine_exception", "lost");
        final BulkItem after = item("index", "a");
        assertEquals(List.of(), BulkUpdates.retries(List.of(update, after)));
        assertEquals(RestStatus.CONFLICT, update.status);
    }

    public void testAnOrdinaryConflictIsNotRetried() {
        final BulkItem index = item("index", "a");
        index.fail(RestStatus.CONFLICT, "version_conflict_engine_exception", "lost");
        assertEquals(List.of(), BulkUpdates.retries(List.of(index)));
    }
}
