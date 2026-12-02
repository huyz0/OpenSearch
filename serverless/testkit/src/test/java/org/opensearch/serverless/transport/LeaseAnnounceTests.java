/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.transport;

import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.common.settings.Settings;
import org.opensearch.serverless.membership.BlobLeaseMembership;
import org.opensearch.serverless.membership.NodeLease;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.shell.ServerlessNode;
import org.opensearch.serverless.testkit.CountingBlobStore;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/** A joiner tells its peers, and a peer that does not hold it reads its lease once, at most a round of reads a gap. */
public class LeaseAnnounceTests extends OpenSearchTestCase {

    private static final long TTL = 60_000L;

    private Settings nodeSettings(String name) {
        return Settings.builder()
            .put("node.name", name)
            .put("cluster.name", "serverless-lease-announce")
            .put("path.home", createTempDir())
            .put("network.host", "127.0.0.1")
            .put("http.port", "0")
            .put("transport.port", "0")
            .put("serverless.roles", "ingest")
            .build();
    }

    private static boolean holds(MetadataPlane plane, String nodeId) {
        return plane.membership().current().stream().anyMatch(l -> l.nodeId().equals(nodeId));
    }

    public void testAPeerReadsAJoinerItHasNotSeenAndNothingForOneItHolds() throws Exception {
        final FsBlobStore shared = new FsBlobStore(8192, createTempDir(), false);
        final CountingBlobStore storeA = new CountingBlobStore(shared);
        final MetadataPlane planeA = new MetadataPlane(storeA, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        final MetadataPlane planeB = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        try (
            ServerlessNode a = new ServerlessNode(nodeSettings("announce-a"));
            ServerlessNode b = new ServerlessNode(nodeSettings("announce-b"))
        ) {
            a.startup().start();
            a.setMetadataPlane(planeA);
            planeA.membership().refresh();
            b.startup().start();
            b.setMetadataPlane(planeB);
            final String joiner = b.localNode().getId();
            assertFalse("A has not refreshed since B joined", holds(planeA, joiner));

            storeA.reset();
            assertEquals("A read B's lease because of the announce", 1, LeaseAnnounce.of(b).announce());
            assertTrue(holds(planeA, joiner));
            // B's lease, and the transport secret A reads on the first signed call it gets, once a node.
            assertEquals(storeA.breakdown(), 2L, storeA.registerReads());
            assertEquals(storeA.breakdown(), 2L, storeA.total());

            storeA.reset();
            assertEquals("A holds this incarnation already", 0, LeaseAnnounce.of(b).announce());
            assertEquals(storeA.breakdown(), 0L, storeA.total());

            // And A's next refresh does not read B again: the announce moved that read earlier, it did not add one.
            storeA.reset();
            assertTrue(planeA.membership().refresh().stream().anyMatch(l -> l.nodeId().equals(joiner)));
            assertEquals("the members index alone: " + storeA.breakdown(), 1L, storeA.total());
        }
    }

    public void testAnnouncesInsideAGapAreReadTogetherWhenItEnds() throws Exception {
        final FsBlobStore shared = new FsBlobStore(8192, createTempDir(), false);
        final CountingBlobStore storeA = new CountingBlobStore(shared);
        final MetadataPlane planeA = new MetadataPlane(storeA, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        // Leases of nodes that are not running: only their registers matter here.
        final BlobLeaseMembership others = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL).membership();
        others.renew(new NodeLease("c", "c-eph", "127.0.0.1:1", Set.of(), 0L));
        try (ServerlessNode a = new ServerlessNode(nodeSettings("announce-gap"))) {
            a.startup().start();
            a.setMetadataPlane(planeA);
            planeA.membership().refresh();
            final java.util.concurrent.atomic.AtomicLong nanos = new java.util.concurrent.atomic.AtomicLong(1_000_000_000L);
            final LeaseAnnounce handler = new LeaseAnnounce(ShardRouter.of(a), nanos::get);
            assertTrue(holds(planeA, "c"));
            storeA.reset();
            assertFalse("held: nothing read", handler.onAnnounce("c", "c-eph"));
            assertEquals(0L, storeA.total());

            others.renew(new NodeLease("f", "f-eph", "127.0.0.1:1", Set.of(), 0L));
            assertTrue("the first unknown announce is read at once", handler.onAnnounce("f", "f-eph"));
            assertEquals(1L, storeA.registerReads());
            others.renew(new NodeLease("g", "g-eph", "127.0.0.1:1", Set.of(), 0L));
            others.renew(new NodeLease("h", "h-eph", "127.0.0.1:1", Set.of(), 0L));
            storeA.reset();
            assertFalse("inside the gap: queued", handler.onAnnounce("g", "g-eph"));
            assertFalse("queued with it", handler.onAnnounce("h", "h-eph"));
            assertEquals("nothing read inside the gap", 0L, storeA.total());
            assertBusy(() -> assertTrue(holds(planeA, "g") && holds(planeA, "h")));
            assertEquals("one read each, when the gap ended", 2L, storeA.registerReads());
        }
    }

    public void testAPeerThatDidNotAnswerIsToldAgainAndOneThatAnsweredIsNot() throws Exception {
        final FsBlobStore shared = new FsBlobStore(8192, createTempDir(), false);
        final MetadataPlane planeA = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        final MetadataPlane planeB = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        try (
            ServerlessNode a = new ServerlessNode(nodeSettings("announce-retry-a"));
            ServerlessNode b = new ServerlessNode(nodeSettings("announce-retry-b"))
        ) {
            a.startup().start();
            a.setMetadataPlane(planeA);
            planeA.membership().refresh();
            b.startup().start();
            b.setMetadataPlane(planeB);
            final AtomicInteger sent = new AtomicInteger();
            // The first message is lost; the retry a second later lands.
            ShardRouter.of(b).injectSendFault((action, target) -> {
                if (action.equals(LeaseAnnounceRequest.ACTION) == false) {
                    return 0L;
                }
                return sent.incrementAndGet() == 1 ? -1L : 0L;
            });
            assertEquals(1, LeaseAnnounce.of(b).announce());
            assertEquals("told twice: lost, then answered", 2, sent.get());
            assertTrue(holds(planeA, b.localNode().getId()));

            // Never answered: told once and after each wait, then left to the next refresh.
            sent.set(0);
            ShardRouter.of(b).injectSendFault((action, target) -> {
                if (action.equals(LeaseAnnounceRequest.ACTION)) {
                    sent.incrementAndGet();
                    return -1L;
                }
                return 0L;
            });
            assertEquals(0, LeaseAnnounce.of(b).announce());
            assertEquals(1 + LeaseAnnounce.RETRY_WAITS_MILLIS.length, sent.get());
        }
    }

    public void testAPeerThatAnsweredWithAnErrorIsNotToldAgain() {
        final org.opensearch.cluster.node.DiscoveryNode peer = new org.opensearch.cluster.node.DiscoveryNode(
            "peer",
            buildNewFakeTransportAddress(),
            org.opensearch.Version.CURRENT
        );
        assertTrue("no handler for the action", LeaseAnnounce.answered(new org.opensearch.transport.ActionNotFoundTransportException("x")));
        assertTrue("a refused signature", LeaseAnnounce.answered(new org.opensearch.OpenSearchSecurityException("refused")));
        assertFalse("lost", LeaseAnnounce.answered(new java.io.IOException("lost")));
        assertFalse("unreachable", LeaseAnnounce.answered(new org.opensearch.transport.ConnectTransportException(peer, "refused")));
        assertFalse("too slow", LeaseAnnounce.answered(new org.opensearch.transport.ReceiveTimeoutTransportException(peer, "x", "late")));
    }
}
