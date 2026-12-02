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
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.rest.ClusterSettingsHandler;
import org.opensearch.serverless.shell.ServerlessNode;
import org.opensearch.serverless.testkit.CountingBlobStore;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** A node that changes something peers poll for tells them, and each reads it once now rather than at its poll. */
public class MetaChangeHintsTests extends OpenSearchTestCase {

    private static final long TTL = 60_000L;

    private Settings nodeSettings(String name) {
        return Settings.builder()
            .put("node.name", name)
            .put("cluster.name", "serverless-meta-change")
            .put("path.home", createTempDir())
            .put("network.host", "127.0.0.1")
            .put("http.port", "0")
            .put("transport.port", "0")
            .put("serverless.roles", "ingest")
            .build();
    }

    private static ServerlessNode joined(ServerlessNode node, MetadataPlane plane) throws Exception {
        node.startup().start();
        node.setMetadataPlane(plane);
        return node;
    }

    public void testAClusterSettingsWriteIsReadByAPeerAtOnce() throws Exception {
        final FsBlobStore shared = new FsBlobStore(8192, createTempDir(), false);
        final CountingBlobStore storeA = new CountingBlobStore(shared);
        final MetadataPlane planeA = new MetadataPlane(storeA, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        final MetadataPlane planeB = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        try (
            ServerlessNode a = joined(new ServerlessNode(nodeSettings("hint-a")), planeA);
            ServerlessNode b = joined(new ServerlessNode(nodeSettings("hint-b")), planeB)
        ) {
            planeA.membership().refresh();
            planeB.membership().refresh();
            assertFalse("buckets are off by default", a.bucketsNewIndex(Settings.EMPTY));

            storeA.reset();
            final Settings written = planeB.clusterConfig().update(Map.of("serverless.bucket", "auto"));
            ClusterSettingsHandler.applyWritten(b, written);
            assertTrue("the writer follows at once", b.bucketsNewIndex(Settings.EMPTY));
            // Not the five-minute poll: the hint.
            assertBusy(() -> assertTrue("the peer follows within the hint", a.bucketsNewIndex(Settings.EMPTY)));
            assertEquals(
                "one read of the settings register: " + storeA.byPlace(),
                1L,
                storeA.registerReads() - transportSecretReads(storeA)
            );
        }
    }

    /** The transport secret a node reads on the first signed call it gets: once a node, not a hint's cost. */
    private static long transportSecretReads(CountingBlobStore store) {
        return store.byPlace().lines().filter(l -> l.contains("transport-secret")).mapToLong(l -> Long.parseLong(l.split(" ")[0])).sum();
    }

    public void testHintsInsideAGapCostOneReadNowAndOneWhenItEnds() throws Exception {
        final MetadataPlane plane = new MetadataPlane(
            new FsBlobStore(8192, createTempDir(), false),
            BlobPath.cleanPath(),
            System::currentTimeMillis,
            TTL
        );
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("hint-gap")), plane)) {
            final AtomicLong nanos = new AtomicLong(1_000_000_000L);
            final MetaChangeHints hints = new MetaChangeHints(ShardRouter.of(a), nanos::get);
            final AtomicInteger reads = new AtomicInteger();
            final AtomicInteger other = new AtomicInteger();
            hints.register("test/topic", reads::incrementAndGet);
            hints.register("test/other", other::incrementAndGet);

            assertTrue(hints.onHint("test/topic"));
            assertBusy(() -> assertEquals("the first now", 1, reads.get()));
            assertTrue(hints.onHint("test/topic"));
            assertTrue(hints.onHint("test/topic"));
            assertTrue(hints.onHint("test/topic"));
            assertEquals("the rest wait for the gap", 1, reads.get());
            assertBusy(() -> assertEquals("and are one read when it ends", 2, reads.get()));
            Thread.sleep(MetaChangeHints.GAP_MILLIS + 200);
            assertEquals(2, reads.get());
            assertEquals("another topic's read never ran", 0, other.get());
            assertFalse("an unknown topic is answered false", hints.onHint("test/unknown"));
        }
    }

    public void testAHintWhileItsTopicIsBeingReadIsReadAgainAfterIt() throws Exception {
        final MetadataPlane plane = new MetadataPlane(
            new FsBlobStore(8192, createTempDir(), false),
            BlobPath.cleanPath(),
            System::currentTimeMillis,
            TTL
        );
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("hint-again")), plane)) {
            final MetaChangeHints hints = new MetaChangeHints(ShardRouter.of(a), System::nanoTime);
            final java.util.concurrent.CountDownLatch inRead = new java.util.concurrent.CountDownLatch(1);
            final java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
            final AtomicInteger reads = new AtomicInteger();
            hints.register("test/slow", () -> {
                if (reads.incrementAndGet() == 1) {
                    inRead.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            assertTrue(hints.onHint("test/slow"));
            assertTrue(inRead.await(10, java.util.concurrent.TimeUnit.SECONDS));
            // The change may have landed after what the running read saw: one more read follows it.
            assertTrue(hints.onHint("test/slow"));
            release.countDown();
            assertBusy(() -> assertEquals(2, reads.get()));
        }
    }

    public void testTopicsAreBounded() throws Exception {
        final MetadataPlane plane = new MetadataPlane(
            new FsBlobStore(8192, createTempDir(), false),
            BlobPath.cleanPath(),
            System::currentTimeMillis,
            TTL
        );
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("hint-bounds")), plane)) {
            final MetaChangeHints hints = new MetaChangeHints(ShardRouter.of(a), System::nanoTime);
            expectThrows(IllegalArgumentException.class, () -> hints.register("", () -> {}));
            expectThrows(IllegalArgumentException.class, () -> hints.register("x".repeat(MetaChangeHints.MAX_TOPIC_BYTES + 1), () -> {}));
            expectThrows(
                IllegalArgumentException.class,
                () -> hints.register("\u00e9".repeat(MetaChangeHints.MAX_TOPIC_BYTES / 2 + 1), () -> {})
            );
            for (int i = 0; i < MetaChangeHints.MAX_TOPICS; i++) {
                hints.register("t/" + i, () -> {});
            }
            expectThrows(IllegalArgumentException.class, () -> hints.register("t/one-too-many", () -> {}));
            final AtomicInteger replaced = new AtomicInteger();
            hints.register("t/0", replaced::incrementAndGet);
            assertTrue(hints.onHint("t/0"));
            assertBusy(() -> assertEquals("a held topic can be replaced", 1, replaced.get()));
        }
    }

    public void testAHintRoundTripsAndAnEmptyOrOverlongTopicIsRefused() throws Exception {
        final org.opensearch.common.io.stream.BytesStreamOutput out = new org.opensearch.common.io.stream.BytesStreamOutput();
        new MetaChangeRequest(MetaChangeHints.CLUSTER_SETTINGS).writeTo(out);
        assertEquals(MetaChangeHints.CLUSTER_SETTINGS, new MetaChangeRequest(out.bytes().streamInput()).topic());
        for (String bad : new String[] { "", "x".repeat(MetaChangeHints.MAX_TOPIC_BYTES + 1) }) {
            final org.opensearch.common.io.stream.BytesStreamOutput refused = new org.opensearch.common.io.stream.BytesStreamOutput();
            new MetaChangeRequest(bad).writeTo(refused);
            expectThrows(java.io.IOException.class, () -> new MetaChangeRequest(refused.bytes().streamInput()));
        }
    }
}
