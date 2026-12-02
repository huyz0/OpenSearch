/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.testkit;

import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.common.settings.Settings;
import org.opensearch.serverless.cluster.IndexDescriptor;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.reconcile.BackgroundReconciler;
import org.opensearch.serverless.shell.ServerlessNode;
import org.opensearch.serverless.snapshot.BackgroundRestores;
import org.opensearch.test.OpenSearchTestCase;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A restore with {@code wait_for_completion} absent or false answers {@code {"accepted":true}} before its copy behind
 * {@code serverless.snapshots.restore.background.enabled}, with each restored index marked until the copy lands.
 */
public class ServerlessBackgroundRestoreTests extends OpenSearchTestCase {

    private static final long TTL = 300_000L;
    private static final String MAPPING = "{\"properties\":{\"msg\":{\"type\":\"text\"}}}";

    private interface Body {
        void run(ServerlessNode node, MetadataPlane plane, BackgroundRestores restores) throws Exception;
    }

    /** A node with index {@code one} holding one published document, captured in snapshot {@code backups/s}. */
    private final AtomicLong clock = new AtomicLong(1_000L);

    private void withSnapshot(Settings extra, Body body) throws Exception {
        final MetadataPlane plane = new MetadataPlane(new FsBlobStore(1024, createTempDir(), false), BlobPath.cleanPath(), clock::get, TTL);
        plane.createIndex(new IndexDescriptor("one", "uuid-one-00000000000", 1, MAPPING, null));
        final Settings settings = Settings.builder()
            .put("node.name", "restore-" + randomAlphaOfLength(5).toLowerCase(java.util.Locale.ROOT))
            .put("cluster.name", "serverless-background-restore")
            .put("path.home", createTempDir())
            .put("network.host", "127.0.0.1")
            .put("http.port", "0")
            .put("transport.port", "0")
            .put("serverless.roles", "ingest")
            .put(extra)
            .build();
        try (ServerlessNode node = new ServerlessNode(settings)) {
            node.startup().start();
            node.setMetadataPlane(plane);
            final BackgroundReconciler loop = new BackgroundReconciler(node, plane);
            loop.want("one", 0);
            loop.tick(clock.get());
            assertEquals(201, send(node, "PUT", "/one/_doc/1?refresh=true", "{\"msg\":\"doc\"}").status());
            loop.tick(clock.get());
            assertEquals(200, send(node, "PUT", "/_snapshot/backups", null).status());
            final Response taken = send(node, "PUT", "/_snapshot/backups/s", "{\"indices\":\"one\"}");
            assertEquals(taken.body(), 200, taken.status());
            body.run(node, plane, node.part(BackgroundRestores.class));
        }
    }

    private static Settings on() {
        return Settings.builder().put("serverless.snapshots.restore.background.enabled", true).build();
    }

    private static Response restoreAs(ServerlessNode node, String target, String query) throws Exception {
        return send(
            node,
            "POST",
            "/_snapshot/backups/s/_restore" + query,
            "{\"rename_pattern\":\"one\",\"rename_replacement\":\"" + target + "\"}"
        );
    }

    /** Serves the restored index's shard on the node, then counts its documents. */
    private int count(ServerlessNode node, String index) throws Exception {
        final BackgroundReconciler loop = new BackgroundReconciler(node, node.metadataPlane());
        loop.want(index, 0);
        loop.tick(clock.get());
        final Response counted = send(node, "GET", "/" + index + "/_count", null);
        assertEquals(counted.body(), 200, counted.status());
        return Integer.parseInt(counted.body().replaceAll(".*\"count\":(\\d+).*", "$1"));
    }

    public void testOffOrWaitingTheRestoreCopiesBeforeItAnswersAsBefore() throws Exception {
        for (Settings mode : new Settings[] { Settings.EMPTY, on() }) {
            withSnapshot(mode, (node, plane, restores) -> {
                restores.beforeCopy(() -> fail("a synchronous restore never runs the background copy"));
                final String query = mode == Settings.EMPTY ? "" : "?wait_for_completion=true";
                final Response restored = restoreAs(node, "copy", query);
                assertEquals(restored.body(), 200, restored.status());
                assertEquals("the copy landed before the answer", 1, count(node, "copy"));
                assertFalse(plane.describe("copy").orElseThrow().isRestoring());
                assertEquals(0, restores.running());
            });
        }
    }

    public void testTheAnswerComesBeforeTheCopyAndTheIndexIsMarkedUntilItLands() throws Exception {
        withSnapshot(on(), (node, plane, restores) -> {
            final CountDownLatch held = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            restores.beforeCopy(() -> {
                held.countDown();
                assertTrue(release.await(30, TimeUnit.SECONDS));
            });
            final Response accepted = restoreAs(node, "copy", "");
            assertEquals(accepted.body(), 200, accepted.status());
            assertEquals("{\"accepted\":true}", accepted.body());
            assertTrue(held.await(30, TimeUnit.SECONDS));
            assertTrue("the descriptor exists, marked, when the answer is sent", plane.describe("copy").orElseThrow().isRestoring());
            assertEquals(1, restores.running());
            assertEquals("a search of the marked index is refused", 503, send(node, "GET", "/copy/_search", null).status());
            assertEquals(
                "a write to the marked index finds no target, as the mark tests pin",
                404,
                send(node, "PUT", "/copy/_doc/2", "{\"msg\":\"x\"}").status()
            );
            final Response retry = restoreAs(node, "copy", "");
            assertEquals(retry.body(), 400, retry.status());
            assertTrue(retry.body(), retry.body().contains("index_already_exists"));
            release.countDown();
            assertBusy(() -> assertEquals(0, restores.running()));
            assertFalse(plane.describe("copy").orElseThrow().isRestoring());
            assertEquals(1, count(node, "copy"));
            assertEquals(0L, restores.failed());
        });
    }

    public void testRefusalsBeforeTheFirstWriteAreTheRequestsOwnAndTakeNoSlot() throws Exception {
        withSnapshot(on(), (node, plane, restores) -> {
            final AtomicBoolean copied = new AtomicBoolean();
            restores.beforeCopy(() -> copied.set(true));
            assertEquals(404, send(node, "POST", "/_snapshot/backups/missing/_restore", "{}").status());
            final Response existing = send(node, "POST", "/_snapshot/backups/s/_restore", "{}");
            assertEquals(existing.body(), 400, existing.status());
            assertEquals(404, send(node, "POST", "/_snapshot/backups/s/_restore", "{\"indices\":\"absent\"}").status());
            assertEquals(0, restores.running());
            assertFalse("no copy started", copied.get());
            assertEquals(0L, restores.failed());
        });
    }

    public void testARestorePastTheCapIsA429AndWritesNothing() throws Exception {
        withSnapshot(
            Settings.builder().put(on()).put("serverless.snapshots.restore.background.max", 1).build(),
            (node, plane, restores) -> {
                final CountDownLatch release = new CountDownLatch(1);
                restores.beforeCopy(() -> assertTrue(release.await(30, TimeUnit.SECONDS)));
                assertEquals(200, restoreAs(node, "first", "").status());
                final Response second = restoreAs(node, "second", "");
                assertEquals(second.body(), 429, second.status());
                assertTrue(plane.describe("second").isEmpty());
                release.countDown();
                assertBusy(() -> assertEquals(0, restores.running()));
                assertEquals(1, count(node, "first"));
            }
        );
    }

    public void testAnIndexDeletedDuringItsCopyEndsTheCopyInAFailureAndTheNameRestoresAgain() throws Exception {
        withSnapshot(on(), (node, plane, restores) -> {
            final CountDownLatch held = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            restores.beforeCopy(() -> {
                held.countDown();
                assertTrue(release.await(30, TimeUnit.SECONDS));
            });
            assertEquals(200, restoreAs(node, "copy", "").status());
            assertTrue(held.await(30, TimeUnit.SECONDS));
            assertEquals(200, send(node, "DELETE", "/copy", null).status());
            release.countDown();
            assertBusy(() -> assertEquals(1L, restores.failed()));
            assertEquals(0, restores.running());
            assertTrue(plane.describe("copy").isEmpty());

            restores.beforeCopy(() -> {});
            assertEquals(200, restoreAs(node, "copy", "").status());
            assertBusy(() -> assertEquals(0, restores.running()));
            assertEquals(1, count(node, "copy"));
        });
    }

    public void testADrainStopsAHeldCopyAndRemovesWhatItMade() throws Exception {
        withSnapshot(
            Settings.builder().put(on()).put("serverless.snapshots.restore.background.grace", "20s").build(),
            (node, plane, restores) -> {
                final CountDownLatch held = new CountDownLatch(1);
                restores.beforeCopy(() -> {
                    held.countDown();
                    while (restores.draining() == false) {
                        Thread.sleep(10);
                    }
                });
                assertEquals(200, restoreAs(node, "copy", "").status());
                assertTrue(held.await(30, TimeUnit.SECONDS));
                node.close();
                assertEquals("the drain waited for the copy to end", 0, restores.running());
                assertEquals(1L, restores.failed());
                assertTrue("the restored index was removed", plane.describe("copy").isEmpty());
            }
        );
    }

    public void testAnErrorInTheCopyRemovesTheIndexAndFreesTheSlot() throws Exception {
        withSnapshot(on(), (node, plane, restores) -> {
            restores.beforeCopy(() -> { throw new AssertionError("planted"); });
            assertEquals(200, restoreAs(node, "copy", "").status());
            assertBusy(() -> assertEquals(1L, restores.failed()));
            assertEquals(0, restores.running());
            assertTrue(plane.describe("copy").isEmpty());
        });
    }

    public void testOnceADrainHasStartedARestoreIsA503AndWritesNothing() throws Exception {
        withSnapshot(on(), (node, plane, restores) -> {
            restores.drain();
            final Response refused = restoreAs(node, "copy", "");
            assertEquals(refused.body(), 503, refused.status());
            assertTrue(plane.describe("copy").isEmpty());
            assertEquals(0, restores.running());
            assertEquals("waiting is still served", 200, restoreAs(node, "copy", "?wait_for_completion=true").status());
        });
    }

    public void testTheBoundsAreCheckedAndTheSwitchIsOffByDefault() throws Exception {
        final String max = "serverless.snapshots.restore.background.max";
        expectThrows(IllegalArgumentException.class, () -> new BackgroundRestores(Settings.builder().put(max, 0).build()));
        expectThrows(IllegalArgumentException.class, () -> new BackgroundRestores(Settings.builder().put(max, 17).build()));
        expectThrows(
            IllegalArgumentException.class,
            () -> new BackgroundRestores(Settings.builder().put("serverless.snapshots.restore.background.grace", "soon").build())
        );
        final BackgroundRestores defaults = new BackgroundRestores(Settings.EMPTY);
        assertFalse("off by default", defaults.enabled());
        defaults.drain();
        assertTrue(defaults.draining());
    }

    private record Response(int status, String body) {
    }

    private static Response send(ServerlessNode node, String method, String path, String body) throws Exception {
        final var address = node.boundHttpAddress().publishAddress();
        try (HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()) {
            final HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://" + address.getAddress() + ":" + address.getPort() + path))
                .timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json")
                .method(
                    method,
                    body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8)
                )
                .build();
            final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return new Response(response.statusCode(), response.body());
        }
    }
}
