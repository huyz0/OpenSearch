/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.tasks;

import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.rest.TasksHandler;
import org.opensearch.serverless.shell.ServerlessNode;
import org.opensearch.test.OpenSearchTestCase;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** {@code GET /_tasks/{id}?wait_for_completion=true}: it waits for the task to end, here or on the node its id names. */
public class TaskWaitTests extends OpenSearchTestCase {

    private static final long TTL = 60_000L;

    private Settings nodeSettings(String name) {
        return nodeSettings(name, Settings.EMPTY);
    }

    private Settings nodeSettings(String name, Settings extra) {
        return Settings.builder()
            .put("node.name", name)
            .put("cluster.name", "serverless-task-wait")
            .put("path.home", createTempDir())
            .put("network.host", "127.0.0.1")
            .put("http.port", "0")
            .put("transport.port", "0")
            .put("serverless.roles", "ingest")
            .put("serverless.tasks.background.enabled", true)
            .put(extra)
            .build();
    }

    private static ServerlessNode joined(ServerlessNode node, MetadataPlane plane) throws Exception {
        node.startup().start();
        node.setMetadataPlane(plane);
        return node;
    }

    private MetadataPlane plane() throws java.io.IOException {
        return new MetadataPlane(new FsBlobStore(8192, createTempDir(), false), BlobPath.cleanPath(), System::currentTimeMillis, TTL);
    }

    /** Ends the task with an answer after the given delay, on a thread of its own. */
    private static Thread finishLater(BackgroundTasks tasks, BackgroundTask task, long millis) {
        final Thread thread = new Thread(() -> {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            tasks.finish(task, new BytesArray("{\"deleted\":7}"), () -> new BytesArray("{\"deleted\":7}"));
        });
        thread.start();
        return thread;
    }

    public void testAWaitHereAnswersOnceTheTaskEndsWithItsAnswer() throws Exception {
        final MetadataPlane plane = plane();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("wait-local")), plane)) {
            plane.membership().refresh();
            final BackgroundTasks tasks = TasksHandler.tasks(a);
            final BackgroundTask task = tasks.start("indices:data/write/delete/byquery", "waited");
            final Thread finisher = finishLater(tasks, task, 400);
            final long started = System.nanoTime();
            final Response waited = send(a, "GET", "/_tasks/" + task.taskId() + "?wait_for_completion=true&timeout=20s");
            final long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            finisher.join();
            assertEquals(waited.body(), 200, waited.status());
            final Map<String, Object> body = parse(waited.body());
            assertEquals(true, body.get("completed"));
            assertEquals(7, ((Map<?, ?>) body.get("response")).get("deleted"));
            assertTrue("waited for the end, took " + tookMillis + " ms", tookMillis >= 350);
            assertTrue("answered soon after the end, took " + tookMillis + " ms", tookMillis < 5_000);
            assertEquals("the waiter's slot is given back", 0, tasks.waiters());
        }
    }

    public void testAWaitOnAnotherNodesTaskIsAnsweredWhenItEndsThere() throws Exception {
        final FsBlobStore shared = new FsBlobStore(8192, createTempDir(), false);
        final MetadataPlane planeA = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        final MetadataPlane planeB = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        try (
            ServerlessNode a = joined(new ServerlessNode(nodeSettings("wait-a")), planeA);
            ServerlessNode b = joined(new ServerlessNode(nodeSettings("wait-b")), planeB)
        ) {
            planeA.membership().refresh();
            planeB.membership().refresh();
            final BackgroundTasks tasks = TasksHandler.tasks(a);
            final BackgroundTask task = tasks.start("indices:data/write/delete/byquery", "remote");
            final Thread finisher = finishLater(tasks, task, 400);
            final Response waited = send(b, "GET", "/_tasks/" + task.taskId() + "?wait_for_completion=true");
            finisher.join();
            assertEquals(waited.body(), 200, waited.status());
            assertEquals(true, parse(waited.body()).get("completed"));
            assertEquals(0, TasksHandler.tasks(b).waiters());
        }
    }

    public void testAWaitPastItsTimeoutIsA504AndAnEndedTaskAnswersAtOnce() throws Exception {
        final MetadataPlane plane = plane();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("wait-timeout")), plane)) {
            plane.membership().refresh();
            final BackgroundTasks tasks = TasksHandler.tasks(a);
            final BackgroundTask task = tasks.start("indices:data/write/delete/byquery", "slow");
            final long started = System.nanoTime();
            final Response late = send(a, "GET", "/_tasks/" + task.taskId() + "?wait_for_completion=true&timeout=300ms");
            final long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertEquals(late.body(), 504, late.status());
            assertTrue(late.body(), late.body().contains("timeout_exception"));
            assertTrue(late.body(), late.body().contains("Timed out waiting for completion of [" + task.taskId() + "]"));
            assertTrue("waited its timeout, took " + tookMillis + " ms", tookMillis >= 250);
            assertEquals(0, tasks.waiters());

            tasks.finish(task, new BytesArray("{}"), () -> new BytesArray("{}"));
            final Response ended = send(a, "GET", "/_tasks/" + task.taskId() + "?wait_for_completion=true&timeout=0s");
            assertEquals(ended.body(), 200, ended.status());
            assertEquals(true, parse(ended.body()).get("completed"));
        }
    }

    public void testAWaitIsClampedToTheNodesLongestWait() throws Exception {
        final MetadataPlane plane = plane();
        final Settings clamp = Settings.builder().put("serverless.tasks.wait.max", "400ms").build();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("wait-clamp", clamp)), plane)) {
            plane.membership().refresh();
            final BackgroundTask task = TasksHandler.tasks(a).start("indices:data/write/delete/byquery", "slow");
            final long started = System.nanoTime();
            final Response clamped = send(a, "GET", "/_tasks/" + task.taskId() + "?wait_for_completion=true&timeout=1h");
            final long tookMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertEquals(clamped.body(), 504, clamped.status());
            assertTrue("an hour asked for, the node's 400 ms waited: " + tookMillis + " ms", tookMillis < 10_000);
        }
    }

    public void testAMissingTaskIsA404WithoutWaiting() throws Exception {
        final MetadataPlane plane = plane();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("wait-missing")), plane)) {
            plane.membership().refresh();
            final long started = System.nanoTime();
            final Response missing = send(a, "GET", "/_tasks/" + a.localNode().getId() + ":999?wait_for_completion=true&timeout=20s");
            assertEquals(missing.body(), 404, missing.status());
            assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 10_000);
        }
    }

    public void testTheWaitParametersAreReadOnlyByAReadOfOneTask() throws Exception {
        final MetadataPlane plane = plane();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("wait-params")), plane)) {
            plane.membership().refresh();
            final BackgroundTask task = TasksHandler.tasks(a).start("indices:data/write/delete/byquery", "x");
            assertEquals(400, send(a, "GET", "/_tasks?wait_for_completion=true").status());
            assertEquals(400, send(a, "GET", "/_tasks?timeout=1s").status());
            assertEquals(400, send(a, "POST", "/_tasks/" + task.taskId() + "/_cancel?wait_for_completion=true").status());
            assertEquals(400, send(a, "GET", "/_tasks/" + task.taskId() + "?timeout=soon").status());
            assertFalse(task.isCancelled());
        }
    }

    public void testTheFiltersSeeAWaitedReadOnce() throws Exception {
        final MetadataPlane plane = plane();
        final DeleteByQueryTasksTests.RefusingPlugin counting = new DeleteByQueryTasksTests.RefusingPlugin();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("wait-filters"), java.util.List.of(counting)), plane)) {
            plane.membership().refresh();
            final BackgroundTasks tasks = TasksHandler.tasks(a);
            final BackgroundTask task = tasks.start("indices:data/write/delete/byquery", "filtered");
            final Thread finisher = finishLater(tasks, task, 1_500);
            final Response waited = send(a, "GET", "/_tasks/" + task.taskId() + "?wait_for_completion=true");
            finisher.join();
            assertEquals(waited.body(), 200, waited.status());
            assertEquals(counting.seen.toString(), 1, counting.seen.stream().filter("cluster:monitor/task/get"::equals).count());
        }
    }

    public void testWaitersAreBoundedAndGivenBack() {
        final BackgroundTasks tasks = new BackgroundTasks("n", System::nanoTime, System::currentTimeMillis);
        for (int i = 0; i < BackgroundTasks.MAX_WAITERS; i++) {
            assertTrue(tasks.tryWait());
        }
        assertFalse("one more waiter than the bound is refused", tasks.tryWait());
        tasks.endWait();
        assertTrue(tasks.tryWait());
        assertEquals(BackgroundTasks.MAX_WAITERS, tasks.waiters());
    }

    private static Map<String, Object> parse(String body) {
        return XContentHelper.convertToMap(new BytesArray(body), false, XContentType.JSON).v2();
    }

    private record Response(int status, String body) {
    }

    private static Response send(ServerlessNode node, String method, String path) throws Exception {
        final var address = node.boundHttpAddress().publishAddress();
        try (HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()) {
            final HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://" + address.getAddress() + ":" + address.getPort() + path))
                .timeout(Duration.ofSeconds(60))
                .method(method, HttpRequest.BodyPublishers.noBody())
                .build();
            final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return new Response(response.statusCode(), response.body());
        }
    }
}
