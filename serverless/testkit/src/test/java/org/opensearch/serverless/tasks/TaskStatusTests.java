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
import org.opensearch.serverless.cluster.IndexDescriptor;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.ops.ShardOperations;
import org.opensearch.serverless.rest.TasksHandler;
import org.opensearch.serverless.shell.ServerlessNode;
import org.opensearch.test.OpenSearchTestCase;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/** A task's {@code status}: core's by-scroll counts, live while it runs and its answer's once it ends, on a read of the task. */
public class TaskStatusTests extends OpenSearchTestCase {

    private static final long TTL = 60_000L;

    private Settings nodeSettings(String name) {
        return Settings.builder()
            .put("node.name", name)
            .put("cluster.name", "serverless-task-status")
            .put("path.home", createTempDir())
            .put("network.host", "127.0.0.1")
            .put("http.port", "0")
            .put("transport.port", "0")
            .put("serverless.roles", "ingest")
            .put("serverless.tasks.background.enabled", true)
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

    private void seed(ServerlessNode node, MetadataPlane plane, int documents) throws Exception {
        plane.createIndex(new IndexDescriptor("alpha", "uuid-alpha-00000000", 1, "{\"properties\":{\"n\":{\"type\":\"long\"}}}", null));
        node.activation().activateWriter(plane, "alpha", 0).orElseThrow();
        final StringBuilder body = new StringBuilder();
        for (int i = 0; i < documents; i++) {
            body.append("{\"index\":{\"_id\":\"d").append(i).append("\"}}\n{\"n\":").append(i).append("}\n");
        }
        final Response bulk = send(node, "POST", "/alpha/_bulk?refresh=true", body.toString());
        assertTrue(bulk.body(), bulk.body().contains("\"errors\":false"));
    }

    public void testARunningTaskShowsItsProgressOnAReadAndNotInAListing() throws Exception {
        final MetadataPlane plane = plane();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("status-running")), plane)) {
            plane.membership().refresh();
            final BackgroundTasks tasks = TasksHandler.tasks(a);
            final BackgroundTask task = tasks.start("indices:data/write/delete/byquery", "running");
            final TaskProgress progress = new TaskProgress();
            task.statusFrom(() -> progress.status(task.isCancelled()));
            progress.batch();
            progress.deleted();
            progress.deleted();
            progress.deleted();
            progress.conflict();

            final Map<String, Object> read = parse(send(a, "GET", "/_tasks/" + task.taskId(), null).body());
            assertEquals(false, read.get("completed"));
            final Map<?, ?> status = (Map<?, ?>) ((Map<?, ?>) read.get("task")).get("status");
            assertNotNull(read.toString(), status);
            assertEquals(status.toString(), 4, status.get("total"));
            assertEquals(3, status.get("deleted"));
            assertEquals(1, status.get("version_conflicts"));
            assertEquals(1, status.get("batches"));
            assertNull(status.get("canceled"));

            final Map<String, Object> listed = parse(send(a, "GET", "/_tasks", null).body());
            final Map<?, ?> inListing = (Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) listed.get("nodes")).get(a.localNode().getId()))
                .get("tasks")).get(task.taskId());
            assertNull("a listing shows no status, as core's without detailed: " + inListing, inListing.get("status"));

            final Map<String, Object> cancel = parse(send(a, "POST", "/_tasks/" + task.taskId() + "/_cancel", null).body());
            assertFalse("a cancel's answer shows no status: " + cancel, cancel.toString().contains("status"));
            final Map<?, ?> after = (Map<?, ?>) ((Map<?, ?>) parse(send(a, "GET", "/_tasks/" + task.taskId(), null).body()).get("task"))
                .get("status");
            assertEquals("by user request", after.get("canceled"));
        }
    }

    public void testAnEndedDeleteByQueryShowsItsAnswersCounts() throws Exception {
        final MetadataPlane plane = plane();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("status-ended")), plane)) {
            plane.membership().refresh();
            seed(a, plane, 30);
            final Response started = send(
                a,
                "POST",
                "/alpha/_delete_by_query?wait_for_completion=false&refresh=true",
                "{\"query\":{\"range\":{\"n\":{\"gte\":10}}}}"
            );
            assertEquals(started.body(), 200, started.status());
            final String id = (String) parse(started.body()).get("task");
            final Response done = send(a, "GET", "/_tasks/" + id + "?wait_for_completion=true", null);
            assertEquals(done.body(), 200, done.status());
            final Map<String, Object> body = parse(done.body());
            assertEquals(true, body.get("completed"));
            final Map<?, ?> status = (Map<?, ?>) ((Map<?, ?>) body.get("task")).get("status");
            final Map<?, ?> response = (Map<?, ?>) body.get("response");
            assertNotNull(body.toString(), status);
            assertEquals(20, status.get("deleted"));
            for (String field : new String[] { "total", "deleted", "batches", "version_conflicts", "noops" }) {
                assertEquals("status and answer agree on " + field + ": " + body, response.get(field), status.get(field));
            }
        }
    }

    public void testTheWalkCountsEachDocumentIntoItsProgress() throws Exception {
        final MetadataPlane plane = plane();
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("status-walk")), plane)) {
            plane.membership().refresh();
            seed(a, plane, 30);
            final TaskProgress progress = new TaskProgress();
            new ShardOperations(a, plane, true).progressTo(progress)
                .deleteByQuery("alpha", org.opensearch.index.query.QueryBuilders.matchAllQuery(), Long.MAX_VALUE, true, false);
            final var status = progress.status(false);
            assertEquals(30L, status.getTotal());
            assertEquals(30L, status.getDeleted());
            assertEquals(1, status.getBatches());
            assertEquals(0L, status.getVersionConflicts());
        }
    }

    private static Map<String, Object> parse(String body) {
        return XContentHelper.convertToMap(new BytesArray(body), false, XContentType.JSON).v2();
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
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
                .build();
            final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return new Response(response.statusCode(), response.body());
        }
    }
}
