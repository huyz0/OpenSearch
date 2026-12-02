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
import org.opensearch.serverless.shell.ServerlessNode;
import org.opensearch.test.OpenSearchTestCase;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/** {@code _delete_by_query?wait_for_completion=false}: a task id at once, its answer from {@code GET /_tasks/{id}} on any node. */
public class DeleteByQueryTasksTests extends OpenSearchTestCase {

    private static final long TTL = 60_000L;
    private static final int DOCUMENTS = 30;

    private Settings nodeSettings(String name) {
        return nodeSettings(name, true);
    }

    private Settings nodeSettings(String name, boolean background) {
        return Settings.builder()
            .put("node.name", name)
            .put("cluster.name", "serverless-tasks")
            .put("path.home", createTempDir())
            .put("network.host", "127.0.0.1")
            .put("http.port", "0")
            .put("transport.port", "0")
            .put("serverless.roles", "ingest")
            .put("serverless.tasks.background.enabled", background)
            .build();
    }

    private static ServerlessNode joined(ServerlessNode node, MetadataPlane plane) throws Exception {
        node.startup().start();
        node.setMetadataPlane(plane);
        return node;
    }

    private void seed(ServerlessNode node, MetadataPlane plane) throws Exception {
        plane.createIndex(new IndexDescriptor("alpha", "uuid-alpha-00000000", 1, "{\"properties\":{\"n\":{\"type\":\"long\"}}}", null));
        node.activation().activateWriter(plane, "alpha", 0).orElseThrow();
        final StringBuilder body = new StringBuilder();
        for (int i = 0; i < DOCUMENTS; i++) {
            body.append("{\"index\":{\"_id\":\"d").append(i).append("\"}}\n{\"n\":").append(i).append("}\n");
        }
        final Response bulk = send(node, "POST", "/alpha/_bulk?refresh=true", body.toString());
        assertTrue(bulk.body(), bulk.body().contains("\"errors\":false"));
    }

    public void testATaskIdComesBackAndAnyNodeReadsItsAnswer() throws Exception {
        final FsBlobStore shared = new FsBlobStore(8192, createTempDir(), false);
        final MetadataPlane planeA = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        final MetadataPlane planeB = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        try (
            ServerlessNode a = joined(new ServerlessNode(nodeSettings("tasks-a")), planeA);
            ServerlessNode b = joined(new ServerlessNode(nodeSettings("tasks-b")), planeB)
        ) {
            planeA.membership().refresh();
            planeB.membership().refresh();
            seed(a, planeA);

            final Response started = send(
                a,
                "POST",
                "/alpha/_delete_by_query?wait_for_completion=false&refresh=true",
                "{\"query\":{\"range\":{\"n\":{\"gte\":10}}}}"
            );
            assertEquals(started.body(), 200, started.status());
            final String id = (String) parse(started.body()).get("task");
            assertTrue(id, id.startsWith(a.localNode().getId() + ":"));

            assertBusy(() -> assertEquals(true, parse(send(a, "GET", "/_tasks/" + id, null).body()).get("completed")));
            final Map<String, Object> done = parse(send(a, "GET", "/_tasks/" + id, null).body());
            assertEquals(done.toString(), 20, ((Map<?, ?>) done.get("response")).get("deleted"));
            assertEquals("indices:data/write/delete/byquery", ((Map<?, ?>) done.get("task")).get("action"));

            final Response relayed = send(b, "GET", "/_tasks/" + id, null);
            assertEquals(relayed.body(), 200, relayed.status());
            assertEquals("the node the id names answers, relayed whole", done.get("response"), parse(relayed.body()).get("response"));
            assertEquals(404, send(b, "POST", "/_tasks/" + id + "/_cancel", null).status());

            final Response count = send(a, "GET", "/alpha/_count", null);
            assertTrue(count.body(), count.body().contains("\"count\":10"));
        }
    }

    public void testOffByDefaultTheRequestAndTheTasksApiAreRefusedAsBefore() throws Exception {
        final MetadataPlane plane = new MetadataPlane(
            new FsBlobStore(8192, createTempDir(), false),
            BlobPath.cleanPath(),
            System::currentTimeMillis,
            TTL
        );
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("tasks-off", false)), plane)) {
            plane.membership().refresh();
            seed(a, plane);
            final Response started = send(a, "POST", "/alpha/_delete_by_query?wait_for_completion=false", "{\"query\":{\"match_all\":{}}}");
            assertEquals(started.body(), 501, started.status());
            assertTrue(started.body(), started.body().contains("wait_for_completion=false"));
            assertEquals(501, send(a, "GET", "/_tasks", null).status());
            assertEquals(501, send(a, "GET", "/_tasks/" + a.localNode().getId() + ":1", null).status());
            assertEquals(501, send(a, "POST", "/_tasks/" + a.localNode().getId() + ":1/_cancel", null).status());
            assertEquals("nothing was deleted", 30, count(a));
        }
    }

    public void testTooManyRunningTasksIsA429AndNothingIsDeleted() throws Exception {
        final MetadataPlane plane = new MetadataPlane(
            new FsBlobStore(8192, createTempDir(), false),
            BlobPath.cleanPath(),
            System::currentTimeMillis,
            TTL
        );
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("tasks-full")), plane)) {
            plane.membership().refresh();
            seed(a, plane);
            final BackgroundTasks tasks = org.opensearch.serverless.rest.TasksHandler.tasks(a);
            for (int i = 0; i < BackgroundTasks.MAX_RUNNING; i++) {
                tasks.start("indices:data/write/delete/byquery", "held");
            }
            final Response refused = send(a, "POST", "/alpha/_delete_by_query?wait_for_completion=false", "{\"query\":{\"match_all\":{}}}");
            assertEquals(refused.body(), 429, refused.status());
            assertEquals(BackgroundTasks.MAX_RUNNING, tasks.running().size());
            assertEquals(30, count(a));
        }
    }

    public void testACancelOverRestReachesTheTaskOnTheNodeItsIdNames() throws Exception {
        final FsBlobStore shared = new FsBlobStore(8192, createTempDir(), false);
        final MetadataPlane planeA = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        final MetadataPlane planeB = new MetadataPlane(shared, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        try (
            ServerlessNode a = joined(new ServerlessNode(nodeSettings("cancel-a")), planeA);
            ServerlessNode b = joined(new ServerlessNode(nodeSettings("cancel-b")), planeB)
        ) {
            planeA.membership().refresh();
            planeB.membership().refresh();
            final BackgroundTasks tasks = org.opensearch.serverless.rest.TasksHandler.tasks(a);
            final BackgroundTask local = tasks.start("indices:data/write/delete/byquery", "local");
            final BackgroundTask remote = tasks.start("indices:data/write/delete/byquery", "remote");

            final Response here = send(a, "POST", "/_tasks/" + local.taskId() + "/_cancel", null);
            assertEquals(here.body(), 200, here.status());
            assertTrue(local.isCancelled());

            final Response relayed = send(b, "POST", "/_tasks/" + remote.taskId() + "/_cancel", null);
            assertEquals(relayed.body(), 200, relayed.status());
            assertTrue("the cancel reached the node that runs the task", remote.isCancelled());
            final Map<String, Object> read = parse(send(b, "GET", "/_tasks/" + remote.taskId(), null).body());
            assertEquals(false, read.get("completed"));
            assertEquals(true, ((Map<?, ?>) read.get("task")).get("cancelled"));
        }
    }

    /** Refuses, with a 403, every action whose name starts with one of its prefixes. */
    public static final class RefusingPlugin extends org.opensearch.plugins.Plugin implements org.opensearch.plugins.ActionPlugin {
        private final java.util.List<String> refused;
        final java.util.List<String> seen = new java.util.concurrent.CopyOnWriteArrayList<>();

        RefusingPlugin(String... refused) {
            this.refused = java.util.List.of(refused);
        }

        @Override
        public java.util.List<org.opensearch.action.support.ActionFilter> getActionFilters() {
            return java.util.List.of(new org.opensearch.action.support.ActionFilter() {
                @Override
                public int order() {
                    return 0;
                }

                @Override
                public <
                    Request extends org.opensearch.action.ActionRequest,
                    Response extends org.opensearch.core.action.ActionResponse> void apply(
                        org.opensearch.tasks.Task task,
                        String action,
                        Request request,
                        org.opensearch.action.support.ActionRequestMetadata<Request, Response> metadata,
                        org.opensearch.core.action.ActionListener<Response> listener,
                        org.opensearch.action.support.ActionFilterChain<Request, Response> chain
                    ) {
                    seen.add(action);
                    if (refused.stream().anyMatch(action::startsWith)) {
                        listener.onFailure(
                            new org.opensearch.OpenSearchStatusException("refused " + action, org.opensearch.core.rest.RestStatus.FORBIDDEN)
                        );
                        return;
                    }
                    chain.proceed(task, action, request, listener);
                }
            });
        }
    }

    public void testTheActionFiltersSeeEveryTaskCallAndARefusedDeleteStartsNoTask() throws Exception {
        final MetadataPlane plane = new MetadataPlane(
            new FsBlobStore(8192, createTempDir(), false),
            BlobPath.cleanPath(),
            System::currentTimeMillis,
            TTL
        );
        final RefusingPlugin plugin = new RefusingPlugin(
            "cluster:monitor/task",
            "cluster:admin/tasks",
            "indices:data/write/delete/byquery"
        );
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("tasks-gated"), java.util.List.of(plugin)), plane)) {
            plane.membership().refresh();
            seed(a, plane);
            final String id = a.localNode().getId() + ":1";
            assertEquals(403, send(a, "GET", "/_tasks", null).status());
            assertEquals(403, send(a, "GET", "/_tasks/" + id, null).status());
            assertEquals(403, send(a, "POST", "/_tasks/" + id + "/_cancel", null).status());
            assertTrue(plugin.seen.toString(), plugin.seen.contains("cluster:monitor/tasks/lists"));
            assertTrue(plugin.seen.toString(), plugin.seen.contains("cluster:monitor/task/get"));
            assertTrue(plugin.seen.toString(), plugin.seen.contains("cluster:admin/tasks/cancel"));
            final Response refused = send(a, "POST", "/alpha/_delete_by_query?wait_for_completion=false", "{\"query\":{\"match_all\":{}}}");
            assertEquals("the filter's refusal is the request's answer: " + refused.body(), 403, refused.status());
            assertTrue(org.opensearch.serverless.rest.TasksHandler.tasks(a).running().isEmpty());
            assertEquals(30, count(a));
        }
    }

    public void testRefusalsBeforeTheTaskStartsAreTheRequestsOwnAndIdsAreChecked() throws Exception {
        final org.opensearch.serverless.testkit.CountingBlobStore metered = new org.opensearch.serverless.testkit.CountingBlobStore(
            new FsBlobStore(8192, createTempDir(), false)
        );
        final MetadataPlane plane = new MetadataPlane(metered, BlobPath.cleanPath(), System::currentTimeMillis, TTL);
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("tasks-refusals")), plane)) {
            plane.membership().refresh();
            seed(a, plane);
            assertEquals(
                404,
                send(a, "POST", "/missing/_delete_by_query?wait_for_completion=false", "{\"query\":{\"match_all\":{}}}").status()
            );
            assertEquals(
                400,
                send(a, "POST", "/alpha/_delete_by_query?wait_for_completion=false&conflicts=maybe", "{\"query\":{\"match_all\":{}}}")
                    .status()
            );
            assertEquals(400, send(a, "GET", "/_tasks/not-a-task", null).status());
            assertEquals(404, send(a, "GET", "/_tasks/" + a.localNode().getId() + ":12", null).status());
            final Response maxDocs = send(
                a,
                "POST",
                "/alpha/_delete_by_query?wait_for_completion=false&max_docs=0",
                "{\"query\":{\"match_all\":{}}}"
            );
            assertEquals("a validation refusal is the request's answer, not a task's: " + maxDocs.body(), 400, maxDocs.status());
            for (int i = 0; i < 3; i++) {
                final Response elsewhere = send(a, "GET", "/_tasks/nobody:1" + i, null);
                assertEquals(elsewhere.body(), 404, elsewhere.status());
                assertTrue(elsewhere.body(), elsewhere.body().contains("cannot reach node [nobody]"));
            }
            assertFalse(
                "an unknown node is answered from the membership snapshot, never the store: " + metered.byPlace(),
                metered.byPlace().contains("nobody")
            );
            assertTrue("refused requests left no task behind", org.opensearch.serverless.rest.TasksHandler.tasks(a).running().isEmpty());
            assertEquals("an unknown parameter is refused", 400, send(a, "GET", "/_tasks?group_by=parents", null).status());
            assertEquals(200, send(a, "GET", "/_tasks?actions=indices:data/write/*", null).status());
            assertEquals("nothing was deleted by a refused request", 30, count(a));
        }
    }

    public void testACancelledWalkStopsBeforeItsNextPageAndSaysSo() throws Exception {
        final MetadataPlane plane = new MetadataPlane(
            new FsBlobStore(8192, createTempDir(), false),
            BlobPath.cleanPath(),
            System::currentTimeMillis,
            TTL
        );
        try (ServerlessNode a = joined(new ServerlessNode(nodeSettings("tasks-cancel")), plane)) {
            plane.membership().refresh();
            seed(a, plane);
            final var response = new ShardOperations(a, plane, true).cancelledBy(() -> true)
                .deleteByQuery("alpha", org.opensearch.index.query.QueryBuilders.matchAllQuery(), Long.MAX_VALUE, true, true)
                .response();
            assertEquals("by user request", response.getReasonCancelled());
            assertEquals(0L, response.getDeleted());
            assertEquals(30, count(a));
        }
    }

    private int count(ServerlessNode node) throws Exception {
        return ((Number) parse(send(node, "GET", "/alpha/_count", null).body()).get("count")).intValue();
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
