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
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.serverless.cluster.IndexDescriptor;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.reconcile.BackgroundReconciler;
import org.opensearch.serverless.shell.ServerlessNode;
import org.opensearch.test.OpenSearchTestCase;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** {@code collapse} on {@code _search}: one hit per value of a field, the best of each, over every shard. */
public class ServerlessCollapseTests extends OpenSearchTestCase {

    private static final long TTL = 30_000L;
    private static final String MAPPING = "{\"properties\":{\"user\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"},"
        + "\"team\":{\"type\":\"long\"},\"msg\":{\"type\":\"text\"}}}";
    private static final String[] USERS = { "ann", "bob", "cid" };
    private static final int PER_USER = 8;

    private ServerlessNode node;

    @Override
    public void tearDown() throws Exception {
        if (node != null) {
            node.close();
        }
        super.tearDown();
    }

    /** Three users with eight documents each over two shards, so every user is on both; n is unique, highest for ann. */
    private void seeded() throws Exception {
        final AtomicLong clock = new AtomicLong(1_000L);
        final MetadataPlane plane = new MetadataPlane(new FsBlobStore(1024, createTempDir(), false), BlobPath.cleanPath(), clock::get, TTL);
        plane.createIndex(new IndexDescriptor("alpha", "uuid-alpha-00000000", 2, MAPPING, null));
        node = new ServerlessNode(
            Settings.builder()
                .put("node.name", "collapse")
                .put("cluster.name", "serverless-collapse")
                .put("path.home", createTempDir())
                .put("network.host", "127.0.0.1")
                .put("http.port", "0")
                .put("transport.port", "0")
                .put("serverless.roles", "ingest")
                .build()
        );
        node.startup().start();
        node.setMetadataPlane(plane);
        final BackgroundReconciler loop = new BackgroundReconciler(node, plane);
        loop.want("alpha", 0);
        loop.want("alpha", 1);
        loop.tick(clock.get());
        final StringBuilder body = new StringBuilder();
        for (int u = 0; u < USERS.length; u++) {
            for (int i = 0; i < PER_USER; i++) {
                final int n = (USERS.length - u) * 100 + i;
                body.append("{\"index\":{\"_id\":\"")
                    .append(USERS[u])
                    .append('-')
                    .append(i)
                    .append("\"}}\n{\"user\":\"")
                    .append(USERS[u])
                    .append("\",\"n\":")
                    .append(n)
                    .append(i % 2 == 0 ? ",\"team\":" + (i % 4) : "")
                    .append(",\"msg\":\"hello\"}\n");
            }
        }
        final Response bulk = send("POST", "/alpha/_bulk?refresh=true", body.toString());
        assertTrue(bulk.body(), bulk.body().contains("\"errors\":false"));
    }

    public void testCollapseAnswersTheBestHitOfEachValueOverEveryShard() throws Exception {
        seeded();
        final Map<String, Object> answer = search("{\"sort\":[{\"n\":\"desc\"}],\"collapse\":{\"field\":\"user\"},\"size\":10}");
        final List<Map<String, Object>> hits = hits(answer);
        assertEquals(answer.toString(), List.of("ann-7", "bob-7", "cid-7"), ids(hits));
        assertEquals("the total counts every match, not every group", USERS.length * PER_USER, total(answer));
        assertEquals(List.of("ann"), ((Map<?, ?>) hits.get(0).get("fields")).get("user"));
    }

    public void testFromAndSizePageTheGroups() throws Exception {
        seeded();
        assertEquals(
            List.of("bob-7"),
            ids(hits(search("{\"sort\":[{\"n\":\"desc\"}],\"collapse\":{\"field\":\"user\"},\"from\":1,\"size\":1}")))
        );
        assertEquals(List.of(), ids(hits(search("{\"sort\":[{\"n\":\"desc\"}],\"collapse\":{\"field\":\"user\"},\"from\":3,\"size\":5}"))));
    }

    public void testANumericFieldCollapsesAndDocumentsWithoutAValueAreOneGroup() throws Exception {
        seeded();
        final List<Map<String, Object>> hits = hits(search("{\"sort\":[{\"n\":\"desc\"}],\"collapse\":{\"field\":\"team\"},\"size\":10}"));
        // ann-7 has no team; ann-6 team 2, ann-4 team 0; every other document repeats one of those three groups.
        assertEquals(List.of("ann-7", "ann-6", "ann-4"), ids(hits));
    }

    public void testInnerHitsUnderCollapseAreRefused() throws Exception {
        seeded();
        final Response refused = send(
            "POST",
            "/alpha/_search",
            "{\"collapse\":{\"field\":\"user\",\"inner_hits\":{\"name\":\"recent\",\"size\":2}}}"
        );
        assertEquals(refused.body(), 501, refused.status());
        assertTrue(refused.body(), refused.body().contains("inner_hits"));
    }

    public void testProfileFalseAndStatsGroupsAreAccepted() throws Exception {
        seeded();
        final Response plain = send("POST", "/alpha/_search", "{\"query\":{\"match\":{\"msg\":\"hello\"}},\"size\":1}");
        final Response labelled = send(
            "POST",
            "/alpha/_search",
            "{\"query\":{\"match\":{\"msg\":\"hello\"}},\"size\":1,\"profile\":false,\"stats\":[\"a\",\"b\"]}"
        );
        assertEquals(labelled.body(), 200, labelled.status());
        assertEquals(total(parse(plain.body())), total(parse(labelled.body())));
    }

    private Map<String, Object> search(String body) throws Exception {
        final Response response = send("POST", "/alpha/_search", body);
        assertEquals(response.body(), 200, response.status());
        return parse(response.body());
    }

    private static Map<String, Object> parse(String body) {
        return XContentHelper.convertToMap(new BytesArray(body), false, XContentType.JSON).v2();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> hits(Map<String, Object> answer) {
        return (List<Map<String, Object>>) ((Map<String, Object>) answer.get("hits")).get("hits");
    }

    private static List<String> ids(List<Map<String, Object>> hits) {
        final List<String> ids = new ArrayList<>();
        for (Map<String, Object> hit : hits) {
            ids.add((String) hit.get("_id"));
        }
        return ids;
    }

    private static int total(Map<String, Object> answer) {
        return ((Number) ((Map<?, ?>) ((Map<?, ?>) answer.get("hits")).get("total")).get("value")).intValue();
    }

    private record Response(int status, String body) {
    }

    private Response send(String method, String path, String body) throws Exception {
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
