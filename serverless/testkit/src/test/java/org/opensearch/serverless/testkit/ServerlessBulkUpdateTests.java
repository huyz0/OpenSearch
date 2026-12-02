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
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** {@code update} items in {@code _bulk}: each served as the update API serves one, its outcome in its own item. */
public class ServerlessBulkUpdateTests extends OpenSearchTestCase {

    private static final long TTL = 30_000L;
    private static final String MAPPING = "{\"properties\":{\"msg\":{\"type\":\"keyword\"},\"n\":{\"type\":\"long\"}}}";

    private ServerlessNode node;
    private CountingBlobStore store;

    private Settings nodeSettings() {
        return Settings.builder()
            .put("node.name", "bulk-update")
            .put("cluster.name", "serverless-bulk-update")
            .put("path.home", createTempDir())
            .put("network.host", "127.0.0.1")
            .put("http.port", "0")
            .put("transport.port", "0")
            .put("serverless.roles", "ingest")
            .build();
    }

    private ServerlessNode started() throws Exception {
        final AtomicLong clock = new AtomicLong(1_000L);
        final MetadataPlane plane = new MetadataPlane(
            store = new CountingBlobStore(new FsBlobStore(1024, createTempDir(), false)),
            BlobPath.cleanPath(),
            clock::get,
            TTL
        );
        plane.createIndex(new IndexDescriptor("alpha", "uuid-alpha-00000000", 2, MAPPING, null));
        final ServerlessNode serving = new ServerlessNode(nodeSettings());
        serving.startup().start();
        serving.setMetadataPlane(plane);
        final BackgroundReconciler loop = new BackgroundReconciler(serving, plane);
        loop.want("alpha", 0);
        loop.want("alpha", 1);
        loop.tick(clock.get());
        return serving;
    }

    @Override
    public void tearDown() throws Exception {
        if (node != null) {
            node.close();
        }
        super.tearDown();
    }

    public void testADocMergeUpdatesTheDocumentAndANoopSaysSo() throws Exception {
        node = started();
        bulk("{\"index\":{\"_id\":\"a\"}}\n{\"msg\":\"one\",\"n\":1}\n");
        final List<Map<String, Object>> items = bulk(
            "{\"update\":{\"_id\":\"a\"}}\n{\"doc\":{\"n\":2}}\n" + "{\"update\":{\"_id\":\"a\"}}\n{\"doc\":{\"n\":2}}\n"
        );
        assertEquals(items.toString(), "updated", item(items, 0).get("result"));
        assertEquals(200, item(items, 0).get("status"));
        assertEquals("a second update of the same document reads what the first wrote", "noop", item(items, 1).get("result"));
        final String doc = send("GET", "/alpha/_doc/a", null).body();
        assertTrue(doc, doc.contains("\"n\":2"));
        assertTrue("the merge keeps the fields it did not name: " + doc, doc.contains("\"msg\":\"one\""));
    }

    public void testAMissingDocumentIs404AndAnUpsertCreatesIt() throws Exception {
        node = started();
        final List<Map<String, Object>> items = bulk(
            "{\"update\":{\"_id\":\"missing\"}}\n{\"doc\":{\"n\":1}}\n"
                + "{\"update\":{\"_id\":\"up\"}}\n{\"doc\":{\"n\":1},\"upsert\":{\"n\":5}}\n"
                + "{\"update\":{\"_id\":\"dau\"}}\n{\"doc\":{\"n\":7},\"doc_as_upsert\":true}\n"
        );
        assertEquals(items.toString(), 404, item(items, 0).get("status"));
        assertEquals("document_missing_exception", ((Map<?, ?>) item(items, 0).get("error")).get("type"));
        assertEquals("created", item(items, 1).get("result"));
        assertEquals(201, item(items, 1).get("status"));
        assertEquals("created", item(items, 2).get("result"));
        assertTrue(send("GET", "/alpha/_doc/up", null).body().contains("\"n\":5"));
        assertTrue(send("GET", "/alpha/_doc/dau", null).body().contains("\"n\":7"));
    }

    public void testAnUpdateReadsWhatAnEarlierItemOfTheBatchWrote() throws Exception {
        node = started();
        final List<Map<String, Object>> items = bulk(
            "{\"index\":{\"_id\":\"same\"}}\n{\"msg\":\"one\",\"n\":1}\n"
                + "{\"update\":{\"_id\":\"same\"}}\n{\"doc\":{\"n\":2}}\n"
                + "{\"delete\":{\"_id\":\"gone\"}}\n"
                + "{\"update\":{\"_id\":\"gone\"}}\n{\"doc\":{\"n\":3},\"doc_as_upsert\":true}\n"
        );
        assertEquals(items.toString(), 201, item(items, 0).get("status"));
        assertEquals("updated", item(items, 1).get("result"));
        assertEquals("created", item(items, 3).get("result"));
        final String doc = send("GET", "/alpha/_doc/same", null).body();
        assertTrue(doc, doc.contains("\"n\":2") && doc.contains("\"msg\":\"one\""));
        assertTrue(send("GET", "/alpha/_doc/gone", null).body().contains("\"n\":3"));
    }

    public void testUpdatesOfOneDocumentPastTheRoundLimitAreRefusedToBeSentAgain() throws Exception {
        node = started();
        final StringBuilder body = new StringBuilder("{\"index\":{\"_id\":\"hot\"}}\n{\"n\":0}\n");
        for (int i = 1; i <= 8; i++) {
            body.append("{\"update\":{\"_id\":\"hot\"}}\n{\"doc\":{\"n\":").append(i).append("}}\n");
        }
        final List<Map<String, Object>> items = bulk(body.toString());
        for (int i = 1; i < 8; i++) {
            assertEquals(items.toString(), "updated", item(items, i).get("result"));
        }
        assertEquals(429, item(items, 8).get("status"));
        assertEquals("too_many_updates_of_one_document", ((Map<?, ?>) item(items, 8).get("error")).get("type"));
        assertTrue(send("GET", "/alpha/_doc/hot", null).body().contains("\"n\":7"));
    }

    public void testAScriptEditsDeletesOrLeavesTheDocument() throws Exception {
        node = started();
        bulk("{\"index\":{\"_id\":\"s1\"}}\n{\"n\":1}\n{\"index\":{\"_id\":\"s2\"}}\n{\"n\":1}\n{\"index\":{\"_id\":\"s3\"}}\n{\"n\":1}\n");
        final List<Map<String, Object>> items = bulk(
            "{\"update\":{\"_id\":\"s1\"}}\n{\"script\":{\"source\":\"ctx._source.n += 1\"}}\n"
                + "{\"update\":{\"_id\":\"s2\"}}\n{\"script\":{\"source\":\"ctx.op = 'delete'\"}}\n"
                + "{\"update\":{\"_id\":\"s3\"}}\n{\"script\":{\"source\":\"ctx.op = 'none'\"}}\n"
        );
        assertEquals(items.toString(), "updated", item(items, 0).get("result"));
        assertEquals("deleted", item(items, 1).get("result"));
        assertEquals("noop", item(items, 2).get("result"));
        assertTrue(send("GET", "/alpha/_doc/s1", null).body().contains("\"n\":2"));
        assertEquals(404, send("GET", "/alpha/_doc/s2", null).status());
    }

    public void testAStaleSequenceNumberIsAConflict() throws Exception {
        node = started();
        final List<Map<String, Object>> first = bulk("{\"index\":{\"_id\":\"c\"}}\n{\"n\":1}\n");
        final long seqNo = ((Number) item(first, 0).get("_seq_no")).longValue();
        final long term = ((Number) item(first, 0).get("_primary_term")).longValue();
        bulk("{\"update\":{\"_id\":\"c\"}}\n{\"doc\":{\"n\":2}}\n");
        final List<Map<String, Object>> items = bulk(
            "{\"update\":{\"_id\":\"c\",\"if_seq_no\":" + seqNo + ",\"if_primary_term\":" + term + "}}\n{\"doc\":{\"n\":3}}\n"
        );
        assertEquals(items.toString(), 409, item(items, 0).get("status"));
        assertTrue(send("GET", "/alpha/_doc/c", null).body().contains("\"n\":2"));
    }

    public void testABadBodyFailsItsItemAndTheRestLand() throws Exception {
        node = started();
        final List<Map<String, Object>> items = bulk(
            "{\"update\":{\"_id\":\"bad\"}}\n{\"frobnicate\":1}\n"
                + "{\"update\":{\"_id\":\"neg\",\"retry_on_conflict\":-1}}\n{\"doc\":{\"n\":1}}\n"
                + "{\"update\":{\"_id\":\"src\",\"_source\":true}}\n{\"doc\":{\"n\":1},\"doc_as_upsert\":true}\n"
                + "{\"update\":{\"_id\":\"fields\",\"_source\":\"n\"}}\n{\"doc\":{\"n\":1},\"doc_as_upsert\":true}\n"
                + "{\"index\":{\"_id\":\"ok\"}}\n{\"n\":1}\n"
        );
        assertEquals(items.toString(), 400, item(items, 0).get("status"));
        assertEquals(400, item(items, 1).get("status"));
        assertEquals(501, item(items, 2).get("status"));
        assertEquals("a field list asks for the source too", 501, item(items, 3).get("status"));
        assertEquals(201, item(items, 4).get("status"));
    }

    public void testUpdatesOfManyDocumentsAcrossShardsAllLand() throws Exception {
        node = started();
        final StringBuilder seed = new StringBuilder();
        final StringBuilder updates = new StringBuilder();
        final int documents = 40;
        for (int i = 0; i < documents; i++) {
            seed.append("{\"index\":{\"_id\":\"d").append(i).append("\"}}\n{\"n\":0}\n");
            updates.append("{\"update\":{\"_id\":\"d").append(i).append("\",\"retry_on_conflict\":2}}\n{\"doc\":{\"n\":9}}\n");
        }
        bulk(seed.toString());
        store.reset();
        final List<Map<String, Object>> items = bulk(updates.toString());
        assertEquals("the updates are written with their batch, in one append: " + store.breakdown(), 1L, store.blobWrites());
        for (int i = 0; i < documents; i++) {
            assertEquals(items.toString(), "updated", item(items, i).get("result"));
        }
        final String count = send("GET", "/alpha/_count?q=n:9", null).body();
        assertTrue(count, count.contains("\"count\":" + documents));
    }

    private static Map<?, ?> item(List<Map<String, Object>> items, int i) {
        return (Map<?, ?>) items.get(i).values().iterator().next();
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> bulk(String body) throws Exception {
        final Response response = send("POST", "/alpha/_bulk?refresh=true", body);
        assertEquals(response.body(), 200, response.status());
        final Map<String, Object> parsed = XContentHelper.convertToMap(new BytesArray(response.body()), false, XContentType.JSON).v2();
        return (List<Map<String, Object>>) parsed.get("items");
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
