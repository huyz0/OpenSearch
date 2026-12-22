/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.rest;

import org.apache.lucene.util.BytesRef;
import org.opensearch.common.bytes.StoredSource;
import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.ToXContent;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.nio.charset.StandardCharsets;
import java.util.Set;

public class SourceResponseOutputTests extends OpenSearchTestCase {
    public void testRetiredSourceSlicesAndFallbacks() throws Exception {
        String json = "{\"x\":\"" + "b".repeat(4096) + "\"}";
        byte[] data = ("pad" + json + "pad").getBytes(StandardCharsets.UTF_8);
        StoredSource source = new StoredSource(new BytesRef(data, 3, json.length()));
        SourceResponseOutput out = new SourceResponseOutput(new BytesStreamOutput());
        XContentBuilder builder = new XContentBuilder(MediaTypeRegistry.JSON.xContent(), out);
        builder.startObject();
        XContentHelper.writeRawField("a", source, builder, ToXContent.EMPTY_PARAMS);
        builder.field("b", "c".repeat(20000));
        XContentHelper.writeRawField("d", source, builder, ToXContent.EMPTY_PARAMS);
        builder.field("e", true).endObject();
        BytesReference result = BytesReference.bytes(builder);
        assertEquals("{\"a\":" + json + ",\"b\":\"" + "c".repeat(20000) + "\",\"d\":" + json + ",\"e\":true}", result.utf8ToString());
        int count = 0;
        var iterator = result.iterator();
        for (BytesRef part = iterator.next(); part != null; part = iterator.next()) {
            if (part.bytes == data && part.offset == 3 && part.length == json.length()) {
                count++;
            }
        }
        assertEquals(2, count);
        out.reset();
        assertEquals(0, out.bytes().length());
        for (boolean pretty : new boolean[] { false, true }) {
            Set<String> includes = pretty ? Set.of() : Set.of("a.x");
            builder = new XContentBuilder(MediaTypeRegistry.JSON.xContent(), out, includes, Set.of());
            if (pretty) {
                builder.prettyPrint();
            }
            builder.startObject();
            XContentHelper.writeRawField("a", source, builder, ToXContent.EMPTY_PARAMS);
            builder.field("e", true).endObject();
            result = BytesReference.bytes(builder);
            if (pretty) {
                assertTrue(result.utf8ToString().contains("\n"));
            } else {
                assertEquals("{\"a\":" + json + "}", result.utf8ToString());
            }
            iterator = result.iterator();
            for (BytesRef part = iterator.next(); part != null; part = iterator.next()) {
                assertNotSame(data, part.bytes);
            }
            out.reset();
        }
    }
}
