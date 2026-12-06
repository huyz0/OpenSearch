/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.serverless.testkit;

import org.opensearch.common.settings.Settings;
import org.opensearch.serverless.cluster.IndexDescriptor;
import org.opensearch.serverless.ops.DocumentRouting;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.util.List;

/** Routes an ordinary index described by Rust through the Java shell. */
public class SharedRoutingShardsTests extends OpenSearchTestCase {

    public void testJavaRoutesAStockScaleDescriptorFromRust() throws IOException {
        final String rustDescriptor = """
            {"name":"compat-ltr-parity","uuid":"shared","number_of_shards":3,"settings":{
            "index.number_of_routing_shards":768,"index.serverless.routing.shards":768}}
            """;
        final IndexDescriptor descriptor = read(rustDescriptor);
        assertEquals(768, descriptor.routingMetadata().getRoutingNumShards());
        final int[] primary = { 1, 2, 1, 1, 1, 0 };
        for (int id = 0; id < primary.length; id++) {
            final String key = Integer.toString(id);
            assertEquals(primary[id], DocumentRouting.shardFor(descriptor, key));
            assertEquals(List.of(primary[id]), List.copyOf(DocumentRouting.shardsForSearch(descriptor, List.of(key))));
        }
        final IndexDescriptor saved = IndexDescriptor.fromStream(descriptor.toBytes().streamInput());
        assertEquals(768, saved.routingMetadata().getRoutingNumShards());
    }

    public void testLegacyJavaDescriptorsKeepTheirPlacement() throws IOException {
        final IndexDescriptor implicit = new IndexDescriptor("legacy", "shared", 3, null, Settings.EMPTY);
        final String legacyDescriptor = """
            {"name":"legacy","uuid":"shared","number_of_shards":3,"settings":{"index.number_of_routing_shards":768}}
            """;
        final IndexDescriptor explicit = read(legacyDescriptor);
        assertEquals(3, explicit.routingMetadata().getRoutingNumShards());
        for (int id = 0; id < 6; id++) {
            final String key = Integer.toString(id);
            assertEquals(DocumentRouting.shardFor(implicit, key), DocumentRouting.shardFor(explicit, key));
        }
    }

    private static IndexDescriptor read(String descriptor) throws IOException {
        try (var in = new org.opensearch.core.common.bytes.BytesArray(descriptor).streamInput()) {
            return IndexDescriptor.fromStream(in);
        }
    }
}
