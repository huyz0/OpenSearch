/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.transport.netty4;

import org.opensearch.core.common.bytes.DirectResponseBytes;
import org.opensearch.test.OpenSearchTestCase;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;

import io.netty.buffer.ByteBuf;

public class DirectResponseBytesTests extends OpenSearchTestCase {
    public void testComponentsAndTransportLifetime() {
        ByteBuffer source = ByteBuffer.allocateDirect(8);
        source.putLong(0, 42L);
        AtomicInteger refs = new AtomicInteger();
        DirectResponseBytes body = new DirectResponseBytes(new ByteBuffer[] { source.slice(0, 4), source.slice(4, 4) }) {
            @Override
            public void retainTransport() {
                refs.incrementAndGet();
            }

            @Override
            public void releaseTransport() {
                refs.decrementAndGet();
            }
        };
        ByteBuf buf = Netty4Utils.toByteBuf(body);
        try {
            assertTrue(buf.isDirect());
            assertEquals(2, buf.nioBufferCount());
            assertEquals(1, refs.get());
            assertEquals(42L, buf.getLong(0));
            // Mutate the fixture only to prove that Netty is looking at the same allocation.
            source.putLong(0, 77L);
            assertEquals(77L, buf.getLong(0));
            assertEquals(77, body.toBytesRef().bytes[7]);
            ByteBuf held = buf.retainedSlice();
            assertFalse(held.release());
            assertEquals(1, refs.get());
        } finally {
            buf.release();
        }
        assertEquals(0, refs.get());
    }
}
