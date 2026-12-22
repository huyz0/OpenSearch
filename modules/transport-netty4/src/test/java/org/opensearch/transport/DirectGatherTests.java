/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.transport;

import org.opensearch.test.OpenSearchTestCase;

import java.nio.ByteBuffer;

public class DirectGatherTests extends OpenSearchTestCase {
    public void testHeaderAndPayload() {
        ByteBuffer header = ByteBuffer.allocate(200);
        ByteBuffer payload = ByteBuffer.allocateDirect(65536).asReadOnlyBuffer();
        ByteBuffer[] buffers = { header, payload, ByteBuffer.allocate(4096) };
        assertTrue(CopyBytesSocketChannel.canGatherDirect(buffers, 2));
        assertFalse(CopyBytesSocketChannel.canGatherDirect(buffers, 1));
        assertFalse(CopyBytesSocketChannel.canGatherDirect(buffers, 3));
        payload.position(65000);
        assertFalse(CopyBytesSocketChannel.canGatherDirect(buffers, 2));
        assertEquals(65000, payload.position());
        assertEquals(0, header.position());
    }
}
