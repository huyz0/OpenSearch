/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.core.common.bytes;

import org.apache.lucene.util.BytesRef;

import java.nio.ByteBuffer;

/**
 * Response with independently retained direct components. Non-NIO consumers
 * materialize on demand. The producer owns one reference until HTTP completion.
 *
 * @opensearch.internal
 */
public abstract class DirectResponseBytes extends AbstractBytesReference {
    private final ByteBuffer[] buffers;
    private final int length;

    protected DirectResponseBytes(ByteBuffer[] buffers) {
        this.buffers = new ByteBuffer[buffers.length];
        int size = 0;
        for (int i = 0; i < buffers.length; i++) {
            if (buffers[i].isDirect() == false || buffers[i].remaining() == 0) {
                throw new IllegalArgumentException("expected nonempty direct components");
            }
            this.buffers[i] = buffers[i].slice().asReadOnlyBuffer();
            size = Math.addExact(size, buffers[i].remaining());
        }
        length = size;
    }

    public abstract void retainTransport();

    public abstract void releaseTransport();

    public final int componentCount() {
        return buffers.length;
    }

    public final ByteBuffer component(int index) {
        return buffers[index].duplicate();
    }

    @Override
    public final int length() {
        return length;
    }

    @Override
    public final long ramBytesUsed() {
        return length;
    }

    @Override
    public final byte get(int index) {
        for (ByteBuffer b : buffers) {
            if (index < b.remaining()) {
                return b.get(index);
            }
            index -= b.remaining();
        }
        throw new IndexOutOfBoundsException();
    }

    @Override
    public final BytesRef toBytesRef() {
        byte[] copy = new byte[length];
        ByteBuffer result = ByteBuffer.wrap(copy);
        for (ByteBuffer b : buffers) {
            result.put(b.duplicate());
        }
        return new BytesRef(copy);
    }

    @Override
    public final BytesReference slice(int from, int size) {
        return new BytesArray(toBytesRef()).slice(from, size);
    }
}
