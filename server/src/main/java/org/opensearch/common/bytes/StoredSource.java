/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.common.bytes;

import org.apache.lucene.util.BytesRef;
import org.opensearch.core.common.bytes.AbstractBytesReference;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.StreamInput;

/**
 * Stored JSON backed by a heap array that its producer has permanently retired from reuse.
 * Never wrap a pooled array, a borrowed input or a native view here.
 *
 * @opensearch.internal
 */
public final class StoredSource extends AbstractBytesReference {
    private final BytesArray bytes;

    public StoredSource(BytesRef value) {
        bytes = new BytesArray(value);
    }

    @Override
    public byte get(int index) {
        return bytes.get(index);
    }

    @Override
    public int length() {
        return bytes.length();
    }

    @Override
    public BytesReference slice(int from, int length) {
        return bytes.slice(from, length);
    }

    @Override
    public long ramBytesUsed() {
        return bytes.ramBytesUsed();
    }

    @Override
    public BytesRef toBytesRef() {
        return bytes.toBytesRef();
    }

    @Override
    public StreamInput streamInput() {
        return bytes.streamInput();
    }
}
