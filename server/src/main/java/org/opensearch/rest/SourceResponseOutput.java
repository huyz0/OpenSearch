/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.rest;

import org.opensearch.common.io.stream.BytesStreamOutput;
import org.opensearch.common.xcontent.json.JsonXContentGenerator;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.bytes.CompositeBytesReference;
import org.opensearch.core.common.io.stream.BytesStream;

import java.io.IOException;
import java.util.ArrayList;

/** Writes framing to channel pages and interleaves owned source slices when the builder closes. */
final class SourceResponseOutput extends BytesStream implements JsonXContentGenerator.RawFieldOutput {
    private record Part(int position, BytesReference source) {}

    private final BytesStreamOutput output;
    private ArrayList<Part> parts;
    private int retained;

    SourceResponseOutput(BytesStreamOutput output) {
        this.output = output;
    }

    @Override
    public boolean canAppend(int length) {
        // Bound the number of components for a single response. Later fields take the ordinary copy path.
        return length >= 1024 && (parts == null || parts.size() < 256);
    }

    @Override
    public void appendRaw(BytesReference value) {
        if (parts == null) {
            parts = new ArrayList<>();
        }
        retained = Math.addExact(retained, value.length());
        parts.add(new Part(output.size(), value));
    }

    @Override
    public void writeByte(byte b) throws IOException {
        output.writeByte(b);
    }

    @Override
    public void writeBytes(byte[] b, int offset, int length) throws IOException {
        output.writeBytes(b, offset, length);
    }

    @Override
    public void flush() {
        output.flush();
    }

    @Override
    public void close() {
        // DefaultRestChannel releases the backing pages after the asynchronous write completes.
        flush();
    }

    @Override
    public void reset() {
        output.reset();
        parts = null;
        retained = 0;
    }

    @Override
    public BytesReference bytes() {
        BytesReference framing = output.bytes();
        if (parts == null) {
            return framing;
        }
        Math.addExact(framing.length(), retained);
        // Slice only now, after the final grow of the channel buffer.
        ArrayList<BytesReference> result = new ArrayList<>(2 * parts.size() + 1);
        int from = 0;
        for (Part part : parts) {
            if (part.position > from) {
                result.add(framing.slice(from, part.position - from));
            }
            result.add(part.source);
            from = part.position;
        }
        if (from < framing.length()) {
            result.add(framing.slice(from, framing.length() - from));
        }
        return CompositeBytesReference.of(result.toArray(BytesReference[]::new));
    }
}
