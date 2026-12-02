/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.transport;

import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.transport.TransportResponse;

import java.io.IOException;

/** A peer's answer to a change hint: whether it knows the topic and will read it. */
public final class MetaChangeResponse extends TransportResponse {

    private final boolean known;

    /**
     * Creates a response.
     *
     * @param known whether the peer knows the topic and will read it
     */
    public MetaChangeResponse(boolean known) {
        this.known = known;
    }

    /**
     * Reads a response off the wire.
     *
     * @param in the stream
     * @throws IOException if reading fails
     */
    public MetaChangeResponse(StreamInput in) throws IOException {
        this.known = in.readBoolean();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeBoolean(known);
    }

    /** @return whether the peer knows the topic and will read it */
    public boolean known() {
        return known;
    }
}
