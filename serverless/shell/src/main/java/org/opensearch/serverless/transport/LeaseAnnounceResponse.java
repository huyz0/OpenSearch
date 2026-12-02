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

/** A peer's answer to an announce: whether it read the joiner's lease because of it. */
public final class LeaseAnnounceResponse extends TransportResponse {

    private final boolean read;

    /**
     * Creates a response.
     *
     * @param read whether the peer read the joiner's lease because of the announce
     */
    public LeaseAnnounceResponse(boolean read) {
        this.read = read;
    }

    /**
     * Reads a response off the wire.
     *
     * @param in the stream
     * @throws IOException if reading fails
     */
    public LeaseAnnounceResponse(StreamInput in) throws IOException {
        this.read = in.readBoolean();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeBoolean(read);
    }

    /** @return whether the peer read the joiner's lease because of the announce */
    public boolean read() {
        return read;
    }
}
