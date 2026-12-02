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
import org.opensearch.transport.TransportRequest;

import java.io.IOException;

/** A node that has joined, naming itself to a peer: its node id and the incarnation a restart changes. */
public final class LeaseAnnounceRequest extends TransportRequest {

    /** The transport action name, the Rust build's. */
    public static final String ACTION = "internal:serverless/lease/announce";

    private final String nodeId;
    private final String ephemeralId;

    /**
     * Creates a request.
     *
     * @param nodeId the joiner's node id
     * @param ephemeralId the joiner's ephemeral id
     */
    public LeaseAnnounceRequest(String nodeId, String ephemeralId) {
        this.nodeId = nodeId;
        this.ephemeralId = ephemeralId;
    }

    /**
     * Reads a request off the wire.
     *
     * @param in the stream
     * @throws IOException if reading fails
     */
    public LeaseAnnounceRequest(StreamInput in) throws IOException {
        super(in);
        this.nodeId = in.readString();
        this.ephemeralId = in.readString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(nodeId);
        out.writeString(ephemeralId);
    }

    /** @return the joiner's node id */
    public String nodeId() {
        return nodeId;
    }

    /** @return the joiner's ephemeral id */
    public String ephemeralId() {
        return ephemeralId;
    }
}
