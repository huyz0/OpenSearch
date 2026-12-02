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

/** Tells a peer that something it reads on a timer changed: a topic, and nothing else. */
public final class MetaChangeRequest extends TransportRequest {

    /** The transport action name, the Rust build's. */
    public static final String ACTION = "internal:serverless/meta/changed";

    private final String topic;

    /**
     * Creates a request.
     *
     * @param topic what changed
     */
    public MetaChangeRequest(String topic) {
        this.topic = topic;
    }

    /**
     * Reads a request off the wire.
     *
     * @param in the stream
     * @throws IOException if reading fails or the topic is empty or too long
     */
    public MetaChangeRequest(StreamInput in) throws IOException {
        super(in);
        this.topic = in.readString();
        if (MetaChangeHints.validTopic(topic) == false) {
            throw new IOException("a change hint's topic must be 1 to " + MetaChangeHints.MAX_TOPIC_BYTES + " bytes");
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(topic);
    }

    /** @return what changed */
    public String topic() {
        return topic;
    }
}
