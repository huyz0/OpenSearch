/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.ops;

import org.opensearch.serverless.shard.Read;

/**
 * What an update decided against the document it read: nothing to write, or one write conditional on that read.
 *
 * @param result what the write answers: {@code created}, {@code updated} or {@code deleted}; {@code noop} for none
 * @param read the read the decision was made on, and which copy answered it
 * @param source the document to write, or null for a deletion or a noop
 * @param deletion whether the write is a deletion
 * @param ifSeqNo the sequence number the document must still be at, or unassigned for a create
 * @param ifPrimaryTerm the primary term the document must still be at
 * @param requireAbsent whether the write is a create, refused if the document now exists
 */
public record UpdateDecision(String result, Read read, String source, boolean deletion, long ifSeqNo, long ifPrimaryTerm,
    boolean requireAbsent) {

    static UpdateDecision noop(Read read) {
        return new UpdateDecision("noop", read, null, false, org.opensearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO, 0L, false);
    }

    /**
     * Whether anything is written.
     *
     * @return false for a noop
     */
    public boolean writes() {
        return "noop".equals(result) == false;
    }
}
