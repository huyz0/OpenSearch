/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.tasks;

import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.reindex.BulkByScrollTask;

/**
 * How far a running by-query walk has got, counted per document by the one thread that walks it and read by any caller of
 * {@code GET /_tasks/{id}}.
 *
 * <p>{@code total} is the documents visited so far, not core's count known at the start: the walk does not count its
 * matches before it begins, which would cost a search of every shard. A reader can see the counts of one document apart,
 * as core's reader can. Retries and throttling are always zero: the walk does neither.
 */
public final class TaskProgress {

    private volatile long visited;
    private volatile long deleted;
    private volatile long conflicts;
    private volatile int batches;

    /** Counts a page read. */
    public void batch() {
        batches++;
    }

    /** Counts a document removed. */
    public void deleted() {
        deleted++;
        visited++;
    }

    /** Counts a document left alone: it changed, or was already gone, after its page was read. */
    public void conflict() {
        conflicts++;
        visited++;
    }

    /** Counts a document visited and neither removed nor in conflict. */
    public void noop() {
        visited++;
    }

    /**
     * The counts so far, in core's shape.
     *
     * @param cancelled whether a caller asked the task to stop
     * @return the status
     */
    public BulkByScrollTask.Status status(boolean cancelled) {
        // Visited first: each count it covers was written before it.
        final long total = visited;
        return new BulkByScrollTask.Status(
            null,
            total,
            0L,
            0L,
            deleted,
            batches,
            conflicts,
            0L,
            0L,
            0L,
            TimeValue.ZERO,
            Float.POSITIVE_INFINITY,
            cancelled ? "by user request" : null,
            TimeValue.ZERO
        );
    }
}
