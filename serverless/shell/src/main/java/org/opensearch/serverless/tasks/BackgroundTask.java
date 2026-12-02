/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.tasks;

import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;

/** One background task: what it runs, whether a caller cancelled it, and, once it ended, its answer or its error. */
public final class BackgroundTask {

    private final String node;
    private final long id;
    private final String action;
    private final String description;
    private final long startMillis;
    private final long startNanos;
    private volatile boolean cancelled;
    private volatile boolean completed;
    private volatile long endNanos;
    private volatile BytesReference response;
    private volatile BytesReference error;
    private volatile java.util.function.Supplier<? extends org.opensearch.core.xcontent.ToXContentObject> status;

    BackgroundTask(String node, long id, String action, String description, long startMillis, long startNanos) {
        this.node = node;
        this.id = id;
        this.action = action;
        this.description = description;
        this.startMillis = startMillis;
        this.startNanos = startNanos;
    }

    /** {@return the task's id as a caller names it, {@code node:number}} */
    public String taskId() {
        return node + ":" + id;
    }

    long number() {
        return id;
    }

    /** {@return the action it runs} */
    public String action() {
        return action;
    }

    /** {@return whether a caller asked it to stop; the work checks between pages} */
    public boolean isCancelled() {
        return cancelled;
    }

    void cancel() {
        cancelled = true;
    }

    /**
     * Gives the task a status, which a read of it shows: its progress while it runs, its answer's counts once it ends.
     *
     * @param status supplies the status at the moment it is read
     */
    public void statusFrom(java.util.function.Supplier<? extends org.opensearch.core.xcontent.ToXContentObject> status) {
        this.status = status;
    }

    /** {@return whether it ended, with an answer or an error} */
    public boolean isCompleted() {
        return completed;
    }

    long endNanos() {
        return endNanos;
    }

    void complete(BytesReference answer, BytesReference failure, long nanos) {
        this.response = answer;
        this.error = failure;
        this.endNanos = nanos;
        this.completed = true;
    }

    /**
     * Writes the task's {@code task} object as core's task API does.
     *
     * @param builder the builder
     * @param nowNanos the node's clock now, for the running time of a task still running
     * @throws IOException if the builder fails
     */
    public void describe(XContentBuilder builder, long nowNanos) throws IOException {
        describe(builder, nowNanos, false);
    }

    /**
     * Writes the task object, with its status when asked: a read of one task and a detailed listing show it, a plain listing
     * and a cancel leave it out, as core's do.
     *
     * @param builder the builder
     * @param nowNanos the node's clock now
     * @param withStatus whether to write the status, when the task has one
     * @throws IOException if the builder fails
     */
    public void describe(XContentBuilder builder, long nowNanos, boolean withStatus) throws IOException {
        builder.startObject();
        builder.field("node", node);
        builder.field("id", id);
        builder.field("type", "transport");
        builder.field("action", action);
        builder.field("description", description);
        builder.field("start_time_in_millis", startMillis);
        builder.field("running_time_in_nanos", (completed ? endNanos : nowNanos) - startNanos);
        builder.field("cancellable", true);
        builder.field("cancelled", cancelled);
        final java.util.function.Supplier<? extends org.opensearch.core.xcontent.ToXContentObject> current = status;
        if (withStatus && current != null) {
            builder.field("status");
            current.get().toXContent(builder, org.opensearch.core.xcontent.ToXContent.EMPTY_PARAMS);
        }
        builder.endObject();
    }

    /**
     * Writes {@code GET /_tasks/{id}}'s answer: whether it ended, the task, and its answer or error once it did.
     *
     * @param builder the builder
     * @param nowNanos the node's clock now
     * @throws IOException if the builder fails
     */
    public void render(XContentBuilder builder, long nowNanos) throws IOException {
        // Read once, so a task that ends while this is written is rendered whole, before or after.
        final boolean done = completed;
        final BytesReference answer = response;
        final BytesReference failure = error;
        builder.startObject();
        builder.field("completed", done);
        builder.field("task");
        describe(builder, nowNanos, true);
        if (done && failure != null) {
            builder.rawField("error", failure.streamInput(), org.opensearch.common.xcontent.XContentType.JSON);
        } else if (done && answer != null) {
            builder.rawField("response", answer.streamInput(), org.opensearch.common.xcontent.XContentType.JSON);
        }
        builder.endObject();
    }
}
