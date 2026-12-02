/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.rest;

import org.opensearch.common.CheckedSupplier;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.serverless.tasks.BackgroundTasks;
import org.opensearch.serverless.tasks.TaskAnswers;
import org.opensearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * Waits for a task to end, for {@code GET /_tasks/{id}?wait_for_completion=true}, by reading it again on a schedule: every
 * 100 ms at first, doubling to once a second, until it has ended, it is gone, or the wait is over.
 *
 * <p>The same read a caller makes without waiting, here or relayed to the node the id names, so nothing new crosses the
 * wire and no thread is held between reads. A wait answers at most a second after the task ends, holds one of the node's
 * {@link BackgroundTasks#MAX_WAITERS} slots while it waits, and lasts at most {@code serverless.tasks.wait.max}.
 */
final class TaskWait {

    static final long FIRST_DELAY_MILLIS = 100;
    static final long LONGEST_DELAY_MILLIS = 1_000;

    private final ThreadPool threadPool;
    private final BackgroundTasks slots;
    private final String taskId;
    private final CheckedSupplier<TaskAnswers.Answer, Exception> read;
    private final LongSupplier nanos;
    private final long deadline;
    private final ActionListener<TaskAnswers.Answer> done;
    private final AtomicBoolean answered = new AtomicBoolean();

    private TaskWait(
        ThreadPool threadPool,
        BackgroundTasks slots,
        String taskId,
        CheckedSupplier<TaskAnswers.Answer, Exception> read,
        LongSupplier nanos,
        long deadline,
        ActionListener<TaskAnswers.Answer> done
    ) {
        this.threadPool = threadPool;
        this.slots = slots;
        this.taskId = taskId;
        this.read = read;
        this.nanos = nanos;
        this.deadline = deadline;
        this.done = done;
    }

    /**
     * Starts a wait, or answers a 429 when the node's waiting slots are all taken.
     *
     * @param threadPool where reads run, on the generic pool
     * @param slots the node's tasks, which count its waiters
     * @param taskId the id waited for, for the timeout's reason
     * @param read one read of the task, as a caller not waiting would get it
     * @param timeout how long to wait, already clamped
     * @param done told the answer once
     */
    static void start(
        ThreadPool threadPool,
        BackgroundTasks slots,
        String taskId,
        CheckedSupplier<TaskAnswers.Answer, Exception> read,
        TimeValue timeout,
        ActionListener<TaskAnswers.Answer> done
    ) {
        if (slots.tryWait() == false) {
            try {
                done.onResponse(
                    TaskAnswers.error(
                        RestStatus.TOO_MANY_REQUESTS,
                        "too_many_waiters",
                        "this node already has "
                            + BackgroundTasks.MAX_WAITERS
                            + " callers waiting for tasks; read the task without "
                            + "wait_for_completion, or wait later"
                    )
                );
            } catch (IOException e) {
                done.onFailure(e);
            }
            return;
        }
        final LongSupplier clock = System::nanoTime;
        new TaskWait(threadPool, slots, taskId, read, clock, clock.getAsLong() + timeout.nanos(), done).poll(FIRST_DELAY_MILLIS);
    }

    /** Reads the task once and answers, or schedules the next read after {@code delayMillis}. Runs on the generic pool. */
    private void poll(long delayMillis) {
        final TaskAnswers.Answer answer;
        try {
            answer = read.get();
        } catch (Exception e) {
            finish(null, e);
            return;
        }
        final long left = deadline - nanos.getAsLong();
        if (answer.status() == RestStatus.OK) {
            final boolean ended;
            try {
                ended = completed(answer);
            } catch (IOException e) {
                finish(null, e);
                return;
            }
            if (ended) {
                finish(answer, null);
                return;
            }
        } else if (answer.status() != RestStatus.SERVICE_UNAVAILABLE) {
            // Gone, refused or malformed: waiting will not change it. A node that did not answer may yet.
            finish(answer, null);
            return;
        }
        if (left <= 0) {
            if (answer.status() == RestStatus.OK) {
                try {
                    finish(
                        TaskAnswers.error(
                            RestStatus.GATEWAY_TIMEOUT,
                            "timeout_exception",
                            "Timed out waiting for completion of [" + taskId + "]"
                        ),
                        null
                    );
                } catch (IOException e) {
                    finish(null, e);
                }
            } else {
                finish(answer, null);
            }
            return;
        }
        final long wait = Math.min(delayMillis, Math.max(1L, java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(left)));
        try {
            threadPool.schedule(
                () -> poll(Math.min(delayMillis * 2, LONGEST_DELAY_MILLIS)),
                TimeValue.timeValueMillis(wait),
                ThreadPool.Names.GENERIC
            );
        } catch (RuntimeException e) {
            // The pool is shutting down: the wait ends with it.
            finish(null, e);
        }
    }

    private void finish(TaskAnswers.Answer answer, Exception failure) {
        if (answered.compareAndSet(false, true) == false) {
            return;
        }
        slots.endWait();
        if (failure != null) {
            done.onFailure(failure);
        } else {
            done.onResponse(answer);
        }
    }

    /** Whether a read's answer says the task ended: its top-level {@code completed} field, the others skipped unread. */
    static boolean completed(TaskAnswers.Answer answer) throws IOException {
        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, answer.body().streamInput())
        ) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                return false;
            }
            for (XContentParser.Token token = parser.nextToken(); token == XContentParser.Token.FIELD_NAME; token = parser.nextToken()) {
                final String field = parser.currentName();
                parser.nextToken();
                if ("completed".equals(field)) {
                    return parser.currentToken() == XContentParser.Token.VALUE_BOOLEAN && parser.booleanValue();
                }
                parser.skipChildren();
            }
            return false;
        }
    }
}
