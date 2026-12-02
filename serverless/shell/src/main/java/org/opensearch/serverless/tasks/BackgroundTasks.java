/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.tasks;

import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * This node's background tasks, in memory: those running, and the newest that ended for an hour after, so a caller that
 * started one with {@code wait_for_completion=false} can read its answer or cancel it.
 *
 * <p>Bounded: {@link #MAX_RUNNING} at once, the {@link #MAX_FINISHED} newest that ended, each answer at most
 * {@link #MAX_ENTRY_BYTES}. Ids start from the node's start time, so a node started again never names a task with an id an
 * earlier one used. Nothing is written to the object store: a task's answer is lost when the node stops.
 */
public final class BackgroundTasks {

    /** The most tasks running at once; one more is refused. */
    public static final int MAX_RUNNING = 32;
    /** The most ended tasks kept for reading. */
    public static final int MAX_FINISHED = 128;
    /** The most bytes an ended task's answer keeps; a larger one keeps its counts and drops its failures. */
    public static final int MAX_ENTRY_BYTES = 64 * 1024;
    /** The most callers waiting at once for a task to end; one more is refused. */
    public static final int MAX_WAITERS = 64;
    /** How long an ended task stays readable. */
    public static final long TTL_NANOS = java.util.concurrent.TimeUnit.HOURS.toNanos(1);

    /** A task refused because {@link #MAX_RUNNING} already run. */
    public static final class TooManyTasks extends Exception {
        TooManyTasks() {
            super("this node already runs " + MAX_RUNNING + " background tasks; wait for one to end, or run this one in the request");
        }
    }

    private final String node;
    private final LongSupplier nanos;
    private final LongSupplier millis;
    private long next;
    /** Every task held, running or ended, oldest first. Guarded by itself. */
    private final Map<Long, BackgroundTask> tasks = new LinkedHashMap<>();
    private int running;
    private final java.util.concurrent.atomic.AtomicInteger waiters = new java.util.concurrent.atomic.AtomicInteger();

    /**
     * A node's tasks.
     *
     * @param node the node's id, which names its tasks
     * @param nanos the node's monotonic clock
     * @param millis the wall clock, for each task's start time and the first id
     */
    public BackgroundTasks(String node, LongSupplier nanos, LongSupplier millis) {
        this.node = node;
        this.nanos = nanos;
        this.millis = millis;
        this.next = millis.getAsLong();
    }

    /**
     * Starts a task: it counts as running until {@link #finish} or {@link #fail}.
     *
     * @param action the action it runs
     * @param description what it runs on, as the task API describes it
     * @return the task
     * @throws TooManyTasks if {@link #MAX_RUNNING} already run
     */
    public BackgroundTask start(String action, String description) throws TooManyTasks {
        synchronized (tasks) {
            expire();
            if (running >= MAX_RUNNING) {
                throw new TooManyTasks();
            }
            running++;
            final BackgroundTask task = new BackgroundTask(
                node,
                next++,
                action,
                truncate(description, 1024),
                millis.getAsLong(),
                nanos.getAsLong()
            );
            tasks.put(task.number(), task);
            return task;
        }
    }

    /**
     * Ends a task with its answer.
     *
     * @param task the task
     * @param answer its answer as JSON, an object
     * @param counts the same answer without its failures, kept when the full one is over {@link #MAX_ENTRY_BYTES}
     */
    public void finish(BackgroundTask task, BytesReference answer, java.util.function.Supplier<BytesReference> counts) {
        end(task, answer.length() <= MAX_ENTRY_BYTES ? answer : counts.get(), null);
    }

    /**
     * Ends a task with an error.
     *
     * @param task the task
     * @param error the error as JSON, an object; a longer one is cut to its type and the start of its reason
     */
    public void fail(BackgroundTask task, BytesReference error) {
        end(
            task,
            null,
            error.length() <= MAX_ENTRY_BYTES
                ? error
                : new BytesArray("{\"type\":\"task_failed\",\"reason\":\"the error was too long to keep\"}")
        );
    }

    private void end(BackgroundTask task, BytesReference answer, BytesReference error) {
        synchronized (tasks) {
            if (task.isCompleted()) {
                return;
            }
            task.complete(answer, error, nanos.getAsLong());
            running--;
            expire();
        }
    }

    /**
     * Forgets a task that never began its work, as if it had not been started: its request was refused instead.
     *
     * @param task the task
     */
    public void discard(BackgroundTask task) {
        synchronized (tasks) {
            if (tasks.remove(task.number()) != null && task.isCompleted() == false) {
                running--;
            }
        }
    }

    /**
     * The task a number names, running or ended.
     *
     * @param number the number after the node's id
     * @return the task, or empty if it never ran here, or ended too long ago
     */
    public Optional<BackgroundTask> get(long number) {
        synchronized (tasks) {
            expire();
            return Optional.ofNullable(tasks.get(number));
        }
    }

    /**
     * Asks a running task to stop.
     *
     * @param number the number after the node's id
     * @return the task, or empty if no running task has that number
     */
    public Optional<BackgroundTask> cancel(long number) {
        synchronized (tasks) {
            final BackgroundTask task = tasks.get(number);
            if (task == null || task.isCompleted()) {
                return Optional.empty();
            }
            task.cancel();
            return Optional.of(task);
        }
    }

    /** {@return the tasks running now, oldest first} */
    public List<BackgroundTask> running() {
        synchronized (tasks) {
            final List<BackgroundTask> out = new ArrayList<>();
            for (BackgroundTask task : tasks.values()) {
                if (task.isCompleted() == false) {
                    out.add(task);
                }
            }
            return out;
        }
    }

    /**
     * Takes a waiter's slot: a caller waiting for a task to end holds one until it answers.
     *
     * @return false if {@link #MAX_WAITERS} already wait
     */
    public boolean tryWait() {
        while (true) {
            final int now = waiters.get();
            if (now >= MAX_WAITERS) {
                return false;
            }
            if (waiters.compareAndSet(now, now + 1)) {
                return true;
            }
        }
    }

    /** Gives back a slot {@link #tryWait} took. */
    public void endWait() {
        waiters.decrementAndGet();
    }

    /** {@return how many callers wait now} */
    public int waiters() {
        return waiters.get();
    }

    /** {@return the node's id, which names its tasks} */
    public String node() {
        return node;
    }

    /** {@return the node's monotonic clock now} */
    public long nanos() {
        return nanos.getAsLong();
    }

    /** Drops ended tasks past their hour, then the oldest ended ones past {@link #MAX_FINISHED}. Called holding the map. */
    private void expire() {
        final long now = nanos.getAsLong();
        int finished = 0;
        for (BackgroundTask task : tasks.values()) {
            if (task.isCompleted()) {
                finished++;
            }
        }
        final Iterator<BackgroundTask> it = tasks.values().iterator();
        while (it.hasNext()) {
            final BackgroundTask task = it.next();
            if (task.isCompleted() && (finished > MAX_FINISHED || now - task.endNanos() > TTL_NANOS)) {
                it.remove();
                finished--;
            }
        }
    }

    private static String truncate(String text, int max) {
        return text == null || text.length() <= max ? text : text.substring(0, max);
    }
}
