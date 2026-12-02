/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.snapshot;

import org.opensearch.common.settings.Settings;

/**
 * This node's background restores: how many run, how many failed, and the drain that stops them when the node stops.
 *
 * <p>A slot is taken before a restore's first write and given back when its copy ends, however it ends. A drain refuses new
 * ones and asks the running ones to stop between shards, then waits up to the grace for them to remove what they made.
 */
public final class BackgroundRestores {

    /** A restore refused because the node already runs its most. */
    static final class TooManyRestores extends Exception {
        TooManyRestores(int max) {
            super("this node already runs " + max + " background restores; wait for one to end, or restore with wait_for_completion=true");
        }
    }

    /** A restore refused, or stopped, because the node is stopping. */
    static final class Draining extends Exception {
        Draining() {
            super("this node is stopping and starts no background restore");
        }
    }

    /** A restore whose copy could not be handed to a thread; nothing it created is left. */
    static final class NotStarted extends Exception {
        NotStarted(Exception cause) {
            super("the restore could not be started: " + cause.getMessage(), cause);
        }
    }

    private final boolean enabled;
    private final int max;
    private final long graceMillis;
    private int running;
    private long failed;
    private volatile boolean draining;
    /** Run in the background thread before its first copy; a test holds the copy here. */
    private volatile org.opensearch.common.CheckedRunnable<Exception> beforeCopy = () -> {};

    /**
     * A node's restores, from its settings; a bad bound refuses the node's start.
     *
     * @param settings the node's settings
     */
    public BackgroundRestores(Settings settings) {
        this.enabled = SnapshotSettings.RESTORE_BACKGROUND.get(settings);
        this.max = SnapshotSettings.RESTORE_BACKGROUND_MAX.get(settings);
        this.graceMillis = SnapshotSettings.RESTORE_BACKGROUND_GRACE.get(settings).millis();
    }

    /** {@return whether a restore that does not wait runs in the background} */
    public boolean enabled() {
        return enabled;
    }

    /** {@return how many run now} */
    public synchronized int running() {
        return running;
    }

    /** {@return how many ended in a failure since the node started} */
    public synchronized long failed() {
        return failed;
    }

    /** {@return whether the node is stopping, which a running copy reads between shards} */
    public boolean draining() {
        return draining;
    }

    /**
     * Sets what a background thread runs before its first copy.
     *
     * @param hook the hook
     */
    public void beforeCopy(org.opensearch.common.CheckedRunnable<Exception> hook) {
        this.beforeCopy = hook;
    }

    void runBeforeCopy() throws Exception {
        beforeCopy.run();
    }

    /** Takes a slot, or refuses. */
    synchronized void take() throws TooManyRestores, Draining {
        if (draining) {
            throw new Draining();
        }
        if (running >= max) {
            throw new TooManyRestores(max);
        }
        running++;
    }

    /**
     * Gives a slot back.
     *
     * @param succeeded false counts a failure
     */
    synchronized void release(boolean succeeded) {
        running--;
        if (succeeded == false) {
            failed++;
        }
        notifyAll();
    }

    /** Refuses new restores, asks the running ones to stop, and waits up to the grace for them to end. */
    public void drain() {
        draining = true;
        final long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(graceMillis);
        synchronized (this) {
            long left;
            while (running > 0 && (left = deadline - System.nanoTime()) > 0) {
                try {
                    java.util.concurrent.TimeUnit.NANOSECONDS.timedWait(this, left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }
}
