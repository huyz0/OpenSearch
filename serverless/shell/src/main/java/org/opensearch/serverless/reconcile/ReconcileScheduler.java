/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.reconcile;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.serverless.logging.ServerlessLogMessage;
import org.opensearch.serverless.node.ReconcileSignals;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;

import java.io.Closeable;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * What makes a node run by itself.
 *
 * <p>Everything before this was callable and nothing was called. {@code tick()} and {@code heartbeat()}
 * existed and worked, and were invoked exclusively by tests — so a real deployment would have let its
 * leases lapse, published nothing, and never picked up a dead node's shards. That was not an unverified
 * claim; it was an absent mechanism.
 *
 * <p><b>Three drivers, not one timer.</b> Wrapping the whole tick in one fixed delay would have been a
 * smaller change and a worse design, because it makes every latency in the system equal to one number:
 *
 * <ul>
 *   <li><b>Lease renewal</b> is on a fixed schedule at a fraction of the TTL, and is the only job here
 *       that genuinely needs a clock. Renewing at {@code ttl / RENEWALS_PER_TTL} means a node has to
 *       miss several consecutive renewals before it loses a shard it is still healthy enough to serve —
 *       a lease that lapses under a live node is the expensive failure, since the shard then moves for
 *       no reason and everything written since the last publish has to be replayed.</li>
 *   <li><b>Publication</b> is edge-triggered by {@link #wrote} and <b>coalesced</b>, never per-write.
 *       The first write in a quiet period schedules a publish one debounce window out; every write
 *       inside that window joins it. So publication costs one object-store upload per window whatever
 *       the write rate — where publishing per write would turn a 10k/s ingest into 10k uploads/s, and
 *       publishing on the backstop's timer would put every write's loss window at the backstop
 *       interval.</li>
 *   <li><b>Activation</b> is triggered by failure, via {@link #ownershipDoubted}. A publish fenced by a
 *       newer term, a forward to an owner with no live lease, a write to a shard nobody holds — each is
 *       evidence that a head is stale, and each arrives long before a timer would notice. Also
 *       coalesced: a storm of failures against one dead node is one pass, not one pass per request.</li>
 * </ul>
 *
 * <p><b>The backstop is not optional.</b> It runs the full {@link BackgroundReconciler#tick} slowly, and
 * it is what makes the two edges safe to be lossy. Edges are accelerators; the timer is the guarantee.
 * A system that converged only on edges would wedge the first time one was dropped, and the symptom
 * would be a shard that no node serves and no node is looking for.
 *
 * <p><b>Every action still goes through compare-and-swap.</b> Nothing here is privileged, nothing needs
 * to be elected, and any number of nodes may run all of it at once. A false signal costs one wasted
 * read.
 */
public final class ReconcileScheduler implements ReconcileSignals, Closeable {

    static final Logger logger = LogManager.getLogger(ReconcileScheduler.class);

    /**
     * How many renewals fit inside one lease TTL.
     *
     * <p>Three means <em>one</em> may be lost — to a GC pause, a slow object store, a dropped connection
     * — before the lease lapses, and usually two. Not "two may be lost": the renewal is jittered by up to
     * {@link #JITTER_FRACTION} either side, and the holder treats its lease as gone a skew margin before
     * the stamped expiry ({@code BlobLeaseMembership#selfLeaseValidAt}), so after a renewal at {@code t}
     * the next two land no later than {@code t + 2 × 1.2 × TTL/3 = t + 0.8 TTL}, inside the margin, and a
     * third only usually does. The claim this used to make was one lost renewal stronger than the
     * arithmetic.
     *
     * <p>What keeps a healthy node from lapsing is not this number but the shape of the renewal: the
     * lease is renewed on its own timer, and the next renewal is scheduled <em>before</em> the pass goes
     * on to read one shard-head per held shard. A node holding a thousand shards on a slow object store
     * used to lapse because that scan ran ahead of the next renewal's scheduling; it no longer can.
     */
    public static final int RENEWALS_PER_TTL = 3;

    /**
     * How many renewal passes go by between checks that a reader's commit has moved on.
     *
     * <p>Readers used to be refreshed only by the backstop, so a reader on a hot index answered from a
     * commit up to a backstop interval old. Every other renewal cuts that lag to two renewal intervals
     * -- two thirds of a TTL, against a backstop of one -- for a third more manifest reads per reader.
     * Every renewal would cut it further for three times the reads; a manifest read per reader per pass
     * is already the largest per-reader cost, so the middle is taken.
     */
    public static final int READER_REFRESH_EVERY_RENEWALS = 2;

    /**
     * The longest a reader goes between checks that its commit has moved on, when renewals are far enough apart.
     *
     * <p>Two renewals at the old 30 s lease. A longer lease spaces renewals out, and checking readers every second
     * renewal would then let a reader lag twice as far; past this period the readers are checked on every renewal
     * instead, so the lag and the manifest reads a second stay what they were while the lease costs less.
     */
    public static final long READER_REFRESH_MAX_MILLIS = 20_000L;

    /**
     * How many renewals go by between reader checks at a given renewal interval: {@link #READER_REFRESH_EVERY_RENEWALS},
     * or every renewal once that many would exceed {@link #READER_REFRESH_MAX_MILLIS}.
     *
     * @param renewalMillis the renewal interval
     * @return renewals between reader checks, at least one
     */
    public static int readerRefreshEveryRenewals(long renewalMillis) {
        return renewalMillis * READER_REFRESH_EVERY_RENEWALS > READER_REFRESH_MAX_MILLIS ? 1 : READER_REFRESH_EVERY_RENEWALS;
    }

    /**
     * How far either side of the renewal interval each renewal is spread, to keep a co-started fleet
     * from renewing in lockstep.
     */
    public static final double JITTER_FRACTION = 0.2;

    /** How long writes are gathered before one publish covers them all. */
    public static final TimeValue DEFAULT_PUBLISH_DEBOUNCE = TimeValue.timeValueMillis(500);

    /** How many distinct doubted shards are remembered between activation passes. */
    public static final int MAX_PENDING_DOUBTS = 1024;

    /** How often the full pass runs regardless of what any edge did or failed to do. */
    public static final TimeValue DEFAULT_BACKSTOP_INTERVAL = TimeValue.timeValueSeconds(30);

    final ReconcileActivity activity = new ReconcileActivity();
    /** Takes over departed nodes' shards. */
    final DeadNodeTakeover takeovers = new DeadNodeTakeover(this);
    final BackgroundReconciler loop;
    final ThreadPool threadPool;
    final LongSupplier clock;
    final TimeValue renewalInterval;
    final TimeValue publishDebounce;
    final TimeValue backstopInterval;

    volatile TimeValue publishMinInterval = TimeValue.ZERO;
    volatile long publishMaxUnpublishedOperations;

    final AtomicBoolean publishPending = new AtomicBoolean();
    final AtomicBoolean activationPending = new AtomicBoolean();
    final java.util.Set<Map.Entry<String, Integer>> doubted = java.util.concurrent.ConcurrentHashMap.newKeySet();
    final AtomicLong renewals = new AtomicLong();
    private final AtomicBoolean renewalFailed = new AtomicBoolean();
    final AtomicLong publishes = new AtomicLong();
    final AtomicLong activations = new AtomicLong();
    final AtomicLong backstops = new AtomicLong();

    volatile Scheduler.ScheduledCancellable renewalTask;
    volatile Scheduler.Cancellable backstopTask;
    volatile Scheduler.Cancellable janitorTask;
    volatile TimeValue janitorInterval;
    final AtomicLong janitorPasses = new AtomicLong();
    final AtomicLong janitorRequests = new AtomicLong();
    final AtomicLong janitorExamined = new AtomicLong();
    final AtomicLong janitorReleased = new AtomicLong();
    final AtomicLong janitorReplays = new AtomicLong();
    final AtomicLong janitorForgotten = new AtomicLong();

    /**
     * Returns the janitor's counters. Store requests are those its passes made on their own thread; the replays it
     * starts run as activations and are counted with them.
     *
     * @return the counters
     */
    public JanitorStats janitorStats() {
        return new JanitorStats(
            janitorPasses.get(),
            janitorRequests.get(),
            janitorExamined.get(),
            janitorReleased.get(),
            janitorReplays.get(),
            janitorForgotten.get()
        );
    }

    /**
     * Sets how often the janitor cleans up after crashed nodes; null, the default, runs none. Takes effect at
     * {@link #start}.
     *
     * @param interval the interval, or null
     * @return this, for chaining
     */
    public ReconcileScheduler setJanitorInterval(TimeValue interval) {
        this.janitorInterval = interval;
        return this;
    }

    /** How soon a janitor pass follows one that used its whole budget: a backlog is worked through, not trickled. */
    static final TimeValue JANITOR_BACKLOG_DELAY = TimeValue.timeValueSeconds(5);

    private void scheduleJanitor(TimeValue delay) {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return;
            }
            if (closed) {
                return;
            }
            janitorTask = threadPool.schedule(() -> {
                final JanitorPass pass = janitorNow();
                scheduleJanitor(pass != null && pass.full() ? JANITOR_BACKLOG_DELAY : janitorInterval);
            }, delay, ThreadPool.Names.GENERIC);
        }
    }

    /**
     * Runs one janitor pass, now; see {@link BackgroundReconciler#sweepAbandoned}.
     *
     * @return what it did, or null if it failed
     */
    public JanitorPass janitorNow() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return null;
            }
            janitorPasses.incrementAndGet();
            try {
                final JanitorPass pass = org.opensearch.serverless.store.ObjectStores.attributedTo(
                    janitorRequests,
                    () -> loop.sweepAbandoned(BackgroundReconciler.DEFAULT_JANITOR_BUDGET, BackgroundReconciler.DEFAULT_JANITOR_REPLAYS)
                );
                janitorExamined.addAndGet(pass.examined());
                janitorReleased.addAndGet(pass.released());
                janitorReplays.addAndGet(pass.replays());
                janitorForgotten.addAndGet(pass.claimsForgotten());
                return pass;
            } catch (Exception e) {
                logger.debug("Janitor pass will retry (error_type={})", e.getClass().getSimpleName());
                return null;
            }
        }
    }

    volatile boolean closed;

    /**
     * Builds a scheduler for a node, wires it as that node's signal sink, and starts its timers.
     *
     * <p>The one call a bootstrap makes to turn a node that has to be driven into one that runs. Every
     * interval is derived from the plane rather than configured separately, because the numbers that
     * matter are relative to the lease TTL and a TTL and a renewal interval chosen independently is a
     * lease that lapses under a healthy node.
     *
     * <p><b>The caller owns closing it.</b> Closing drains active work and cancels the timers; not closing leaves them until
     * the node's thread pool terminates, which is safe but leaves a node doing work after it was meant
     * to stop.
     *
     * @param node the node to drive, whose signals are redirected here
     * @param plane the metadata plane, for its TTL and clock
     * @param loop the reconciler to drive
     * @return the started scheduler
     */
    public static ReconcileScheduler startFor(
        org.opensearch.serverless.node.NodeContext node,
        org.opensearch.serverless.metadata.MetadataPlane plane,
        BackgroundReconciler loop
    ) {
        final ReconcileScheduler scheduler = new ReconcileScheduler(loop, node.threadPool(), plane.clock(), plane.leaseTtlMillis());
        node.setSignals(scheduler);
        return scheduler.start();
    }

    /**
     * Creates a scheduler with intervals derived from the lease TTL.
     *
     * @param loop the reconciler to drive
     * @param threadPool where the work runs
     * @param clock the plane's clock, so hint staleness is judged the same way everywhere
     * @param leaseTtlMillis the lease TTL the renewal schedule must beat
     */
    public ReconcileScheduler(BackgroundReconciler loop, ThreadPool threadPool, LongSupplier clock, long leaseTtlMillis) {
        this(
            loop,
            threadPool,
            clock,
            TimeValue.timeValueMillis(Math.max(1L, leaseTtlMillis / RENEWALS_PER_TTL)),
            DEFAULT_PUBLISH_DEBOUNCE,
            DEFAULT_BACKSTOP_INTERVAL
        );
    }

    /**
     * Creates a scheduler with explicit intervals.
     *
     * @param loop the reconciler to drive
     * @param threadPool where the work runs
     * @param clock the plane's clock
     * @param renewalInterval how often leases are renewed; must be well under the TTL
     * @param publishDebounce how long writes are gathered before one publish
     * @param backstopInterval how often the full pass runs, or null to disable it entirely — which is
     *        for tests that need to prove an edge did the work, and is not a supported way to run a node
     */
    public ReconcileScheduler(
        BackgroundReconciler loop,
        ThreadPool threadPool,
        LongSupplier clock,
        TimeValue renewalInterval,
        TimeValue publishDebounce,
        TimeValue backstopInterval
    ) {
        this.loop = loop;
        this.threadPool = threadPool;
        this.clock = clock;
        this.renewalInterval = renewalInterval;
        this.publishDebounce = publishDebounce;
        this.backstopInterval = backstopInterval;
    }

    /**
     * Spaces out the edge-triggered publishes of each shard.
     *
     * <p>Off unless set: a scheduler built directly publishes every marked shard on every pass, which is what a
     * test that drives passes and then reads a commit expects. {@code ServerlessBootstrap} sets
     * {@link org.opensearch.serverless.node.WriteSettings#DEFAULT_PUBLISH_MIN_INTERVAL} and {@link org.opensearch.serverless.node.WriteSettings#DEFAULT_PUBLISH_MAX_UNPUBLISHED_OPERATIONS}. The backstop
     * and an idle release publish regardless.
     *
     * @param minInterval the least time between two edge-triggered publishes of one shard; zero to publish
     *     every marked shard on every pass
     * @param maxUnpublishedOperations how many operations beyond the last publish make a shard due early; zero
     *     or less for never early
     * @return this, for chaining
     */
    public ReconcileScheduler setPublishSpacing(TimeValue minInterval, long maxUnpublishedOperations) {
        this.publishMinInterval = java.util.Objects.requireNonNull(minInterval, "minInterval");
        this.publishMaxUnpublishedOperations = maxUnpublishedOperations;
        return this;
    }

    /**
     * Starts the timers. The edges work whether or not this was called; the timers do not.
     *
     * @return this, for chaining onto a constructor
     */
    public ReconcileScheduler start() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return this;
            }
            // The backstop must not renew the lease as well: with the timer running, a fourth renewal per
            // TTL bought nothing but a third more lease writes. The backstop still verifies heads.
            loop.setRenewalDrivenByTimer(true);
            // A departure -- a lease that ran out -- is when a dead node's shards should be taken, not when a request
            // for each happens to find it. The membership view is refreshed on the renewal timer, so one is noticed
            // within a renewal interval of the lease running out.
            loop.membership().subscribe(delta -> {
                try (org.opensearch.common.lease.Releasable observation = activity.enter()) {
                    if (observation == null) {
                        return;
                    }

                    final java.util.Set<String> renewed = new java.util.HashSet<>();
                    for (var joined : delta.joined()) {
                        final String incarnation = joined.nodeId() + "/" + joined.ephemeralId();
                        renewed.add(incarnation);
                        departures.remove(incarnation);
                    }
                    for (org.opensearch.serverless.membership.NodeLease left : delta.left()) {
                        // A changed expiry or address is an updated lease, not a departed process. Probing these
                        // scheduled repeated store reads for every live member on every renewal observation.
                        if (renewed.contains(left.nodeId() + "/" + left.ephemeralId())) {
                            continue;
                        }
                        // Only a departure that just happened. A lease that ran out long ago belongs to a node whose shards
                        // are dormant -- or to a fleet replaced wholesale, whose every shard taken at once would be a storm --
                        // and those are taken as requests ask for them. Deduplicate each absence; a rejoin starts afresh.
                        final long sinceExpiry = clock.getAsLong() - left.expiresAtMillis();
                        if (closed == false && sinceExpiry <= RECENT_DEPARTURE_TTLS * leaseTtlMillis()) {
                            final String incarnation = left.nodeId() + "/" + left.ephemeralId();
                            final DeadNodeTakeover.Departure departure = departures.computeIfAbsent(
                                incarnation,
                                key -> new DeadNodeTakeover.Departure(left, clock.getAsLong())
                            );
                            threadPool.generic().execute(() -> takeovers.takeOverIfGone(departure, 0));
                        }
                    }

                }
            });
            scheduleNextRenewal();
            if (backstopInterval != null) {
                backstopTask = threadPool.scheduleWithFixedDelay(this::backstopNow, backstopInterval, ThreadPool.Names.GENERIC);
            }
            if (janitorInterval != null) {
                scheduleJanitor(janitorInterval);
            }
            logger.info(
                "reconcile scheduler started: renewal every {}, publish debounce {}, backstop {}",
                renewalInterval,
                publishDebounce,
                backstopInterval == null ? "disabled" : backstopInterval
            );
            return this;
        }
    }

    /**
     * Returns the delay until the next renewal: the interval, spread by up to {@link #JITTER_FRACTION}
     * either side.
     *
     * <p>Without this, a thousand nodes started by the same orchestrator in the same second renew in the
     * same millisecond, forever — the interval is fixed, so nothing ever pulls them apart. That is a
     * thundering herd against the object store every {@code ttl/3}, and it gets worse as the fleet grows,
     * which is exactly when it is least affordable.
     *
     * <p>Re-jittered on <em>every</em> renewal rather than only the first, so nodes keep drifting apart
     * instead of locking back into step after a shared pause.
     *
     * @return the delay to use for the next renewal
     */
    public TimeValue nextRenewalDelay() {
        final long base = renewalInterval.millis();
        final long spread = (long) (base * JITTER_FRACTION);
        if (spread <= 0) {
            return renewalInterval;
        }
        // Never below 1ms, and never so long that the jitter itself could outlive the lease: the spread
        // is a fraction of an interval that is already a fraction of the TTL.
        return TimeValue.timeValueMillis(Math.max(1L, base + ThreadLocalRandom.current().nextLong(-spread, spread + 1)));
    }

    private void scheduleNextRenewal() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return;
            }
            if (closed) {
                return;
            }
            renewalTask = threadPool.schedule(
                this::runRenewal,
                nextRenewalDelay(),
                org.opensearch.serverless.node.NodeThreadPools.LEASE_POOL
            );
        }
    }

    private void runRenewal() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return;
            }
            java.util.Set<ShardId> released;
            try {
                released = renewLeaseNow();
                // After the renewal, never before it: reading the membership is I/O the lease must not wait for.
                try {
                    loop.refreshMembership(renewalInterval.millis());
                } catch (Exception e) {
                    logger.debug("Using cached membership after a refresh failed (error_type={})", e.getClass().getSimpleName());
                }
            } finally {
                // In a finally, and renewLeaseNow never throws: a renewal loop that stops rescheduling
                // because one pass failed is a node that looks alive until its lease lapses.
                //
                // And scheduled here, before the head scan below, on purpose. The next renewal is timed
                // from this one's start, never from the end of a pass that reads one head per held shard
                // -- that scan is O(shards held) object-store round trips, and a node that scheduled its
                // next renewal only after it finished lapsed under nothing but latency once it held
                // enough shards. The lease is the one job that genuinely needs the clock; nothing else in
                // the pass is allowed to hold it up.
                scheduleNextRenewal();
            }
            // The scan reads a head per held shard and is not what keeps the lease alive: back to GENERIC with it.
            final java.util.Set<ShardId> releasedByRenewal = released;
            threadPool.generic().execute(() -> verifyNow(releasedByRenewal));
        }
    }

    /**
     * Renews the node lease, and nothing else. Never throws.
     *
     * @return the shards released because the lease had lapsed before it could be renewed
     */
    /** How long ago a lease may have run out and still be a departure whose shards are taken at once, in TTLs. */
    static final int RECENT_DEPARTURE_TTLS = 3;

    final java.util.Map<String, DeadNodeTakeover.Departure> departures = new java.util.concurrent.ConcurrentHashMap<>();

    long leaseTtlMillis() {
        return Math.max(1L, renewalInterval.millis() * RENEWALS_PER_TTL);
    }

    /** How many times a departure whose lease was still live is looked at again, just after that lease would run out. */
    static final int DEPARTURE_RECHECKS = 2;

    /**
     * Returns the activation queue's figures; see {@link BackgroundReconciler#activationStats}.
     *
     * @return the figures
     */
    public ActivationStats activationStats() {
        return loop.activationStats();
    }

    /**
     * Activations asked for by source; see {@link BackgroundReconciler#activationSources}.
     *
     * @return the counts
     */
    public long[] activationSources() {
        return loop.activationSources();
    }

    private java.util.Set<ShardId> renewLeaseNow() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return java.util.Set.of();
            }
            takeovers.pruneDepartureHistory();
            renewals.incrementAndGet();
            try {
                final var released = loop.renewLease();
                if (renewalFailed.getAndSet(false)) {
                    logger.info(new ServerlessLogMessage("Lease renewal recovered", Map.of("event", "lease_renewal_recovered")));
                }
                return released;
            } catch (Exception e) {
                // Never propagate out of a scheduled task: an exception cancels a fixed-delay schedule, so
                // one unreachable-object-store blip would silently stop this node renewing anything, for
                // good, and the node would look healthy right up until its leases lapsed.
                if (renewalFailed.compareAndSet(false, true)) {
                    logger.warn(
                        new ServerlessLogMessage(
                            "Lease renewal failed and will be retried",
                            Map.of("event", "lease_renewal_failed", "error_type", e.getClass().getSimpleName())
                        )
                    );
                }
                return java.util.Set.of();
            }
        }
    }

    /**
     * The rest of a renewal pass: verify the heads of every held writer shard, and every other pass
     * check the readers' commits. Runs after the next renewal is already on the clock.
     *
     * @param alreadyReleased shards the renewal itself released, so a doubt is raised once for the pass
     */
    private void verifyNow(java.util.Set<ShardId> alreadyReleased) {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return;
            }
            final java.util.Set<ShardId> released = new java.util.LinkedHashSet<>(alreadyReleased);
            try {
                released.addAll(loop.verifyHeads());
            } catch (Exception e) {
                logger.debug("Shard ownership verification will retry (error_type={})", e.getClass().getSimpleName());
            }
            // Before its deadline, whether or not the shard publishes again.
            loop.checkpointDue();
            if (renewals.get() % readerRefreshEveryRenewals(renewalInterval.millis()) == 0) {
                try {
                    loop.refreshReaders();
                } catch (Exception e) {
                    logger.debug("Reader refresh will retry (error_type={})", e.getClass().getSimpleName());
                }
            }
            if (released.isEmpty() == false) {
                // Losing a shard is itself evidence worth acting on: something else took it, so the
                // picture this node has of ownership is out of date beyond just these shards.
                ownershipDoubted(released.iterator().next().getIndexName(), released.iterator().next().id());
            }
        }
    }

    @Override
    public void wrote(ShardId shardId) {
        if (closed) {
            return;
        }
        loop.markDirty(shardId);
        // compareAndSet, not a lock: the point is that the second through millionth write in a window
        // are free. Only the write that finds no publish pending pays for scheduling one.
        if (closed == false && publishPending.compareAndSet(false, true)) {
            threadPool.schedule(this::publishNow, publishDebounce, ThreadPool.Names.GENERIC);
        }
    }

    @Override
    public void ownershipDoubted(String indexName, int shardNumber) {
        if (closed) {
            return;
        }
        // Which shard is remembered, because under demand-driven activation the pass needs to try the
        // shard nobody wants -- not only the ones this node was told to want. Bounded because a storm of
        // doubts about a dead node must cost one pass, not one per request.
        if (doubted.size() < MAX_PENDING_DOUBTS) {
            doubted.add(Map.entry(indexName, shardNumber));
        }
        if (closed == false && activationPending.compareAndSet(false, true)) {
            threadPool.schedule(this::activateNow, TimeValue.ZERO, ThreadPool.Names.GENERIC);
        }
    }

    @Override
    public java.util.concurrent.CompletableFuture<java.util.Optional<ShardId>> activate(String indexName, int shardNumber) {
        final org.opensearch.common.lease.Releasable work = activity.enter();
        if (work == null) {
            return java.util.concurrent.CompletableFuture.completedFuture(java.util.Optional.empty());
        }
        try {
            activations.incrementAndGet();
            return loop.activateForRequest(indexName, shardNumber).whenComplete((result, failure) -> work.close());
        } catch (Throwable failure) {
            work.close();
            throw failure;
        }
    }

    /**
     * Renews the lease and verifies the heads once, now: the renewal timer's whole pass, exposed so a
     * test can drive it without a clock.
     *
     * @return the shards released because this node lost them
     */
    public java.util.Set<ShardId> renewNow() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return java.util.Set.of();
            }
            final java.util.Set<ShardId> released = new java.util.LinkedHashSet<>(renewLeaseNow());
            try {
                released.addAll(loop.verifyHeads());
            } catch (Exception e) {
                logger.debug("Shard ownership verification will retry (error_type={})", e.getClass().getSimpleName());
            }
            if (released.isEmpty() == false) {
                ownershipDoubted(released.iterator().next().getIndexName(), released.iterator().next().id());
            }
            return released;
        }
    }

    final java.util.concurrent.atomic.AtomicBoolean publishRunning = new java.util.concurrent.atomic.AtomicBoolean();

    /**
     * Publishes the shards written to since the last publish, now.
     *
     * @return the shards published
     */
    public java.util.Set<ShardId> publishNow() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return java.util.Set.of();
            }
            publishPending.set(false);
            // Read before the pass is claimed, so nothing between the claim and the finally that releases it can throw.
            final long minIntervalMillis = publishMinInterval.millis();
            final long maxUnpublished = publishMaxUnpublishedOperations;
            // One pass at a time. A pass used to take minutes on a node holding a thousand shards, and each write meanwhile
            // scheduled another: they piled up on GENERIC, blocked on the same shards' publish locks, until nothing else could
            // run there. A pass that finds another running leaves its marks to it; the running one goes round again while any
            // shard is dirty.
            if (publishRunning.compareAndSet(false, true) == false) {
                return java.util.Set.of();
            }
            final java.util.Set<ShardId> all = new java.util.LinkedHashSet<>();
            int rounds = 0;
            try {
                if (loop.hasDirtyDue(clock.getAsLong(), minIntervalMillis, maxUnpublished) == false) {
                    // Every marked shard is inside its minimum interval. The finally below looks again one debounce on.
                    return all;
                }
                do {
                    publishes.incrementAndGet();
                    final var published = loop.publishDirty(clock.getAsLong(), minIntervalMillis, maxUnpublished);
                    loop.noteForSweep(published);
                    all.addAll(published);
                    final var fenced = loop.drainFenced();
                    if (fenced.isEmpty() == false) {
                        ownershipDoubted(fenced.iterator().next().getIndexName(), fenced.iterator().next().id());
                    }
                    // Bounded, so a shard whose publish keeps failing -- re-marked each time -- cannot spin a pass while the
                    // store is down; the rest wait one debounce. And only while something is due: a shard inside its
                    // minimum interval keeps its mark for a later pass, and going round for it here would spin.
                } while (closed == false && loop.hasDirtyDue(clock.getAsLong(), minIntervalMillis, maxUnpublished) && ++rounds < 10);
                return all;
            } catch (Exception e) {
                logger.debug("The backstop will retry publication (error_type={})", e.getClass().getSimpleName());
                return all;
            } finally {
                publishRunning.set(false);
                // A mark made between the last look and here would wait for the next write or the backstop. A shard
                // left marked because it was not yet due is looked at again here too, one debounce on: that costs no
                // store request, and waking at its due time instead would hold back the first publish of any other
                // shard written meanwhile, since a pass already scheduled absorbs the edges of new writes.
                if (closed == false && loop.hasDirty() && publishPending.compareAndSet(false, true)) {
                    threadPool.schedule(this::publishNow, publishDebounce, ThreadPool.Names.GENERIC);
                }
            }
        }
    }

    /**
     * Runs an activation pass, now.
     *
     * @return the shards acquired
     */
    public java.util.Set<ShardId> activateNow() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return java.util.Set.of();
            }
            activationPending.set(false);
            activations.incrementAndGet();
            // Drained before the work, for the same reason the dirty set is: a doubt raised mid-pass must
            // get its own pass rather than being swallowed by this one.
            final java.util.Set<Map.Entry<String, Integer>> pending = new java.util.LinkedHashSet<>(doubted);
            doubted.removeAll(pending);
            try {
                final java.util.Set<ShardId> taken = new java.util.LinkedHashSet<>(loop.activateWanted());
                taken.addAll(loop.activateOnDemand(pending));
                return taken;
            } catch (Exception e) {
                logger.debug("The backstop will retry activation (error_type={})", e.getClass().getSimpleName());
                return java.util.Set.of();
            }
        }
    }

    /**
     * Runs the full backstop pass, now.
     *
     * @return what the pass did, or null if it failed
     */
    public TickResult backstopNow() {
        try (org.opensearch.common.lease.Releasable work = activity.enter()) {
            if (work == null) {
                return null;
            }
            backstops.incrementAndGet();
            try {
                return loop.tick(clock.getAsLong());
            } catch (Exception e) {
                logger.warn("The backstop reconciliation pass will retry (error_type={})", e.getClass().getSimpleName());
                return null;
            }
        }
    }

    /**
     * Returns how many times each driver has run, for tests and for operators asking which one is doing
     * the work.
     *
     * @return the counts
     */
    public SchedulerCounts counts() {
        return new SchedulerCounts(renewals.get(), publishes.get(), activations.get(), backstops.get());
    }

    @Override
    public void close() {
        closed = true;
        activity.close();
        departures.clear();
        doubted.clear();
        // Whoever ticks the loop after this is the only thing renewing, so the tick renews again.
        loop.setRenewalDrivenByTimer(false);
        if (renewalTask != null) {
            renewalTask.cancel();
        }
        if (backstopTask != null) {
            backstopTask.cancel();
        }
        if (janitorTask != null) {
            janitorTask.cancel();
        }
    }

}
