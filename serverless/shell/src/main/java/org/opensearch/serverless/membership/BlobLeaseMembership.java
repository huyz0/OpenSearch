/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.membership;

import org.opensearch.common.blobstore.BlobContainer;
import org.opensearch.common.blobstore.BlobRegister;
import org.opensearch.common.blobstore.BlobRegisterCasResult;
import org.opensearch.common.blobstore.ConditionalBlobContainer;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The default {@link MembershipSource}: one register per node under a shared prefix, listed and
 * filtered by expiry.
 *
 * <p>Zero new infrastructure — it needs only a {@link BlobContainer} that implements the register
 * primitive, which S3, GCS, Azure and the filesystem all do. It is fate-shared with the data: if the
 * object store is gone, membership being unreadable is not the pressing problem.
 *
 * <p><b>Poll-only.</b> Object stores have no watch, so this learns about change only when
 * {@link #refresh()} is called. That is the cost of polling, and the reason a Kubernetes informer is an
 * interesting alternative rather than a redundant one — it is a real push channel for exactly this.
 *
 * <p><b>What the expiry check assumes, and the margin that makes the assumption a budget.</b> A lease
 * carries an expiry stamped by its writer, compared against the reader's clock. Two clocks are involved
 * in every takeover: the holder decides when to stop acknowledging writes by its own clock, and the
 * taker decides when it may steal by its own. If the taker's clock runs ahead by δ, it steals at
 * holder-time {@code expiry − δ}, and every write the holder acknowledged in those δ milliseconds sits
 * behind the successor's seal and is never replayed. That is acknowledged-write loss, and it needs no
 * skew "beyond the TTL" — any positive δ does it. So the two sides are deliberately asymmetric: the taker
 * treats a lease as live until its stamped expiry, exactly as written; the holder treats its own lease as
 * gone {@link #skewMarginMillis()} <em>before</em> that ({@link #selfLeaseValidAt}), and considers every
 * shard it held lost from that moment ({@link #selfLeaseLapsedAt}). The margin is therefore the skew
 * budget: clocks that disagree by less than it cannot lose an acknowledged write. It sits entirely on
 * the holder because the taker's reading is the one every failover latency and every timing contract
 * in the system is measured against; moving it there would make failover slower by the margin for no
 * additional safety.
 *
 * <p>Observer-local liveness — expiring a lease on the observer's own clock, counted from when it last
 * saw the generation move — would remove the assumption rather than budget for it. It is still not
 * implemented, for the reason it never was: it cannot classify a node it has observed only once.
 *
 * <p>Safety does not rest on any of this. A node wrongly believed alive still cannot take a shard it
 * does not hold the head for.
 */
public final class BlobLeaseMembership implements MembershipSource {

    /** Prefix under which leases are written, so the container may hold other things. */
    public static final String LEASE_PREFIX = "lease-";

    /**
     * The register naming every member, kept beside the leases.
     *
     * <p>The index that turns a refresh from a listing into a read. A node adds itself once, when it
     * first renews, and removes itself when it releases; a refresh that finds a listed node with no lease
     * at all prunes it, and one that finds a lease dead for {@link #DEAD_LEASE_PRUNE_TTLS} lease lifetimes
     * prunes that too. Its blob is deleted only where conditional deletes are verified. Nothing on the per-pass path writes it, so it adds no writes to a
     * steady state -- only one compare-and-swap per join, per clean leave and per pruning. A deployment
     * from before the index exists is listed once and the index written from that listing.
     */
    public static final String MEMBERS = "members";

    /**
     * The holder's skew margin as a fraction of the TTL: one thirty-second, about a second at the default
     * thirty-second TTL.
     *
     * <p>Why that and not more. A second is an order of magnitude above the skew a fleet keeping time by
     * NTP actually shows, so it is a real budget rather than a token one. It is also inside the slack the
     * system's own timing contracts already assume: a node that renews later than {@code TTL − margin}
     * after its last renewal was one lost renewal from lapsing anyway, and the scheduler renews at a
     * third of the TTL. A wider margin would buy nothing against well-kept clocks and would shorten the
     * window a node has to renew in; an operator with worse clocks raises it with
     * {@link #setSkewMarginMillis}.
     */
    public static final int SKEW_MARGIN_DIVISOR = 32;

    /**
     * How many lease lifetimes a lease may be expired for before a refresh removes it from the index and
     * deletes its blob.
     *
     * <p>An expired lease that is still present used to be kept forever: "the node may be slow rather than
     * gone". Ten lifetimes is not slow. A fleet that mints a node id per pod incarnation accumulates one
     * dead lease per restart, and every refresh on every node reads every one of them, which is the
     * O(fleet history) term nothing else in the steady state has. A node that does come back after that
     * long encounters the changed lease generation and re-enrols. Pruning changes that generation before
     * removing the index entry, so a concurrent renewal cannot silently lose its enrolment. Physical
     * deletion requires a verified conditional-delete backend; otherwise the unlisted expired blob remains.
     */
    public static final int DEAD_LEASE_PRUNE_TTLS = 10;

    private final ConditionalBlobContainer container;
    private final LongSupplier clock;
    private java.util.function.BooleanSupplier conditionalDeletes = () -> false;
    private final long ttlMillis;
    private final List<Consumer<MembershipDelta>> listeners = new CopyOnWriteArrayList<>();

    private volatile Set<NodeLease> observed = Set.of();
    private volatile long lastRefreshedAt = Long.MIN_VALUE;
    private volatile long lastIndexGeneration = BlobRegister.ABSENT_GENERATION;
    private final Set<String> enrollmentSwaps = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final Set<String> enrolled = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** How long a young snapshot is served without reading whether the members index moved; see {@link #refreshIfOlderThan}. */
    public static final long GENERATION_PROBE_INTERVAL_MILLIS = 1_000L;

    /** When {@link #refreshIfOlderThan} last read the members index's generation, in {@link System#nanoTime} terms. */
    private final java.util.concurrent.atomic.AtomicLong generationProbedAtNanos = new java.util.concurrent.atomic.AtomicLong(
        Long.MIN_VALUE
    );

    /**
     * Each member's lease as this node last read it, kept only while its own stamped expiry is still in
     * the future. This is what makes a refresh cost one register read rather than one per member.
     */
    private final java.util.Map<String, NodeLease> lastRead = new java.util.concurrent.ConcurrentHashMap<>();
    /** The expiry this node last published for itself, so the write path can check it without I/O. */
    private volatile long ownExpiresAtMillis = 0L;
    private volatile long skewMarginMillis;

    private volatile long ownGeneration = BlobRegister.ABSENT_GENERATION;

    /** When this node last read the lease digest, or wrote it; see {@link LeaseDigest}. */
    private volatile long digestReadAt = Long.MIN_VALUE;
    private volatile long digestWrittenAt = Long.MIN_VALUE;
    /** The live leases the last digest read named, the ones a newer digest may renew without a read of each. */
    private volatile Set<String> digestIds = Set.of();

    /**
     * Creates a membership source over a container of lease registers.
     *
     * @param container a container dedicated to member leases
     * @param clock source of wall-clock millis, injectable so tests need not sleep
     * @param ttlMillis how far ahead a renewal stamps its expiry
     */
    public BlobLeaseMembership(BlobContainer container, LongSupplier clock, long ttlMillis) {
        if (ttlMillis <= 0L) {
            throw new IllegalArgumentException("lease TTL must be positive, got " + ttlMillis);
        }
        this.container = ConditionalBlobContainer.of(container);
        this.clock = clock;
        this.ttlMillis = ttlMillis;
        this.skewMarginMillis = Math.max(0L, ttlMillis / SKEW_MARGIN_DIVISOR);
    }

    /**
     * Enables physical cleanup only after the backend's conditional-delete probe succeeds.
     *
     * @param supported lazy result of the backend probe
     * @return this source
     */
    public BlobLeaseMembership conditionalDeletes(java.util.function.BooleanSupplier supported) {
        this.conditionalDeletes = supported;
        return this;
    }

    /**
     * Sets how far ahead of its stamped expiry this node treats its own lease as gone.
     *
     * @param skewMarginMillis the clock-skew budget; see the class documentation
     * @return this, for chaining
     */
    public BlobLeaseMembership setSkewMarginMillis(long skewMarginMillis) {
        if (skewMarginMillis < 0L || skewMarginMillis >= ttlMillis) {
            throw new IllegalArgumentException("the skew margin must be within [0, ttl): " + skewMarginMillis + " against " + ttlMillis);
        }
        this.skewMarginMillis = skewMarginMillis;
        return this;
    }

    /**
     * Returns the clock-skew budget: how much earlier than its stamped expiry this node stops trusting
     * its own lease.
     *
     * @return the margin in millis
     */
    public long skewMarginMillis() {
        return skewMarginMillis;
    }

    /**
     * Returns the lease TTL this source stamps.
     *
     * @return the TTL in millis
     */
    public long ttlMillis() {
        return ttlMillis;
    }

    /**
     * Writes or renews this node's own lease, stamping expiry at {@code now + ttl}.
     *
     * <p>Uses compare-and-swap against the generation this node last wrote. Each node has sole
     * ownership of its own lease register, so a conflict means something unexpected — a duplicate node
     * id, or a restart that lost track — and is resolved by re-reading rather than by forcing.
     *
     * <p><b>This does not check whether the lease had already lapsed.</b> That is the caller's rule to
     * enforce, and it is a rule about shards, not about the register: a node whose lease lapsed has lost
     * every shard it held and must let go of them <em>before</em> it renews, or the renewal reopens the
     * write path on shards a successor has already sealed. {@link #selfLeaseLapsedAt} is the question to
     * ask first; {@code NodeLeases#renewLease} asks it.
     *
     * <p>Synchronized because two renewals at once -- the renewal timer and a backstop, or an activation
     * -- would each expect the other's generation and both take the re-read path for nothing.
     *
     * @param self the lease to write, whose expiry is replaced
     * @return the lease as written
     * @throws IOException if the register cannot be written
     */
    public synchronized NodeLease renew(NodeLease self) throws IOException {
        final NodeLease renewed = self.renewedUntil(clock.getAsLong() + ttlMillis);
        final String name = LEASE_PREFIX + self.nodeId();
        BlobRegisterCasResult result = container.compareAndSwapRegister(name, ownGeneration, renewed.toBytes());
        // Only for a node that has written its lease before: starting afresh -- the renewal after this one
        // throws, or the first after a restart -- writes over a revocation, which by then has done its job.
        if (result.applied() == false && ownGeneration != BlobRegister.ABSENT_GENERATION && revokedUnderneath(name, self)) {
            // A node taking one of this node's shards revoked the lease (see #revoke), which it does only
            // once it judges the lease expired by its own clock -- so this node may have lost shards it
            // still holds open, and must not simply write over the revocation, which is what the retry
            // below used to do. The caller treats this as a lapse; the next renewal starts afresh.
            final long expected = ownGeneration;
            ownGeneration = BlobRegister.ABSENT_GENERATION;
            enrolled.clear();
            throw new LeaseRevokedException(self.nodeId(), expected, result.currentGeneration());
        }
        final boolean moved = result.applied() == false;
        if (moved) {
            // Re-read and retry once against the generation actually stored -- unless what is stored is
            // another live incarnation under this node id. Two processes with one id share every head
            // and every term, and the exactly-one-writer property has nothing left to stand on; refusing
            // to renew is what lets this node fence itself out of writes rather than fight.
            final Optional<BlobRegister> actual = container.readRegister(name);
            if (actual.isPresent()) {
                try (java.io.InputStream in = actual.get().value().streamInput()) {
                    final NodeLease other = NodeLease.fromStream(in);
                    // One exception, and it is an argument rather than a convenience: a lease at the same
                    // transport address cannot belong to a live process. Two processes cannot both hold
                    // one listening socket on one host, and a node's id is minted by its data directory,
                    // which the node lock keeps to one process at a time. So an unexpired lease under
                    // this id at this address is the previous incarnation of this very node -- a fast
                    // restart -- and waiting a TTL for it to expire would delay this node's first
                    // activation for nothing. A live lease at a *different* address is the genuine
                    // duplicate: a cloned data directory, or a lock bypassed, and refusing is right.
                    if (other.ephemeralId() != null
                        && other.ephemeralId().equals(self.ephemeralId()) == false
                        && other.expiresAtMillis() > clock.getAsLong()
                        && other.address().equals(self.address()) == false) {
                        throw new IOException(
                            "duplicate node id ["
                                + self.nodeId()
                                + "]: another live process ("
                                + other.ephemeralId()
                                + " at "
                                + other.address()
                                + ") holds this node's lease; this node will not renew"
                        );
                    }
                } catch (IOException e) {
                    throw e;
                } catch (Exception ignored) {
                    // An unreadable lease is not a duplicate; fall through to the retry.
                }
            }
            final long actualGeneration = actual.map(BlobRegister::generation).orElse(BlobRegister.ABSENT_GENERATION);
            result = container.compareAndSwapRegister(name, actualGeneration, renewed.toBytes());
            if (result.applied() == false) {
                throw new IOException(
                    "could not renew lease for " + self.nodeId() + "; register contended at generation " + result.currentGeneration()
                );
            }
            // The register moved underneath this node -- most often because it was collected while the
            // node was away, and a refresh somewhere pruned the id from the index when it found the lease
            // gone. Whatever this node remembered about being enrolled is no longer evidence of anything,
            // so it enrols again below. Without this a node whose lease blob was swept stayed off the
            // index for the life of the process: live, renewing, and invisible to reader placement.
            enrolled.clear();
            enrollmentSwaps.add(self.nodeId());
        }
        ownGeneration = result.currentGeneration();
        ownExpiresAtMillis = renewed.expiresAtMillis();
        // This node's own lease, in its own view from now on: see #current.
        ownLease = renewed;
        if (enrolled.contains(self.nodeId()) == false && enrol(self.nodeId(), enrollmentSwaps.contains(self.nodeId()))) {
            enrolled.add(self.nodeId());
            enrollmentSwaps.remove(self.nodeId());
        }
        return renewed;
    }

    /**
     * Whether the register holds a revoked copy of this very process's lease.
     *
     * <p>Only that, and not any change: a lease removed by a clean release or collected after a long lapse
     * is not evidence of a takeover this node could have missed -- it had released, or lapsed by its own
     * clock and re-read every head -- and those keep the plain retry. An unreadable register is not
     * treated as a revocation either; the retry below then contends on it as it always did.
     */
    private boolean revokedUnderneath(String name, NodeLease self) {
        try {
            final Optional<BlobRegister> actual = container.readRegister(name);
            if (actual.isEmpty()) {
                return false;
            }
            try (java.io.InputStream in = actual.get().value().streamInput()) {
                final NodeLease stored = NodeLease.fromStream(in);
                return stored.revoked() && stored.ephemeralId().equals(self.ephemeralId());
            }
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Makes sure a node judged dead cannot renew the lease it held, before its shard is taken.
     *
     * <p><b>This is what lets a node skip re-reading its heads while its renewals succeed.</b> A head is
     * taken only from an owner whose lease the taker judges expired, by the taker's clock. Within the skew
     * budget the owner has lapsed by its own clock too and re-reads every head before acknowledging again.
     * Beyond it, the owner believes its lease still valid and would never look -- so the taker first swaps
     * the lease, at the generation it read, to a revoked copy. That swap and the owner's own renewal
     * contend on one register: if the owner renewed first, the swap fails and the taker leaves the shard
     * alone; if the swap lands first, the owner's next renewal fails, which it treats as a lapse. Either
     * way no head changes hands without the owner being able to tell, from one write per renewal however
     * many shards it holds -- where the alternative was a read per held shard per pass.
     *
     * @param nodeId the owner's node id
     * @param ephemeralId the owner process's ephemeral id as the head recorded it, or null if unknown
     * @return true if the owner can no longer renew; false if it is alive after all, or its lease could
     *     not be read -- refusing the takeover is the safe answer to both
     */
    public boolean revoke(String nodeId, String ephemeralId) {
        // Read again after a lost swap, and decide on what is there then. Concurrent takeovers of a dead node's
        // shards all read the same unrevoked lease; the first swap revoked it and every other one lost -- and was
        // answered "alive after all", so all but one of the dead node's shards waited for a later request to try
        // again. A lost swap means the lease moved: to revoked, which is the answer wanted, or to a renewal.
        for (int attempt = 0; attempt < REVOKE_ATTEMPTS; attempt++) {
            final Boolean decided = revokeOnce(nodeId, ephemeralId);
            if (decided != null) {
                return decided;
            }
        }
        return false;
    }

    private static final int REVOKE_ATTEMPTS = 8;

    /** One read and swap; null when the swap lost and the lease must be read again. */
    private Boolean revokeOnce(String nodeId, String ephemeralId) {
        final String name = LEASE_PREFIX + nodeId;
        try {
            final Optional<BlobRegister> register = container.readRegister(name);
            if (register.isEmpty()) {
                // Released cleanly, or collected -- which a refresh does only ten TTLs after expiry. An owner
                // that has not noticed by its own clock after ten TTLs is outside any skew budget; there is
                // nothing left here to revoke, and the owner would recreate a revocation marker anyway.
                return true;
            }
            final NodeLease lease;
            try (java.io.InputStream in = register.get().value().streamInput()) {
                lease = NodeLease.fromStream(in);
            }
            if (lease.revoked()) {
                return true;
            }
            if (ephemeralId != null && ephemeralId.equals(lease.ephemeralId()) == false) {
                // A later process under this id has replaced the lease; the one that took the head can no
                // longer renew it, and revoking the newcomer would take shards it never held.
                return true;
            }
            if (lease.isExpiredAt(clock.getAsLong()) == false) {
                return false;
            }
            return container.compareAndSwapRegister(name, register.get().generation(), lease.revokedCopy().toBytes()).applied()
                ? true
                : null;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Reports whether this node is currently on the members index, as far as it knows.
     *
     * @param nodeId this node's id
     * @return true once an enrolment has succeeded since the register was last moved underneath it
     */
    public boolean isEnrolled(String nodeId) {
        return enrolled.contains(nodeId);
    }

    /**
     * Adds a node to the members index; true once it is there.
     *
     * <p>Bounded per call and retried on every renewal until it succeeds, so enrolment is retried in the
     * background at the renewal cadence rather than given up on. The whole fleet is this register's
     * writer population, and a co-started fleet contends on it: each round admits one writer, so the
     * attempts here are spread by a short random pause rather than fired back to back, and a node that
     * loses its three still comes back a renewal later.
     */
    private boolean enrol(String nodeId, boolean forceSwap) throws IOException {
        for (int attempt = 0; attempt < 3; attempt++) {
            if (attempt > 0) {
                pauseBriefly(attempt);
            }
            final Optional<BlobRegister> index = container.readRegister(MEMBERS);
            if (index.isEmpty()) {
                // No index yet: this deployment predates it. Built from a listing, once, so a member that
                // never enrolled is not left out.
                final Set<String> ids = listedIds();
                ids.add(nodeId);
                if (container.createRegisterIfAbsent(MEMBERS, MemberIds.encode(ids)).applied()) {
                    return true;
                }
                continue;
            }
            final Set<String> ids = MemberIds.decode(index.get());
            if (ids.contains(nodeId) && forceSwap == false) {
                return true;
            }
            ids.add(nodeId);
            if (container.compareAndSwapRegister(MEMBERS, index.get().generation(), MemberIds.encode(ids)).applied()) {
                return true;
            }
        }
        return false;
    }

    /** A few to a few tens of milliseconds, growing with the attempt, so contending nodes do not retry in step. */
    private static void pauseBriefly(int attempt) {
        final long upper = Math.min(200L, 10L * (1L << Math.min(attempt, 4)));
        try {
            Thread.sleep(java.util.concurrent.ThreadLocalRandom.current().nextLong(1L, upper + 1L));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private Set<String> listedIds() throws IOException {
        final Set<String> ids = new LinkedHashSet<>();
        for (String blobName : container.listBlobsByPrefix(LEASE_PREFIX).keySet()) {
            ids.add(blobName.substring(LEASE_PREFIX.length()));
        }
        return ids;
    }

    /**
     * Whether this node's own lease is still valid, by this node's own clock, with no I/O.
     *
     * <p>This exists so the write path can be fenced on every write. A check that costs an object-store
     * read cannot be made per write, so it would not be made at all, and the write path would stay
     * unfenced between heartbeats — which is precisely the window a partitioned node keeps writing in.
     *
     * <p><b>Valid means inside the expiry less the skew margin.</b> The successor's clock may run ahead
     * of this one by up to the margin and still find this lease expired exactly when this node finds it
     * live; stopping the margin early is what keeps that from being an acknowledged write behind a seal.
     * See the class documentation.
     *
     * <p><b>What it is worth, and what it is not.</b> A node stops writing no later than the expiry it
     * last published, less the margin, so the interval in which a zombie can still write is bounded by
     * the TTL rather than by however long it takes the zombie to notice. It does <em>not</em> make writing
     * safe: the check and the write are not atomic, so a long enough pause between them lands a write
     * after the deadline passed. Closing that needs a fence at the log, which is what a successor's fence of the
     * node log, before it replays it, is for. This bounds; that fences.
     *
     * <p><b>Before the first renewal this answers true</b>, because a node that has never published a
     * lease has no deadline to have missed, and refusing writes on that basis would break a node that
     * writes before its first heartbeat rather than protect anything. The fence engages once there is a
     * lease to lose.
     *
     * @param nowMillis this node's current time
     * @return whether this node may still act as though it holds what it held
     */
    public boolean selfLeaseValidAt(long nowMillis) {
        final long expiry = ownExpiresAtMillis;
        return expiry == 0L || nowMillis < expiry - skewMarginMillis;
    }

    /**
     * Whether this node once held a lease and no longer does, by its own clock and its own margin.
     *
     * <p>The other half of {@link #selfLeaseValidAt}, and the question that has to be asked <em>before</em>
     * renewing: a lease that lapsed and is then renewed looks, to the write path, exactly like one that
     * never lapsed -- but in between, a successor may have taken every shard this node held and sealed
     * every log. The rule this makes explicit is that a node whose own lease lapsed has lost every shard
     * it held, whether or not anyone has actually taken them yet.
     *
     * @param nowMillis this node's current time
     * @return true if a lease was published and has passed its expiry less the margin
     */
    public boolean selfLeaseLapsedAt(long nowMillis) {
        final long expiry = ownExpiresAtMillis;
        return expiry != 0L && nowMillis >= expiry - skewMarginMillis;
    }

    /**
     * Returns the expiry this node last stamped on its own lease, or zero before the first renewal.
     *
     * @return the expiry in wall-clock millis
     */
    public long ownExpiresAtMillis() {
        return ownExpiresAtMillis;
    }

    /**
     * Removes this node's lease. A clean shutdown does not wait for its own TTL to elapse.
     *
     * @param nodeId the node whose lease to drop
     * @throws IOException if the delete fails
     */
    public synchronized void release(String nodeId) throws IOException {
        final Optional<BlobRegister> index = container.readRegister(MEMBERS);
        final Optional<BlobRegister> lease = container.readRegister(LEASE_PREFIX + nodeId);
        if (lease.isPresent()) {
            final NodeLease stored;
            try (InputStream in = lease.get().value().streamInput()) {
                stored = NodeLease.fromStream(in);
            }
            final NodeLease self = ownLease;
            if (self != null && self.nodeId().equals(nodeId) && self.ephemeralId().equals(stored.ephemeralId()) == false) {
                return;
            }
            final BlobRegisterCasResult released = container.compareAndSwapRegister(
                LEASE_PREFIX + nodeId,
                lease.get().generation(),
                stored.renewedUntil(0L).toBytes()
            );
            if (released.applied() == false) {
                return;
            }
            if (index.isPresent()) {
                final Set<String> remaining = MemberIds.decode(index.get());
                remaining.remove(nodeId);
                container.compareAndSwapRegister(MEMBERS, index.get().generation(), MemberIds.encode(remaining));
            }
            // Kept while it names epochs of the node's write log with records not yet published: a successor reads them here.
            if (conditionalDeletes.getAsBoolean() && stored.nodeLog().isEmpty()) {
                container.deleteRegisterIfUnchanged(LEASE_PREFIX + nodeId, released.currentGeneration());
            }
        }
        ownGeneration = BlobRegister.ABSENT_GENERATION;
        final NodeLease self = ownLease;
        if (self != null && self.nodeId().equals(nodeId)) {
            ownLease = null;
        }
        enrolled.remove(nodeId);
    }

    /**
     * Refreshes only if the snapshot is older than the given age.
     *
     * <p>What a request path calls. A search refreshed membership on every request, which was one
     * listing and a read per node per search; the snapshot is good for as long as a lease is, so a
     * fraction of the lease's life is the right age.
     *
     * <p><b>The young-snapshot probe is capped here, for every caller.</b> Within that age a join is still
     * detected, by one read of the members index's generation -- but that read was made on every call, and
     * every call is a request: the health endpoint a load balancer polls, stats, the node listings. Search
     * alone capped it, in its own handler. So the probe is made at most once per
     * {@link #GENERATION_PROBE_INTERVAL_MILLIS} of wall-clock time and calls in between answer from the
     * snapshot: a node that joined is seen up to that much later, and nothing a request path asks costs a
     * read more often than that.
     *
     * @param maxAgeMillis how old the snapshot may be
     * @return the live members
     * @throws IOException if the store cannot be read
     */
    @Override
    public Set<NodeLease> refreshIfOlderThan(long maxAgeMillis) throws IOException {
        final long now = clock.getAsLong();
        if (lastRefreshedAt == Long.MIN_VALUE || now - lastRefreshedAt >= maxAgeMillis) {
            return refresh();
        }
        // Wall-clock rather than the plane's clock, which a test may hold still: a probe that never came
        // due would hide every join from a node whose snapshot stays young.
        final long nowNanos = System.nanoTime();
        final long probedAt = generationProbedAtNanos.get();
        if (probedAt != Long.MIN_VALUE
            && nowNanos - probedAt < java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(GENERATION_PROBE_INTERVAL_MILLIS)) {
            return observed;
        }
        if (generationProbedAtNanos.compareAndSet(probedAt, nowNanos) == false) {
            // Another request is probing this instant; its answer is as good as this one's would be.
            return observed;
        }
        // Young enough, but a join or a clean leave moves the index's generation, and one register read
        // tells whether it moved: a node that just joined is visible within a probe interval rather than
        // only once the snapshot ages out.
        final Optional<BlobRegister> index = container.readRegister(MEMBERS);
        if (index.isPresent() && index.get().generation() == lastIndexGeneration) {
            return observed;
        }
        return refresh();
    }

    /**
     * Reads one node's lease directly, without a listing.
     *
     * <p>Used to answer liveness at activation time, where freshness matters more than the cost of a
     * read: taking a shard from a node that is actually alive is the one mistake the whole protocol
     * exists to prevent.
     *
     * @param nodeId the node
     * @return its lease, or empty if absent or unreadable
     * @throws IOException if the register cannot be read
     */
    public Optional<NodeLease> read(String nodeId) throws IOException {
        final Optional<BlobRegister> register = container.readRegister(LEASE_PREFIX + nodeId);
        if (register.isEmpty()) {
            return Optional.empty();
        }
        try (InputStream in = register.get().value().streamInput()) {
            return Optional.of(NodeLease.fromStream(in));
        }
    }

    /**
     * Reads one node's lease as {@link #read} does and, when it is live, keeps it in the snapshot in place of an older
     * copy, so the next caller that starts from {@link #current()} finds it without a read. Safe as skipping a read is:
     * an expiry only moves forward, and a revoked lease is never kept.
     *
     * @param nodeId the node
     * @return its lease, or empty if absent or unreadable
     * @throws IOException if the register cannot be read
     */
    public Optional<NodeLease> readAndKeep(String nodeId) throws IOException {
        final Optional<NodeLease> lease = read(nodeId);
        lease.filter(l -> l.isExpiredAt(clock.getAsLong()) == false).ifPresent(this::keep);
        return lease;
    }

    private synchronized void keep(NodeLease lease) {
        lastRead.merge(lease.nodeId(), lease, (held, read) -> read.expiresAtMillis() > held.expiresAtMillis() ? read : held);
        observed = observed.stream()
            .map(m -> m.nodeId().equals(lease.nodeId()) && m.expiresAtMillis() < lease.expiresAtMillis() ? lease : m)
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    /**
     * Lists every node on the members index, live or not: one read.
     *
     * @return the node ids
     * @throws IOException if the index cannot be read
     */
    public Set<String> enrolledIds() throws IOException {
        final Optional<BlobRegister> index = container.readRegister(MEMBERS);
        return index.isPresent() ? MemberIds.decode(index.get()) : listedIds();
    }

    /**
     * Stops a node's lease naming epochs of its write log, once nothing in them is needed: for a node that is not live,
     * on its behalf, so its lease can be pruned like any other.
     *
     * <p>Only if the lease names exactly the epochs the caller checked and the node is still not live, by one swap: a
     * node that comes back renews the register first, and the swap is lost.
     *
     * @param nodeId the node
     * @param checked the epochs the caller found nothing needed in
     * @return true if the lease names no epochs afterwards
     * @throws IOException if the register cannot be read or written
     */
    public boolean forgetNodeLog(String nodeId, java.util.List<org.opensearch.serverless.nodelog.NodeLogEpoch> checked) throws IOException {
        final String name = LEASE_PREFIX + nodeId;
        final Optional<BlobRegister> register = container.readRegister(name);
        if (register.isEmpty()) {
            return true;
        }
        final NodeLease lease;
        try (InputStream in = register.get().value().streamInput()) {
            lease = NodeLease.fromStream(in);
        }
        if (lease.nodeLog().isEmpty()) {
            return true;
        }
        if (lease.nodeLog().equals(checked) == false || (lease.revoked() == false && lease.isExpiredAt(clock.getAsLong()) == false)) {
            return false;
        }
        return container.compareAndSwapRegister(name, register.get().generation(), lease.withNodeLog(java.util.List.of()).toBytes())
            .applied();
    }

    /** The lease this node last renewed, which {@link #current} includes while it is unexpired. */
    private volatile NodeLease ownLease;

    /** One member as a delta sees it: everything a lease says but when it runs out. */
    private record Member(String nodeId, String ephemeralId, String address, Set<String> roles, boolean revoked) {
        static Member of(NodeLease lease) {
            return new Member(lease.nodeId(), lease.ephemeralId(), lease.address(), lease.roles(), lease.revoked());
        }
    }

    /**
     * The members as last refreshed, and this node itself.
     *
     * <p>Itself even before a refresh has seen it: the snapshot is refreshed at most once a second, and a node
     * that had just started was missing from its own view until then -- so a search it coordinated found no
     * reader for a shard nobody owned, itself included, and answered 500. Added here rather than written into
     * the snapshot, so a refresh still reads the lease and subscribers still hear the join.
     */
    @Override
    public Set<NodeLease> current() {
        final Set<NodeLease> seen = observed;
        final NodeLease self = ownLease;
        if (self == null || self.isExpiredAt(clock.getAsLong())) {
            return seen;
        }
        for (NodeLease member : seen) {
            if (member.nodeId().equals(self.nodeId())) {
                return seen;
            }
        }
        final Set<NodeLease> withSelf = new LinkedHashSet<>(seen);
        withSelf.add(self);
        return java.util.Collections.unmodifiableSet(withSelf);
    }

    @Override
    public void subscribe(Consumer<MembershipDelta> listener) {
        listeners.add(listener);
    }

    @Override
    public Set<NodeLease> refresh() throws IOException {
        final long now = clock.getAsLong();
        final Set<NodeLease> live = new LinkedHashSet<>();
        final java.util.Map<String, Long> prunable = new java.util.LinkedHashMap<>();

        // The members index, and a listing only when there is none yet -- in which case the index is
        // written from that listing so the next refresh is a read.
        final Optional<BlobRegister> index = container.readRegister(MEMBERS);
        final Set<String> ids;
        if (index.isPresent()) {
            ids = MemberIds.decode(index.get());
            lastIndexGeneration = index.get().generation();
        } else {
            ids = listedIds();
            try {
                container.createRegisterIfAbsent(MEMBERS, MemberIds.encode(ids));
            } catch (Exception ignored) {
                // Another node may be writing it at the same moment; either copy is a full listing.
            }
        }
        // One node writes every live lease into the digest each third of a lifetime and reads them all to do it; the
        // rest take the leases from the digest, so the loop below finds them unexpired and reads nothing.
        final boolean writingDigest = writesDigest(now);
        if (writingDigest == false) {
            mergeDigest(ids, now);
        }
        for (String nodeId : ids) {
            // A register is NOT a plain blob: its bytes carry a generation frame ahead of the value,
            // so a lease written with compareAndSwapRegister must be read with readRegister. Reading it
            // with readBlob yields framed bytes that fail to parse — and, because the catch below
            // treats an unreadable lease as an absent one, that mistake presents as "no nodes exist"
            // rather than as an error. Found exactly that way.
            // A lease this node has already read and whose own stamp says it has not run out yet. Skipped,
            // and that is the whole saving: this loop was one register read per member on every refresh,
            // so a fleet of N nodes spent N reads each and N-squared between them, to be told that leases
            // renewed every third of a lifetime had not expired in the last half of one.
            //
            // Safe because an expiry only ever moves forward -- renewal writes now + ttl, and nothing
            // shortens it -- so a stamp still in the future cannot have become false. What it can miss is
            // a node that left cleanly or restarted at another address inside the remaining lifetime, and
            // neither is a safety question: this snapshot picks reader placements and renders _cat and
            // _nodes. Nothing that decides ownership consults it. The liveness oracle behind
            // ShardHeadStore reads the lease directly, and so does ShardRouter when it resolves an address
            // to forward to, precisely so that being wrong here costs a retry rather than a shard.
            final NodeLease known = lastRead.get(nodeId);
            final long ahead = digestIds.contains(nodeId) ? 0L : refreshAheadMillis();
            if (writingDigest == false && known != null && known.isExpiredAt(now + ahead) == false) {
                live.add(known);
                continue;
            }
            try {
                final Optional<BlobRegister> register = container.readRegister(LEASE_PREFIX + nodeId);
                if (register.isEmpty()) {
                    lastRead.remove(nodeId);
                    // Listed and gone: a clean leave whose index swap was lost. Pruned below.
                    if (index.isPresent()) {
                        final NodeLease marker = new NodeLease(nodeId, "", "", Set.of(), 0L);
                        final BlobRegisterCasResult claimed = container.createRegisterIfAbsent(LEASE_PREFIX + nodeId, marker.toBytes());
                        if (claimed.applied()) {
                            prunable.put(nodeId, claimed.currentGeneration());
                        }
                    }
                    continue;
                }
                try (InputStream in = register.get().value().streamInput()) {
                    final NodeLease lease = NodeLease.fromStream(in);
                    if (lease.isExpiredAt(now) == false) {
                        live.add(lease);
                        lastRead.put(nodeId, lease);
                    } else if (now - lease.expiresAtMillis() >= DEAD_LEASE_PRUNE_TTLS * ttlMillis && lease.nodeLog().isEmpty()) {
                        // Never one that still names epochs of its write log: it is the only place a successor
                        // finds them, so a shard of that node not yet taken would lose its unpublished records.
                        // Expired for many lifetimes. A slow node is expired for seconds; this is a node
                        // that is gone, and every refresh everywhere has been paying a read to confirm it.
                        // Pruned below, blob and index entry both. Recently expired leases are kept: the
                        // node may be slow rather than gone, and it renews the same register when it
                        // returns.
                        if (index.isPresent()) {
                            final BlobRegisterCasResult claimed = container.compareAndSwapRegister(
                                LEASE_PREFIX + nodeId,
                                register.get().generation(),
                                register.get().value()
                            );
                            if (claimed.applied()) {
                                prunable.put(nodeId, claimed.currentGeneration());
                            }
                        }
                    }
                }
                if (live.contains(lastRead.get(nodeId)) == false) {
                    // Expired, or read as something this pass did not accept. Forgotten, so the next
                    // refresh reads it again and sees a renewal the moment there is one.
                    lastRead.remove(nodeId);
                }
            } catch (IOException e) {
                if (known != null && known.isExpiredAt(now) == false) {
                    live.add(known); // read ahead of its stamp, which still holds
                    continue;
                }
                lastRead.remove(nodeId);
                // A lease being deleted underneath a read is normal, not exceptional. Skipping an
                // unreadable one is safe: it can only make us believe fewer nodes exist, and nothing
                // about safety depends on the member list.
            }
        }
        if (prunable.isEmpty() == false && index.isPresent()) {
            // The index was read BEFORE the leases were claimed. A renewal that loses to a claim must
            // swap the index even if already listed. If it swaps first our stale index CAS fails; if we
            // swap first it adds itself back. Unchanged renewals pay no extra index I/O.
            final Set<String> remaining = MemberIds.decode(index.get());
            remaining.removeAll(prunable.keySet());
            if (container.compareAndSwapRegister(MEMBERS, index.get().generation(), MemberIds.encode(remaining)).applied()
                && conditionalDeletes.getAsBoolean()) {
                for (var entry : prunable.entrySet()) {
                    try {
                        container.deleteRegisterIfUnchanged(LEASE_PREFIX + entry.getKey(), entry.getValue());
                    } catch (IOException e) {
                        // Already unlisted. A retained expired lease costs storage, never recurring reads.
                    }
                }
            }
        }
        lastRead.keySet().retainAll(ids);
        lastRefreshedAt = now;
        if (writingDigest) {
            writeDigest(live, now);
        }

        final Set<NodeLease> previous = observed;
        // By member, not by lease: a renewal moves only the expiry, and a lease compared whole made every renewal read
        // here a departure and a join of the same live process, about once a lifetime per peer.
        final Set<Member> liveMembers = new HashSet<>();
        live.forEach(lease -> liveMembers.add(Member.of(lease)));
        final Set<Member> previousMembers = new HashSet<>();
        previous.forEach(lease -> previousMembers.add(Member.of(lease)));
        final Set<NodeLease> joined = new HashSet<>();
        for (NodeLease lease : live) {
            if (previousMembers.contains(Member.of(lease)) == false) {
                joined.add(lease);
            }
        }
        final Set<NodeLease> left = new HashSet<>();
        for (NodeLease lease : previous) {
            if (liveMembers.contains(Member.of(lease)) == false) {
                left.add(lease);
            }
        }
        observed = Set.copyOf(live);

        final MembershipDelta delta = new MembershipDelta(joined, left);
        if (delta.isEmpty() == false) {
            for (Consumer<MembershipDelta> listener : listeners) {
                listener.accept(delta);
            }
        }
        return observed;
    }

    /**
     * Whether this node writes the digest on this refresh: it holds a live lease, no member live at the last refresh
     * has a lower id, and a third of a lifetime has passed since it last wrote. Two nodes that both think so for a moment
     * each write a correct digest; the swap makes one of them a no-op.
     */
    private boolean writesDigest(long now) {
        final NodeLease self = ownLease;
        if (self == null || self.isExpiredAt(now) || (digestWrittenAt != Long.MIN_VALUE && now - digestWrittenAt < ttlMillis / 3)) {
            return false;
        }
        for (NodeLease member : observed) {
            // Live at the last refresh, judged with a lifetime of slack: the copy held may have run out since without the
            // node having gone, and a second writer reads every lease for nothing. A writer that did go is replaced
            // within a lifetime or so, during which readers read leases one by one.
            if (member.revoked() == false && now - member.expiresAtMillis() < ttlMillis && member.nodeId().compareTo(self.nodeId()) < 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * How far ahead of its stamp a lease this node read itself is read again: the longest gap between refreshes (a
     * renewal interval plus jitter). Digest copies are not, which would bring back a read per member; the digest is.
     */
    private long refreshAheadMillis() {
        return ttlMillis * 2 / 5;
    }

    /**
     * Takes from the digest every listed lease later than the copy held. Read only when a lease the last digest held
     * has run out here, since that is when a newer digest saves a read, and at most once a tenth of a lifetime. A node
     * the digest did not name, a new or a dead one, is read directly as before.
     */
    private void mergeDigest(Set<String> ids, long now) {
        // Due when some lease would otherwise be read: while no digest covers anything any, and after that only one it named.
        boolean due = false;
        for (String nodeId : digestIds.isEmpty() ? ids : digestIds) {
            final NodeLease held = lastRead.get(nodeId);
            if (ids.contains(nodeId) && (held == null || held.isExpiredAt(now + refreshAheadMillis()))) {
                due = true;
                break;
            }
        }
        if (due == false || (digestReadAt != Long.MIN_VALUE && now - digestReadAt < ttlMillis / 10)) {
            return;
        }
        digestReadAt = now;
        try {
            final Optional<BlobRegister> register = container.readRegister(LeaseDigest.NAME);
            if (register.isEmpty()) {
                digestIds = Set.of();
                return;
            }
            final Set<String> named = new HashSet<>();
            for (NodeLease lease : LeaseDigest.decode(register.get().value()).leases()) {
                if (ids.contains(lease.nodeId()) == false || lease.isExpiredAt(now)) {
                    continue;
                }
                named.add(lease.nodeId());
                lastRead.merge(
                    lease.nodeId(),
                    lease,
                    (held, digested) -> digested.expiresAtMillis() > held.expiresAtMillis() ? digested : held
                );
            }
            digestIds = Set.copyOf(named);
        } catch (Exception e) {
            // An unreadable digest is no digest: every lease is read one by one, as before there was one.
            digestIds = Set.of();
        }
    }

    /** Writes what this refresh read, against whatever digest is stored; losing the swap means another node wrote. */
    private void writeDigest(Set<NodeLease> live, long now) {
        digestWrittenAt = now;
        // What it wrote is what it would read back.
        digestReadAt = now;
        final Set<String> written = new HashSet<>();
        for (NodeLease lease : live) {
            written.add(lease.nodeId());
        }
        digestIds = Set.copyOf(written);
        try {
            final org.opensearch.core.common.bytes.BytesReference value = LeaseDigest.encode(now, live);
            final Optional<BlobRegister> current = container.readRegister(LeaseDigest.NAME);
            if (current.isEmpty()) {
                container.createRegisterIfAbsent(LeaseDigest.NAME, value);
            } else {
                container.compareAndSwapRegister(LeaseDigest.NAME, current.get().generation(), value);
            }
        } catch (Exception e) {
            // Readers fall back to the leases themselves once the stamps they hold run out.
        }
    }

    @Override
    public void close() {
        listeners.clear();
    }
}
