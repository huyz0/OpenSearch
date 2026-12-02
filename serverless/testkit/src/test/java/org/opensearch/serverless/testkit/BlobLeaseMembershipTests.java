/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.testkit;

import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.fs.FsBlobContainer;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.serverless.membership.BlobLeaseMembership;
import org.opensearch.serverless.membership.MembershipDelta;
import org.opensearch.serverless.membership.NodeLease;
import org.opensearch.test.OpenSearchTestCase;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Membership as a derived view over leases.
 *
 * <p>The clock is injected rather than slept on: a test that sleeps for a TTL is slow and flaky, and
 * these assertions are about ordering against a clock, not about real time.
 */
public class BlobLeaseMembershipTests extends OpenSearchTestCase {

    private static final long TTL = 30_000L;

    private FsBlobContainer container(Path dir) throws Exception {
        final FsBlobStore store = new FsBlobStore(1024, dir, false);
        return new FsBlobContainer(store, BlobPath.cleanPath(), dir);
    }

    private static NodeLease lease(String id, String... roles) {
        return new NodeLease(id, id + "-eph", "127.0.0.1:9300", Set.of(roles), 0L);
    }

    public void testNonpositiveLeaseTtlIsRefused() throws Exception {
        try (var store = new FsBlobStore(1024, createTempDir(), false)) {
            final var container = store.blobContainer(BlobPath.cleanPath());
            for (long ttl : new long[] { 0L, -1L, Long.MIN_VALUE }) {
                expectThrows(IllegalArgumentException.class, () -> new BlobLeaseMembership(container, () -> 1_000L, ttl));
            }
        }
    }

    /**
     * Two takers revoking one dead node's lease at once are both told it is revoked.
     *
     * <p>Every survivor taking a dead node's shards revokes its lease first, and they all read the same unrevoked
     * lease. The first swap lands; every other one lost the swap and was answered "alive after all" -- so all but one
     * of the dead node's shards were refused and waited for a later request. The hook runs one taker's whole
     * revocation inside the other's read, so the second swap loses every time.
     */
    public void testAConcurrentRevocationOfADeadLeaseIsNotMistakenForALiveOne() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final HookedBlobStore store = new HookedBlobStore(new FsBlobStore(1024, createTempDir(), false));
        final BlobLeaseMembership owner = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        owner.renew(lease("dying"));
        now.addAndGet(2 * TTL);

        final BlobLeaseMembership first = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        final BlobLeaseMembership second = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        final java.util.concurrent.atomic.AtomicBoolean firstRevoked = new java.util.concurrent.atomic.AtomicBoolean();
        store.onNextRegisterRead(
            "",
            BlobLeaseMembership.LEASE_PREFIX + "dying",
            () -> firstRevoked.set(first.revoke("dying", "dying-eph"))
        );

        assertTrue("the second taker: the lease is revoked, by whoever got there first", second.revoke("dying", "dying-eph"));
        assertTrue("the hook ran the first taker inside the second's read", store.fired());
        assertTrue("and the first taker revoked it", firstRevoked.get());
    }

    public void testRenewalBeforePruningClaimsTheLeaseSurvives() throws Exception {
        assertRenewalSurvivesPruning(false, false);
    }

    public void testRenewalAfterPruningClaimsTheLeaseSurvives() throws Exception {
        assertRenewalSurvivesPruning(true, false);
    }

    public void testRenewalAfterPruningClaimsAMissingLeaseSurvives() throws Exception {
        assertRenewalSurvivesPruning(true, true);
    }

    private void assertRenewalSurvivesPruning(boolean afterClaim, boolean missing) throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        try (HookedBlobStore store = new HookedBlobStore(new FsBlobStore(1024, createTempDir(), false))) {
            final var c = store.blobContainer(BlobPath.cleanPath());
            final BlobLeaseMembership owner = new BlobLeaseMembership(c, now::get, TTL);
            final BlobLeaseMembership observer = new BlobLeaseMembership(c, now::get, TTL).conditionalDeletes(() -> true);
            owner.renew(lease("returning", "search"));
            now.addAndGet((BlobLeaseMembership.DEAD_LEASE_PRUNE_TTLS + 2) * TTL);
            if (missing) {
                c.deleteBlobsIgnoringIfNotExists(List.of(BlobLeaseMembership.LEASE_PREFIX + "returning"));
            }
            final Runnable renew = () -> {
                try {
                    owner.renew(lease("returning", "search"));
                } catch (java.io.IOException e) {
                    throw new AssertionError(e);
                }
            };
            if (afterClaim) {
                store.onNextRegisterSwap("", BlobLeaseMembership.MEMBERS, renew);
            } else {
                store.onNextRegisterRead("", BlobLeaseMembership.LEASE_PREFIX + "returning", renew);
            }
            observer.refresh();
            assertTrue(store.fired());
            assertTrue("renewed lease must survive cleanup", observer.read("returning").orElseThrow().expiresAtMillis() > now.get());
            assertEquals(Set.of("returning"), observer.refresh().stream().map(NodeLease::nodeId).collect(Collectors.toSet()));
        }
    }

    public void testReleaseDoesNotEraseAConcurrentRestart() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        try (HookedBlobStore store = new HookedBlobStore(new FsBlobStore(1024, createTempDir(), false))) {
            final var c = store.blobContainer(BlobPath.cleanPath());
            final BlobLeaseMembership old = new BlobLeaseMembership(c, now::get, TTL).conditionalDeletes(() -> true);
            final BlobLeaseMembership restarted = new BlobLeaseMembership(c, now::get, TTL);
            old.renew(lease("node-a", "search"));
            store.onNextRegisterSwap("", BlobLeaseMembership.MEMBERS, () -> {
                try {
                    restarted.renew(new NodeLease("node-a", "new-process", "127.0.0.1:9300", Set.of("search"), 0L));
                } catch (java.io.IOException e) {
                    throw new AssertionError(e);
                }
            });
            old.release("node-a");
            assertTrue(store.fired());
            assertEquals("new-process", restarted.read("node-a").orElseThrow().ephemeralId());
            assertEquals(1, new BlobLeaseMembership(c, now::get, TTL).refresh().size());
        }
    }

    public void testUnverifiedConditionalDeletesRetainOnlyAnUnlistedExpiredLease() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final var c = container(createTempDir());
        final BlobLeaseMembership membership = new BlobLeaseMembership(c, now::get, TTL);
        membership.renew(lease("old"));
        now.addAndGet((BlobLeaseMembership.DEAD_LEASE_PRUNE_TTLS + 2) * TTL);
        assertTrue(membership.refresh().isEmpty());
        assertTrue(membership.read("old").isPresent());
        assertFalse(c.readRegister(BlobLeaseMembership.MEMBERS).orElseThrow().value().utf8ToString().contains("old"));
        membership.renew(lease("old"));
        assertEquals(1, membership.refresh().size());
    }

    public void testRenewMakesANodeVisible() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final BlobLeaseMembership membership = new BlobLeaseMembership(container(createTempDir()), now::get, TTL);

        assertEquals("nothing should be visible before any renewal", Set.of(), membership.refresh());

        membership.renew(lease("node-a", "ingest"));
        final Set<NodeLease> live = membership.refresh();

        assertEquals("exactly one node should be visible", 1, live.size());
        final NodeLease seen = live.iterator().next();
        assertEquals("node-a", seen.nodeId());
        assertEquals(Set.of("ingest"), seen.roles());
        assertEquals("expiry must be stamped at now + ttl", 31_000L, seen.expiresAtMillis());
    }

    public void testAnExpiredLeaseDisappearsWithoutAnyDeletion() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final BlobLeaseMembership membership = new BlobLeaseMembership(container(createTempDir()), now::get, TTL);
        membership.renew(lease("node-a", "search"));
        assertEquals(1, membership.refresh().size());

        // One millisecond before expiry: still alive.
        now.set(30_999L);
        assertEquals("a lease must not expire early", 1, membership.refresh().size());

        // At expiry: gone. Nothing deleted the blob — liveness is a function of the clock.
        now.set(31_000L);
        assertEquals("an expired lease must not be reported live", 0, membership.refresh().size());
    }

    public void testRenewalExtendsLifeAndAdvancesTheRegisterGeneration() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final FsBlobContainer c = container(createTempDir());
        final BlobLeaseMembership membership = new BlobLeaseMembership(c, now::get, TTL);

        membership.renew(lease("node-a", "ingest"));
        final long firstGeneration = c.readRegister(BlobLeaseMembership.LEASE_PREFIX + "node-a").orElseThrow().generation();

        now.set(20_000L);
        membership.renew(lease("node-a", "ingest"));
        final long secondGeneration = c.readRegister(BlobLeaseMembership.LEASE_PREFIX + "node-a").orElseThrow().generation();

        assertTrue("CAS generation must advance on renewal, or a stale writer could not be detected", secondGeneration > firstGeneration);

        // Past the ORIGINAL expiry but within the renewed one.
        now.set(31_000L);
        assertEquals("renewal did not extend the lease", 1, membership.refresh().size());
    }

    public void testTwoNodesAreBothVisibleAndReleaseIsImmediate() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final BlobLeaseMembership membership = new BlobLeaseMembership(container(createTempDir()), now::get, TTL);

        membership.renew(lease("node-a", "ingest"));
        membership.renew(lease("node-b", "search"));

        final Set<String> ids = membership.refresh().stream().map(NodeLease::nodeId).collect(Collectors.toSet());
        assertEquals(Set.of("node-a", "node-b"), ids);

        // A clean shutdown does not make peers wait out a TTL.
        membership.release("node-b");
        assertEquals(Set.of("node-a"), membership.refresh().stream().map(NodeLease::nodeId).collect(Collectors.toSet()));
    }

    public void testSubscribersSeeJoinsAndLeaves() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final BlobLeaseMembership membership = new BlobLeaseMembership(container(createTempDir()), now::get, TTL);
        final List<MembershipDelta> deltas = new ArrayList<>();
        membership.subscribe(deltas::add);

        membership.renew(lease("node-a", "ingest"));
        membership.refresh();
        assertEquals("a join should have been reported", 1, deltas.size());
        assertEquals(1, deltas.get(0).joined().size());
        assertEquals(0, deltas.get(0).left().size());

        // An unchanged refresh must not produce a delta — otherwise polling is pure noise.
        membership.refresh();
        assertEquals("an unchanged refresh must not notify", 1, deltas.size());

        now.set(31_000L);
        membership.refresh();
        assertEquals("an expiry should have been reported", 2, deltas.size());
        assertEquals(1, deltas.get(1).left().size());
        assertEquals("node-a", deltas.get(1).left().iterator().next().nodeId());
    }

    /**
     * A peer's renewal, read once the observer's copy of its lease ran out, is no departure and no join: the same process
     * is still there. Comparing whole leases reported one of each about once a lifetime per peer with nobody leaving, and
     * every departure count built on it moved constantly. A restart, a new process under the same id, still is both.
     */
    public void testARenewalIsNotADepartureButARestartIs() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final Path dir = createTempDir();
        final BlobLeaseMembership observer = new BlobLeaseMembership(container(dir), now::get, TTL);
        final BlobLeaseMembership peer = new BlobLeaseMembership(container(dir), now::get, TTL);
        final List<MembershipDelta> deltas = new ArrayList<>();
        observer.subscribe(deltas::add);
        peer.renew(lease("peer", "search"));
        observer.refresh();
        assertEquals(1, deltas.size());

        // The peer renews every third of a lifetime; the observer reads it again only once its copy has run out.
        now.addAndGet(TTL / 3);
        peer.renew(lease("peer", "search"));
        now.addAndGet(TTL / 3);
        peer.renew(lease("peer", "search"));
        now.set(1_000L + TTL + 1);
        assertEquals(1, observer.refresh().size());
        assertEquals("a renewal is neither a departure nor a join: " + deltas, 1, deltas.size());

        // A restart under the same id is a new process: the old one left and the new one joined.
        now.addAndGet(TTL + 1);
        peer.renew(new NodeLease("peer", "peer-restarted", "127.0.0.1:9300", Set.of("search"), 0L));
        observer.refresh();
        assertEquals(2, deltas.size());
        assertEquals("peer-eph", deltas.get(1).left().iterator().next().ephemeralId());
        assertEquals("peer-restarted", deltas.get(1).joined().iterator().next().ephemeralId());
    }

    /**
     * A refresh does not re-read a lease whose own stamp says it cannot have run out.
     *
     * <p><b>The cost this pins.</b> The loop read one register per member on every refresh, and a request
     * path refreshes at half a lease. So each node spent one read per other node every few seconds, which
     * across the fleet is quadratic in its size — paid to be told that leases renewed every third of a
     * lifetime had not expired within half of one. An expiry only ever moves forward, so a stamp still in
     * the future cannot have become false, and the read is skipped.
     *
     * <p>Counted through a store that records requests, because the claim is a number.
     */
    public void testARefreshDoesNotRereadLeasesThatCannotHaveExpired() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final CountingBlobStore store = new CountingBlobStore(new FsBlobStore(1024, createTempDir(), false));
        final BlobLeaseMembership membership = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        for (int i = 0; i < 5; i++) {
            membership.renew(lease("node-" + i));
        }

        // The first refresh has nothing remembered and reads every one of them.
        store.reset();
        assertEquals(5, membership.refresh().size());
        final long cold = store.registerReads();

        // The second, a moment later, reads only the members index.
        store.reset();
        assertEquals(5, membership.refresh().size());
        final long warm = store.registerReads();

        logger.info("membership: a cold refresh over 5 members read {} registers, a warm one read {}", cold, warm);
        assertTrue("a cold refresh must read a lease per member: " + cold, cold >= 5);
        assertEquals("a warm refresh must read the members index and nothing else", 1, warm);

        // And once the leases have run out by their own stamps, it reads them again rather than trusting
        // what it remembered -- which is what lets a node that renewed come back, and one that did not go.
        now.addAndGet(TTL + 1);
        store.reset();
        assertTrue("every lease has expired, so none is live", membership.refresh().isEmpty());
        assertTrue("and each must have been read again: " + store.registerReads(), store.registerReads() >= 5);
    }

    /**
     * A refresh reads again a lease whose remembered copy runs out before the next refresh is due (a third of a
     * lifetime), so between refreshes the snapshot never holds a run-out copy of a node that is renewing. A run-out
     * copy sends every caller that checks liveness from the snapshot (forwarding, reader validation) to read the lease
     * itself, once per call, until the next refresh: with a 60 s lease that window is 20 s.
     */
    public void testARefreshRereadsALeaseThatRunsOutBeforeTheNextRefresh() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final CountingBlobStore store = new CountingBlobStore(new FsBlobStore(1024, createTempDir(), false));
        final BlobLeaseMembership peer = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        final BlobLeaseMembership membership = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        peer.renew(lease("peer"));
        assertEquals(1, membership.refresh().size());

        // The peer renews on its own schedule; this node's copy is from the first read.
        now.addAndGet(TTL / 3);
        peer.renew(lease("peer"));
        now.addAndGet(TTL / 3 + 1);
        store.reset();
        membership.refresh();
        assertEquals("the members index, the digest (absent) and the lease, read again because it runs out soon", 3, store.registerReads());

        // At the moment the first copy would have run out, the snapshot holds the renewed one.
        now.addAndGet(TTL / 3);
        final long at = now.get();
        assertTrue(
            "a renewing peer is live in the snapshot without another refresh",
            membership.current().stream().anyMatch(l -> l.nodeId().equals("peer") && l.isExpiredAt(at) == false)
        );
    }

    /**
     * A direct read that finds a live lease the snapshot holds a run-out copy of keeps the newer copy, so callers that
     * start from the snapshot stop reading the lease one call at a time until the next refresh.
     */
    public void testAFreshDirectReadReplacesARunOutCopyInTheSnapshot() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final CountingBlobStore store = new CountingBlobStore(new FsBlobStore(1024, createTempDir(), false));
        final BlobLeaseMembership peer = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        final BlobLeaseMembership membership = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        peer.renew(lease("peer"));
        membership.refresh();
        now.addAndGet(TTL / 2);
        peer.renew(lease("peer"));
        now.addAndGet(TTL / 2 + 1);
        final long at = now.get();
        assertTrue("the snapshot's copy has run out", membership.current().stream().allMatch(l -> l.isExpiredAt(at)));

        store.reset();
        assertTrue(membership.readAndKeep("peer").isPresent());
        assertEquals(1, store.registerReads());
        assertTrue(
            "the renewed copy is now the snapshot's",
            membership.current().stream().anyMatch(l -> l.nodeId().equals("peer") && l.isExpiredAt(at) == false)
        );

    }

    /**
     * A node learned by name is read once and is in the snapshot at once: a joiner nobody had seen, and a restart under
     * the same id whose old incarnation's copy had not run out, which a refresh would have kept.
     */
    public void testALearnedNodeIsReadOnceAndReplacesWhatTheSnapshotHeld() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final CountingBlobStore store = new CountingBlobStore(new FsBlobStore(1024, createTempDir(), false));
        final BlobLeaseMembership joiner = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        final BlobLeaseMembership membership = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        final List<MembershipDelta> heard = new ArrayList<>();
        membership.subscribe(heard::add);
        membership.refresh();
        joiner.renew(lease("joiner"));

        store.reset();
        assertEquals(1, membership.learn(List.of("joiner")));
        assertEquals("one read of the joiner's lease, and nothing else", 1, store.registerReads());
        assertEquals(1L, store.total());
        assertTrue(membership.current().stream().anyMatch(l -> l.nodeId().equals("joiner")));
        assertEquals(1, heard.size());
        assertEquals(Set.of("joiner"), heard.get(0).joined().stream().map(NodeLease::nodeId).collect(Collectors.toSet()));
        store.reset();
        assertTrue("the next refresh does not read it again", membership.refresh().stream().anyMatch(l -> l.nodeId().equals("joiner")));
        assertEquals("the index alone", 1, store.registerReads());

        // A restart under the same id, while the copy of the old incarnation is still live.
        now.addAndGet(TTL / 10);
        final BlobLeaseMembership restarted = new BlobLeaseMembership(store.blobContainer(BlobPath.cleanPath()), now::get, TTL);
        restarted.renew(new NodeLease("joiner", "joiner-eph-2", "127.0.0.1:9300", Set.of(), 0L));
        membership.refresh();
        assertTrue("a refresh keeps the old copy", membership.current().stream().anyMatch(l -> l.ephemeralId().equals("joiner-eph")));
        heard.clear();
        assertEquals(1, membership.learn(List.of("joiner")));
        assertEquals(
            Set.of("joiner-eph-2"),
            membership.current().stream().filter(l -> l.nodeId().equals("joiner")).map(NodeLease::ephemeralId).collect(Collectors.toSet())
        );
        assertEquals(1, heard.size());
        assertEquals(Set.of("joiner-eph"), heard.get(0).left().stream().map(NodeLease::ephemeralId).collect(Collectors.toSet()));

        // Nothing there, or nothing live: nothing learned, nothing told.
        heard.clear();
        assertEquals(0, membership.learn(List.of("nobody")));
        assertTrue(heard.isEmpty());
    }

    /**
     * A node that stops renewing still leaves the snapshot, on the schedule its own lease describes.
     *
     * <p>The saving is that an unexpired lease is not re-read. What must not follow is that a dead node
     * lives forever in the snapshot because nobody looks again — so the memory is bounded by the stamp it
     * came with, and expiry is still expiry.
     */
    public void testANodeThatStopsRenewingStillLeaves() throws Exception {
        final AtomicLong now = new AtomicLong(1_000L);
        final BlobLeaseMembership membership = new BlobLeaseMembership(container(createTempDir()), now::get, TTL);
        membership.renew(lease("stays"));
        membership.renew(lease("goes"));
        assertEquals(2, membership.refresh().size());

        // Half a lifetime on, both are still believed live without a read.
        now.addAndGet(TTL / 2);
        assertEquals(2, membership.refresh().size());

        // Past the lifetime, one renews and the other does not.
        now.addAndGet(TTL);
        membership.renew(lease("stays"));
        final Set<String> live = membership.refresh().stream().map(NodeLease::nodeId).collect(Collectors.toSet());
        assertEquals("only the node still renewing may remain", Set.of("stays"), live);
    }

    public void testLeaseSurvivesASerializationRoundTrip() throws Exception {
        final NodeLease original = new NodeLease("node-x", "eph-7", "10.0.0.4:9300", Set.of("ingest", "search"), 12_345L);
        final NodeLease parsed = NodeLease.fromStream(new ByteArrayInputStream(BytesToArray(original)));
        assertEquals(original, parsed);
        assertEquals(Set.of("ingest", "search"), parsed.roles());
    }

    private static byte[] BytesToArray(NodeLease lease) throws Exception {
        return org.opensearch.core.common.bytes.BytesReference.toBytes(lease.toBytes());
    }
}
