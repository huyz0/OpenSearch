/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.transport;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.serverless.membership.NodeLease;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.ConnectionProfile;
import org.opensearch.transport.Transport;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportRequestOptions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A node that has joined tells its peers, and a peer that does not hold that incarnation reads its lease.
 *
 * <p>Without it a join goes unseen in a peer's background view until the peer's next membership refresh, a renewal
 * interval later, and a restart under the same id until the old incarnation's copy runs out, up to a lifetime. The
 * announce is advisory: nothing that decides ownership consults the view, and a peer that misses it converges as before.
 * It costs a peer one lease read a join, the read its refresh would have made anyway, and none while nothing joins.
 * Announces for unknown nodes inside {@link #GAP_MILLIS} of a read are read together when the gap ends, so a fleet that
 * starts together costs each node one round of reads a gap.
 */
public final class LeaseAnnounce {

    private static final Logger LOG = LogManager.getLogger(LeaseAnnounce.class);

    /** The most peers a joiner announces to, and the most joiners a peer queues: a cluster's most members. */
    static final int MAX_ANNOUNCE = 1024;
    /** How many announces a joiner has in flight at once. */
    static final int WORKERS = 8;
    /** How long one announce waits for its answer, connecting included. */
    static final TimeValue SEND_TIMEOUT = TimeValue.timeValueMillis(500);
    /** The fewest milliseconds between two reads announces asked for. */
    static final long GAP_MILLIS = 1_000L;
    /** How long a joiner waits before telling again the peers that did not answer: 1 s, then 2 s more. */
    static final long[] RETRY_WAITS_MILLIS = { 1_000L, 2_000L };

    private final ShardRouter router;
    private final java.util.function.LongSupplier nanos;
    /** When announces last made a read, in {@link System#nanoTime} terms, or MIN_VALUE before the first. */
    private long readAtNanos = Long.MIN_VALUE;
    /** Joiners announced inside the gap, read together when it ends. */
    private final Set<String> pending = new LinkedHashSet<>();
    private boolean readQueued;

    LeaseAnnounce(ShardRouter router) {
        this(router, System::nanoTime);
    }

    LeaseAnnounce(ShardRouter router, java.util.function.LongSupplier nanos) {
        this.router = router;
        this.nanos = nanos;
    }

    /**
     * Returns the announce for a node. The node must have started, since its router is built then.
     *
     * @param node the node
     * @return the announce
     */
    public static LeaseAnnounce of(org.opensearch.serverless.node.NodeContext node) {
        return new LeaseAnnounce(ShardRouter.of(node));
    }

    /** Registers the handler that answers joiners. Called once, at startup, after the router's own. */
    public void registerHandlers() {
        router.transportService.registerRequestHandler(
            LeaseAnnounceRequest.ACTION,
            ThreadPool.Names.MANAGEMENT,
            LeaseAnnounceRequest::new,
            this::handle
        );
    }

    void handle(LeaseAnnounceRequest request, TransportChannel channel, org.opensearch.tasks.Task task) throws Exception {
        router.requireMac(LeaseAnnounceRequest.ACTION, request);
        channel.sendResponse(new LeaseAnnounceResponse(onAnnounce(request.nodeId(), request.ephemeralId())));
    }

    /**
     * Answers an announce: reads the joiner's lease unless the view holds that incarnation live, at most once a gap.
     *
     * @return whether the lease was read now; false when held, or queued for when the gap ends
     */
    boolean onAnnounce(String nodeId, String ephemeralId) {
        final MetadataPlane plane = router.plane.get();
        if (plane == null || holds(plane, nodeId, ephemeralId)) {
            return false;
        }
        synchronized (this) {
            final long now = nanos.getAsLong();
            final long waitNanos = readAtNanos == Long.MIN_VALUE ? 0L : TimeUnit.MILLISECONDS.toNanos(GAP_MILLIS) - (now - readAtNanos);
            if (waitNanos > 0L || readQueued) {
                if (pending.size() < MAX_ANNOUNCE) {
                    pending.add(nodeId);
                }
                if (readQueued == false) {
                    readQueued = true;
                    router.transportService.getThreadPool()
                        .schedule(() -> readPending(plane), TimeValue.timeValueNanos(Math.max(0L, waitNanos)), ThreadPool.Names.GENERIC);
                }
                return false;
            }
            readAtNanos = now;
        }
        return plane.membership().learn(List.of(nodeId)) > 0;
    }

    /**
     * Reads what was queued, leaving out what a refresh read meanwhile. The gap is counted from when the read ends, and
     * what arrived during it waits one more gap, so reads never overlap.
     */
    private void readPending(MetadataPlane plane) {
        final List<String> ids;
        synchronized (this) {
            ids = List.copyOf(pending);
            pending.clear();
        }
        try {
            plane.membership().learn(ids.stream().filter(id -> holdsAny(plane, id) == false).toList());
        } finally {
            synchronized (this) {
                readAtNanos = nanos.getAsLong();
                if (pending.isEmpty()) {
                    readQueued = false;
                } else {
                    router.transportService.getThreadPool()
                        .schedule(() -> readPending(plane), TimeValue.timeValueMillis(GAP_MILLIS), ThreadPool.Names.GENERIC);
                }
            }
        }
    }

    /** Whether the view holds a live copy of a node's lease newer than when it was queued: any, since it was unknown then. */
    private static boolean holdsAny(MetadataPlane plane, String nodeId) {
        final long now = plane.clock().getAsLong();
        return plane.membership().current().stream().anyMatch(l -> l.nodeId().equals(nodeId) && l.isExpiredAt(now) == false);
    }

    private static boolean holds(MetadataPlane plane, String nodeId, String ephemeralId) {
        final long now = plane.clock().getAsLong();
        return plane.membership()
            .current()
            .stream()
            .anyMatch(
                l -> l.nodeId().equals(nodeId) && ephemeralId.equals(l.ephemeralId()) && l.revoked() == false && l.isExpiredAt(now) == false
            );
    }

    /** Tells every live peer this node has joined, on a thread of its own: a slow peer never holds up start-up. */
    public void announceInBackground() {
        router.transportService.getThreadPool().generic().execute(() -> {
            try {
                announce();
            } catch (Exception e) {
                LOG.debug("Peers see this node at their next refresh (error_type={})", e.getClass().getSimpleName());
            }
        });
    }

    /**
     * Tells up to {@link #MAX_ANNOUNCE} live peers, from {@link #WORKERS} threads, starting at this node's own place among
     * them so no peer is always first, and tells again after each of {@link #RETRY_WAITS_MILLIS} those that did not
     * answer. A peer that answered with an error, one without the action among them, is not told again.
     *
     * @return how many peers read this node's lease because of it
     * @throws Exception if the membership cannot be read
     */
    public int announce() throws Exception {
        final MetadataPlane plane = router.plane.get();
        if (plane == null) {
            return 0;
        }
        final String self = router.node.localNode().getId();
        if (plane.membership().isEnrolled(self) == false) {
            // Not on the members index yet: a peer that learned it would drop it at its next refresh as a departure.
            return 0;
        }
        final String ephemeralId = router.node.localNode().getEphemeralId();
        // A node that has not read the fleet yet knows no peers: one refresh, which its first renewal would make anyway.
        plane.membership().refreshIfOlderThan(Math.max(1_000L, plane.leaseTtlMillis() / 3));
        final long now = plane.clock().getAsLong();
        final List<String> peers = new ArrayList<>(
            plane.membership()
                .current()
                .stream()
                .filter(l -> l.nodeId().equals(self) == false && l.revoked() == false && l.isExpiredAt(now) == false)
                .sorted(Comparator.comparing(NodeLease::nodeId))
                .limit(MAX_ANNOUNCE)
                .map(NodeLease::nodeId)
                .toList()
        );
        if (peers.isEmpty()) {
            return 0;
        }
        Collections.rotate(peers, -Math.floorMod(self.hashCode(), peers.size()));
        final LeaseAnnounceRequest request = new LeaseAnnounceRequest(self, ephemeralId);
        int read = 0;
        List<String> open = peers;
        for (int round = 0; round <= RETRY_WAITS_MILLIS.length && open.isEmpty() == false; round++) {
            if (round > 0) {
                Thread.sleep(RETRY_WAITS_MILLIS[round - 1]);
            }
            final Set<String> connected = new java.util.HashSet<>();
            router.transportService.getConnectionManager().getAllConnectedNodes().forEach(n -> connected.add(n.getId()));
            final Boolean[] answers = sendAll(open, request, connected);
            final List<String> unanswered = new ArrayList<>();
            for (int i = 0; i < answers.length; i++) {
                if (answers[i] == null) {
                    unanswered.add(open.get(i));
                } else if (answers[i]) {
                    read++;
                }
            }
            open = unanswered;
        }
        return read;
    }

    /** Sends to every peer from up to {@link #WORKERS} threads; an answer each, or null for none. */
    private Boolean[] sendAll(List<String> peers, LeaseAnnounceRequest request, Set<String> connected) throws InterruptedException {
        final Boolean[] answers = new Boolean[peers.size()];
        final AtomicInteger next = new AtomicInteger();
        final int workers = Math.min(WORKERS, peers.size());
        final CountDownLatch done = new CountDownLatch(workers);
        for (int w = 0; w < workers; w++) {
            router.transportService.getThreadPool().generic().execute(() -> {
                try {
                    for (int i = next.getAndIncrement(); i < answers.length; i = next.getAndIncrement()) {
                        answers[i] = tell(peers.get(i), request, connected.contains(peers.get(i)));
                    }
                } finally {
                    done.countDown();
                }
            });
        }
        done.await();
        return answers;
    }

    /**
     * Tells one peer; its answer, or null for none. A peer this node is not already connected to is told over a
     * single-channel connection closed after the answer, so a joiner neither keeps a connection to every node of the fleet
     * nor opens the full set of channels a pooled one takes.
     */
    private Boolean tell(String nodeId, LeaseAnnounceRequest request, boolean wasConnected) {
        try {
            final Optional<DiscoveryNode> peer = router.describe(nodeId);
            if (peer.isEmpty()) {
                return false;
            }
            if (wasConnected) {
                return router.send(peer.get(), LeaseAnnounceRequest.ACTION, request, LeaseAnnounceResponse::new, SEND_TIMEOUT).read();
            }
            final ConnectionProfile oneChannel = ConnectionProfile.buildSingleChannelProfile(
                TransportRequestOptions.Type.REG,
                SEND_TIMEOUT,
                SEND_TIMEOUT,
                null,
                false
            );
            try (Transport.Connection connection = router.transportService.openConnection(peer.get(), oneChannel)) {
                return router.send(connection, LeaseAnnounceRequest.ACTION, request, LeaseAnnounceResponse::new, SEND_TIMEOUT).read();
            }
        } catch (Exception e) {
            return answered(e) ? Boolean.FALSE : null;
        }
    }

    /**
     * Whether a failed call was answered: the peer replied, with an error, as one without the action or refusing the
     * signature does. Not reaching it, losing the message and waiting past the timeout are no answer, and are tried again.
     */
    static boolean answered(Exception e) {
        return (e instanceof java.io.IOException
            || e instanceof org.opensearch.transport.ConnectTransportException
            || e instanceof org.opensearch.transport.ReceiveTimeoutTransportException
            || e instanceof org.opensearch.transport.SendRequestTransportException
            || e instanceof org.opensearch.node.NodeClosedException) == false;
    }
}
