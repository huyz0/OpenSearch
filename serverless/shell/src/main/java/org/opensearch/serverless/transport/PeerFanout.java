/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.transport;

import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.io.stream.Writeable;
import org.opensearch.core.transport.TransportResponse;
import org.opensearch.serverless.membership.NodeLease;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.transport.ConnectionProfile;
import org.opensearch.transport.Transport;
import org.opensearch.transport.TransportRequest;
import org.opensearch.transport.TransportRequestOptions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

/**
 * Tells many peers one small thing: from a few threads, each peer once a round, again to those that gave no answer.
 *
 * <p>A peer this node is not already connected to is told over a single-channel connection closed after the answer, so
 * telling the fleet neither leaves a connection to every node nor opens the full set of channels a pooled one takes.
 */
final class PeerFanout {

    private final ShardRouter router;
    private final int workers;
    private final TimeValue timeout;

    PeerFanout(ShardRouter router, int workers, TimeValue timeout) {
        this.router = router;
        this.workers = workers;
        this.timeout = timeout;
    }

    /**
     * The live peers other than this node, at most {@code max}, starting at this node's own place among them so no peer is
     * always first.
     */
    static List<String> livePeers(MetadataPlane plane, String self, int max) {
        final long now = plane.clock().getAsLong();
        final List<String> peers = new ArrayList<>(
            plane.membership()
                .current()
                .stream()
                .filter(l -> l.nodeId().equals(self) == false && l.revoked() == false && l.isExpiredAt(now) == false)
                .sorted(Comparator.comparing(NodeLease::nodeId))
                .limit(max)
                .map(NodeLease::nodeId)
                .toList()
        );
        if (peers.isEmpty() == false) {
            Collections.rotate(peers, -Math.floorMod(self.hashCode(), peers.size()));
        }
        return peers;
    }

    /**
     * Tells every peer, then, after each of {@code retryWaitsMillis}, those that gave no answer. A peer that answered with
     * an error, one without the action among them, is not told again.
     *
     * @return how many peers answered yes
     */
    <R extends TransportResponse> int tellAll(
        List<String> peers,
        String action,
        TransportRequest request,
        Writeable.Reader<R> reader,
        Predicate<R> yes,
        long[] retryWaitsMillis
    ) throws InterruptedException {
        int yeses = 0;
        List<String> open = peers;
        for (int round = 0; round <= retryWaitsMillis.length && open.isEmpty() == false; round++) {
            if (round > 0) {
                Thread.sleep(retryWaitsMillis[round - 1]);
            }
            final Set<String> connected = new HashSet<>();
            router.transportService.getConnectionManager().getAllConnectedNodes().forEach(n -> connected.add(n.getId()));
            final Boolean[] answers = sendAll(open, peer -> tell(peer, connected.contains(peer), action, request, reader, yes));
            final List<String> unanswered = new ArrayList<>();
            for (int i = 0; i < answers.length; i++) {
                if (answers[i] == null) {
                    unanswered.add(open.get(i));
                } else if (answers[i]) {
                    yeses++;
                }
            }
            open = unanswered;
        }
        return yeses;
    }

    private Boolean[] sendAll(List<String> peers, java.util.function.Function<String, Boolean> tell) throws InterruptedException {
        final Boolean[] answers = new Boolean[peers.size()];
        final AtomicInteger next = new AtomicInteger();
        final int threads = Math.min(workers, peers.size());
        final CountDownLatch done = new CountDownLatch(threads);
        for (int w = 0; w < threads; w++) {
            router.transportService.getThreadPool().generic().execute(() -> {
                try {
                    for (int i = next.getAndIncrement(); i < answers.length; i = next.getAndIncrement()) {
                        answers[i] = tell.apply(peers.get(i));
                    }
                } finally {
                    done.countDown();
                }
            });
        }
        done.await();
        return answers;
    }

    /** Tells one peer; its answer, or null for none. */
    private <R extends TransportResponse> Boolean tell(
        String nodeId,
        boolean wasConnected,
        String action,
        TransportRequest request,
        Writeable.Reader<R> reader,
        Predicate<R> yes
    ) {
        try {
            final Optional<DiscoveryNode> peer = router.describe(nodeId);
            if (peer.isEmpty()) {
                return false;
            }
            if (wasConnected) {
                return yes.test(router.send(peer.get(), action, request, reader, timeout));
            }
            final ConnectionProfile oneChannel = ConnectionProfile.buildSingleChannelProfile(
                TransportRequestOptions.Type.REG,
                timeout,
                timeout,
                null,
                false
            );
            try (Transport.Connection connection = router.transportService.openConnection(peer.get(), oneChannel)) {
                return yes.test(router.send(connection, action, request, reader, timeout));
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
