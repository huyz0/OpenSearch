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
import org.opensearch.common.unit.TimeValue;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportChannel;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Tells peers that something they read on a timer changed, so they read it now rather than at their next poll.
 *
 * <p>One mechanism for every such thing: a <em>topic</em> is a name with the read its poll makes, registered on each
 * node. The node that changed it sends the topic to every live peer (the wire carries the name and nothing else), and a
 * peer runs that topic's read, at most once a {@link #GAP_MILLIS}: the first hint now, any more inside the gap as one read
 * when it ends. A topic a peer does not know is answered false and costs nothing. The hint is advisory and the poll is
 * unchanged, so a missed hint, an older node without the action or a node with no peers costs only the wait for the
 * poll. It adds no steady request. A change costs each peer one read of the topic, at most one a gap: where the poll was
 * going to make that read it is made earlier, and on a node whose poll would not have run (the core settings are polled
 * only by a node holding open shards) it is one read more, once a change.
 */
public final class MetaChangeHints {

    private static final Logger LOG = LogManager.getLogger(MetaChangeHints.class);

    /** The cluster settings register: the core's settings and the plugins' alike. */
    public static final String CLUSTER_SETTINGS = "core/cluster-settings";

    /** The most topics a node holds. */
    static final int MAX_TOPICS = 64;
    /** The longest topic name, in UTF-8 bytes, as the Rust build bounds it. */
    static final int MAX_TOPIC_BYTES = 128;

    /** Whether a name can be a topic: 1 to {@link #MAX_TOPIC_BYTES} bytes of UTF-8. */
    static boolean validTopic(String topic) {
        return topic.isEmpty() == false && topic.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= MAX_TOPIC_BYTES;
    }

    /** The most peers a hint goes to: a cluster's most members. */
    static final int MAX_PEERS = 1024;
    /** How many hints a node has in flight at once. */
    static final int WORKERS = 8;
    /** How long one hint waits for its answer, connecting included. */
    static final TimeValue SEND_TIMEOUT = TimeValue.timeValueMillis(500);
    /** The fewest milliseconds between two reads of one topic that hints asked for. */
    static final long GAP_MILLIS = 1_000L;

    private final ShardRouter router;
    private final LongSupplier nanos;
    private final Map<String, Topic> topics = new ConcurrentHashMap<>();
    /** Topics changed here and not yet sent; those changed while a send runs go out together after it. */
    private final Set<String> outgoing = new LinkedHashSet<>();
    private boolean sending;

    /** How long a node waits before telling again a peer that gave no answer. */
    static final long[] RETRY_WAITS_MILLIS = { 1_000L };

    /** One topic's read and when hints last ran it. Guarded by itself. */
    private static final class Topic {
        volatile Runnable read;
        long readAtNanos = Long.MIN_VALUE;
        /** A read is scheduled and has not started: it will see any change made before it starts. */
        boolean queued;
        /** A read is running; a hint now may have come after what it read, so one more follows. */
        boolean running;
        boolean again;

        Topic(Runnable read) {
            this.read = read;
        }
    }

    MetaChangeHints(ShardRouter router, LongSupplier nanos) {
        this.router = router;
        this.nanos = nanos;
    }

    /**
     * Builds a node's hints and attaches them to it, with the handler registered. Called once, when the transport binds.
     *
     * @param node the node
     * @return the hints
     */
    public static MetaChangeHints attachTo(org.opensearch.serverless.node.NodeContext node) {
        final MetaChangeHints hints = new MetaChangeHints(ShardRouter.of(node), System::nanoTime);
        node.attach(MetaChangeHints.class, hints);
        hints.router.transportService.registerRequestHandler(
            MetaChangeRequest.ACTION,
            ThreadPool.Names.MANAGEMENT,
            MetaChangeRequest::new,
            hints::handle
        );
        return hints;
    }

    /**
     * Returns a node's hints.
     *
     * @param node the node
     * @return the hints, or null before the transport has bound
     */
    public static MetaChangeHints of(org.opensearch.serverless.node.NodeContext node) {
        return node.part(MetaChangeHints.class);
    }

    /**
     * Registers a topic with the read its poll makes, replacing any read it had.
     *
     * @param topic the topic
     * @param read the read, run on a generic thread
     * @throws IllegalArgumentException if the name is empty or too long, or the node holds as many topics as it may
     */
    public void register(String topic, Runnable read) {
        if (validTopic(topic) == false) {
            throw new IllegalArgumentException("a topic must be 1 to " + MAX_TOPIC_BYTES + " bytes: [" + topic + "]");
        }
        synchronized (topics) {
            if (topics.containsKey(topic) == false && topics.size() >= MAX_TOPICS) {
                throw new IllegalArgumentException("a node holds at most " + MAX_TOPICS + " change topics");
            }
            // In place when held, so a read already queued keeps its gap rather than overlapping a fresh one.
            final Topic held = topics.get(topic);
            if (held == null) {
                topics.put(topic, new Topic(read));
            } else {
                held.read = read;
            }
        }
    }

    void handle(MetaChangeRequest request, TransportChannel channel, org.opensearch.tasks.Task task) throws Exception {
        router.requireMac(MetaChangeRequest.ACTION, request);
        channel.sendResponse(new MetaChangeResponse(onHint(request.topic())));
    }

    /**
     * Runs a topic's read for a hint: now, or once when the gap since the last one ends.
     *
     * @return whether the topic is known here
     */
    boolean onHint(String topic) {
        final Topic held = topics.get(topic);
        if (held == null) {
            return false;
        }
        synchronized (held) {
            if (held.queued) {
                return true;
            }
            if (held.running) {
                held.again = true;
                return true;
            }
            final long now = nanos.getAsLong();
            final long waitNanos = held.readAtNanos == Long.MIN_VALUE
                ? 0L
                : TimeUnit.MILLISECONDS.toNanos(GAP_MILLIS) - (now - held.readAtNanos);
            schedule(held, TimeValue.timeValueNanos(Math.max(0L, waitNanos)));
        }
        return true;
    }

    /** Queues a topic's read. Called holding the topic; a refused schedule, at shutdown, leaves it unqueued, not deaf. */
    private void schedule(Topic held, TimeValue delay) {
        held.queued = true;
        try {
            router.transportService.getThreadPool().schedule(() -> run(held), delay, ThreadPool.Names.GENERIC);
        } catch (RuntimeException e) {
            held.queued = false;
        }
    }

    private void run(Topic held) {
        synchronized (held) {
            held.queued = false;
            held.running = true;
        }
        try {
            held.read.run();
        } catch (RuntimeException e) {
            LOG.debug("The poll reads this change instead (error_type={})", e.getClass().getSimpleName());
        } finally {
            // From when the read ended, so two reads of a topic never overlap and are a gap apart.
            synchronized (held) {
                held.readAtNanos = nanos.getAsLong();
                held.running = false;
                if (held.again) {
                    held.again = false;
                    schedule(held, TimeValue.timeValueMillis(GAP_MILLIS));
                }
            }
        }
    }

    /**
     * Says a topic changed here: every live peer is told, from a thread of its own. The caller has applied the change to
     * this node already.
     *
     * @param topic the topic
     */
    public void changed(String topic) {
        synchronized (outgoing) {
            outgoing.add(topic);
            if (sending) {
                return;
            }
            sending = true;
        }
        try {
            router.transportService.getThreadPool().generic().execute(this::sendOutgoing);
        } catch (RuntimeException e) {
            // Shutting down: the change is written, and the peers' polls read it.
            synchronized (outgoing) {
                sending = false;
            }
        }
    }

    /**
     * Sends what is outgoing until nothing is.
     *
     * @return how many peers answered that they know a topic sent, over every topic sent
     */
    int sendOutgoing() {
        try {
            return sendUntilEmpty();
        } finally {
            // However the loop ended, the next change starts a send; a send left marked running would end hints for good.
            synchronized (outgoing) {
                sending = false;
            }
        }
    }

    private int sendUntilEmpty() {
        int known = 0;
        while (true) {
            final List<String> batch;
            synchronized (outgoing) {
                if (outgoing.isEmpty()) {
                    return known;
                }
                batch = List.copyOf(outgoing);
                outgoing.clear();
            }
            final MetadataPlane plane = router.plane.get();
            if (plane == null) {
                // Not joined yet, so no peers to tell; they read the change at their poll.
                continue;
            }
            final List<String> peers = PeerFanout.livePeers(plane, router.node.localNode().getId(), MAX_PEERS);
            for (String topic : batch) {
                try {
                    known += new PeerFanout(router, WORKERS, SEND_TIMEOUT).tellAll(
                        peers,
                        MetaChangeRequest.ACTION,
                        new MetaChangeRequest(topic),
                        MetaChangeResponse::new,
                        MetaChangeResponse::known,
                        RETRY_WAITS_MILLIS
                    );
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return known;
                } catch (RuntimeException e) {
                    LOG.debug("Peers read this change at their poll (topic={}, error_type={})", topic, e.getClass().getSimpleName());
                }
            }
        }
    }
}
