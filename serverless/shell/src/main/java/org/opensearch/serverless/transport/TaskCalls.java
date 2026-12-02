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
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.io.stream.StreamInput;
import org.opensearch.core.common.io.stream.StreamOutput;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.serverless.tasks.BackgroundTasks;
import org.opensearch.serverless.tasks.TaskAnswers;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportChannel;
import org.opensearch.transport.TransportRequest;

import java.io.IOException;
import java.util.Optional;

/**
 * Reads or cancels a task on the node that runs it: a caller polling through a load balancer reaches any node, and the
 * task's answer is kept only where it ran. The node the id names answers from its own tasks and never sends the call on,
 * so a call is relayed once at most. The peer is found from the lease this node already holds: no object-store request.
 */
public final class TaskCalls {

    /** The transport action name, the Rust build's. */
    public static final String ACTION = "internal:serverless/tasks/call";

    /** How long a relayed call waits for its answer. */
    static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(10);

    private final ShardRouter router;

    private TaskCalls(ShardRouter router) {
        this.router = router;
    }

    /**
     * Returns a node's task calls.
     *
     * @param node the node
     * @return the calls
     */
    public static TaskCalls of(org.opensearch.serverless.node.NodeContext node) {
        return new TaskCalls(ShardRouter.of(node));
    }

    /** Registers the handler that answers other nodes' calls. Called once, at startup, after the router's own. */
    public void registerHandlers() {
        router.transportService.registerRequestHandler(ACTION, ThreadPool.Names.MANAGEMENT, Request::new, this::handle);
    }

    void handle(Request request, TransportChannel channel, org.opensearch.tasks.Task task) throws Exception {
        router.requireMac(ACTION, request);
        final BackgroundTasks tasks = router.node.part(BackgroundTasks.class);
        final TaskAnswers.Answer answer = tasks == null || request.node.equals(tasks.node()) == false
            ? TaskAnswers.missing(request.node + ":" + request.number, "this node runs no background tasks")
            : TaskAnswers.answer(tasks, request.op, request.number, router.node.localNode());
        channel.sendResponse(new Response(answer.status(), answer.body()));
    }

    /**
     * Asks the node a task id names for its answer.
     *
     * @param node the node's id
     * @param op what the caller does
     * @param number the number after the node's id
     * @return the node's answer, a 404 naming it when the membership snapshot holds no live lease for it, or a 503 when it does
     *     not answer
     * @throws IOException if writing an answer fails
     */
    public TaskAnswers.Answer call(String node, TaskAnswers.Op op, long number) throws IOException {
        if (liveInSnapshot(node) == false) {
            // Answered from the membership snapshot alone: the node id comes from the caller, and reading its lease from the
            // store would let any caller buy a register read per request, for a node that is not there.
            return TaskAnswers.missing(
                node + ":" + number,
                "cannot reach node [" + node + "], which runs task [" + node + ":" + number + "]"
            );
        }
        final Optional<DiscoveryNode> peer;
        try {
            peer = router.peer(node);
        } catch (IOException e) {
            return TaskAnswers.error(RestStatus.SERVICE_UNAVAILABLE, "task_node_unreachable", "cannot read node [" + node + "]'s lease");
        }
        if (peer.isEmpty()) {
            return TaskAnswers.missing(
                node + ":" + number,
                "cannot reach node [" + node + "], which runs task [" + node + ":" + number + "]"
            );
        }
        try {
            final Response response = router.send(peer.get(), ACTION, new Request(node, op, number), Response::new, TIMEOUT);
            return new TaskAnswers.Answer(response.status, response.body);
        } catch (IOException | RuntimeException e) {
            return TaskAnswers.error(
                RestStatus.SERVICE_UNAVAILABLE,
                "task_node_unreachable",
                "node [" + node + "], which runs task [" + node + ":" + number + "], did not answer"
            );
        }
    }

    /** Whether the membership snapshot holds an unexpired lease for the node, in which case describing it reads nothing. */
    private boolean liveInSnapshot(String node) {
        final org.opensearch.serverless.metadata.MetadataPlane metadata = router.plane.get();
        if (metadata == null) {
            return false;
        }
        final long now = metadata.clock().getAsLong();
        return metadata.membership().current().stream().anyMatch(lease -> node.equals(lease.nodeId()) && lease.isExpiredAt(now) == false);
    }

    /** A read or a cancel of a task the receiving node runs. */
    public static final class Request extends TransportRequest {
        final String node;
        final TaskAnswers.Op op;
        final long number;

        Request(String node, TaskAnswers.Op op, long number) {
            this.node = node;
            this.op = op;
            this.number = number;
        }

        Request(StreamInput in) throws IOException {
            super(in);
            this.node = in.readString();
            this.op = in.readEnum(TaskAnswers.Op.class);
            this.number = in.readLong();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(node);
            out.writeEnum(op);
            out.writeLong(number);
        }
    }

    /** The answer the task's node wrote: a status and a JSON body, relayed unchanged. */
    public static final class Response extends org.opensearch.core.transport.TransportResponse {
        final RestStatus status;
        final BytesReference body;

        Response(RestStatus status, BytesReference body) {
            this.status = status;
            this.body = body;
        }

        Response(StreamInput in) throws IOException {
            super(in);
            this.status = RestStatus.readFrom(in);
            this.body = in.readBytesReference();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            RestStatus.writeTo(out, status);
            out.writeBytesReference(body);
        }
    }
}
