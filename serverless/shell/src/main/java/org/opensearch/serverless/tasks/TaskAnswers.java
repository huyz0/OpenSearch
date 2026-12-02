/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.tasks;

import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Optional;

/**
 * The task API's answers about this node's own tasks, as a status and a JSON body: the node a task id names writes them,
 * and a node the caller asked instead relays them unchanged.
 */
public final class TaskAnswers {

    private TaskAnswers() {}

    /**
     * An answer: its status and its body.
     *
     * @param status the HTTP status
     * @param body the JSON body
     */
    public record Answer(RestStatus status, BytesReference body) {
    }

    /** The two things a caller does to one task. */
    public enum Op {
        /** {@code GET /_tasks/{id}}. */
        GET,
        /** {@code POST /_tasks/{id}/_cancel}. */
        CANCEL
    }

    /**
     * Answers a read or a cancel of one of this node's tasks.
     *
     * @param tasks this node's tasks
     * @param op what the caller does
     * @param number the number after the node's id
     * @return the answer
     * @throws IOException if writing fails
     */
    public static Answer answer(BackgroundTasks tasks, Op op, long number) throws IOException {
        return answer(tasks, op, number, null);
    }

    /**
     * Answers a read or a cancel of one of this node's tasks, a cancel naming the node as core's does.
     *
     * @param tasks this node's tasks
     * @param op what the caller does
     * @param number the number after the node's id
     * @param local this node, whose name, addresses and roles a cancel's answer carries; null for its id alone
     * @return the answer
     * @throws IOException if writing fails
     */
    public static Answer answer(BackgroundTasks tasks, Op op, long number, org.opensearch.cluster.node.DiscoveryNode local)
        throws IOException {
        final String id = tasks.node() + ":" + number;
        if (op == Op.GET) {
            final Optional<BackgroundTask> task = tasks.get(number);
            if (task.isEmpty()) {
                return missing(id, "task [" + id + "] is not running here and has no result kept");
            }
            try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
                task.get().render(builder, tasks.nanos());
                return new Answer(RestStatus.OK, BytesReference.bytes(builder));
            }
        }
        final Optional<BackgroundTask> cancelled = tasks.cancel(number);
        if (cancelled.isEmpty()) {
            return missing(id, "task [" + id + "] is not running here, so there is nothing to cancel");
        }
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject().startObject("nodes").startObject(tasks.node());
            node(builder, local);
            builder.startObject("tasks");
            builder.field(cancelled.get().taskId());
            cancelled.get().describe(builder, tasks.nanos());
            builder.endObject().endObject().endObject().endObject();
            return new Answer(RestStatus.OK, BytesReference.bytes(builder));
        }
    }

    /**
     * Answers {@code GET /_tasks}: this node's running tasks, those whose action matches when {@code actions} is given.
     *
     * @param tasks this node's tasks
     * @param actions the action names to keep, each exact or ending in {@code *}; empty for all
     * @return the answer
     * @throws IOException if writing fails
     */
    public static Answer list(BackgroundTasks tasks, String[] actions) throws IOException {
        return list(tasks, actions, false, null);
    }

    /**
     * Answers {@code GET /_tasks}: this node's running tasks, those whose action matches when {@code actions} is given, under
     * the node's name, addresses and roles, each with its status when {@code detailed}.
     *
     * @param tasks this node's tasks
     * @param actions the action names to keep, each exact or ending in {@code *}; empty for all
     * @param detailed whether each task shows its status
     * @param local this node; null for its id alone
     * @return the answer
     * @throws IOException if writing fails
     */
    public static Answer list(BackgroundTasks tasks, String[] actions, boolean detailed, org.opensearch.cluster.node.DiscoveryNode local)
        throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject().startObject("nodes").startObject(tasks.node());
            node(builder, local);
            builder.startObject("tasks");
            final long now = tasks.nanos();
            for (BackgroundTask task : tasks.running()) {
                if (actions.length == 0 || org.opensearch.common.regex.Regex.simpleMatch(actions, task.action())) {
                    builder.field(task.taskId());
                    task.describe(builder, now, detailed);
                }
            }
            builder.endObject().endObject().endObject().endObject();
            return new Answer(RestStatus.OK, BytesReference.bytes(builder));
        }
    }

    /** Writes the node's name, addresses, roles and attributes, as core's task answers do; nothing for a null node. */
    private static void node(XContentBuilder builder, org.opensearch.cluster.node.DiscoveryNode local) throws IOException {
        if (local == null) {
            return;
        }
        builder.field("name", local.getName());
        builder.field("transport_address", local.getAddress().toString());
        builder.field("host", local.getHostName());
        builder.field("ip", local.getAddress());
        builder.startArray("roles");
        for (org.opensearch.cluster.node.DiscoveryNodeRole role : local.getRoles()) {
            builder.value(role.roleName());
        }
        builder.endArray();
        if (local.getAttributes().isEmpty() == false) {
            builder.startObject("attributes");
            for (java.util.Map.Entry<String, String> attribute : local.getAttributes().entrySet()) {
                builder.field(attribute.getKey(), attribute.getValue());
            }
            builder.endObject();
        }
    }

    /**
     * A 404 for a task id.
     *
     * @param id the id
     * @param reason why
     * @return the answer
     * @throws IOException if writing fails
     */
    public static Answer missing(String id, String reason) throws IOException {
        return error(RestStatus.NOT_FOUND, "resource_not_found_exception", reason);
    }

    /**
     * An error answer in the shape every refusal here has.
     *
     * @param status the status
     * @param type the error type
     * @param reason why
     * @return the answer
     * @throws IOException if writing fails
     */
    public static Answer error(RestStatus status, String type, String reason) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject().startObject("error");
            builder.startArray("root_cause").startObject().field("type", type).field("reason", reason).endObject().endArray();
            builder.field("type", type).field("reason", reason);
            builder.endObject().field("status", status.getStatus()).endObject();
            return new Answer(status, BytesReference.bytes(builder));
        }
    }
}
