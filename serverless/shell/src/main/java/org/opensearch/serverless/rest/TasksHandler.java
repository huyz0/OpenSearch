/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.rest;

import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestChannel;
import org.opensearch.rest.RestRequest;
import org.opensearch.serverless.node.NodeContext;
import org.opensearch.serverless.tasks.BackgroundTasks;
import org.opensearch.serverless.tasks.TaskAnswers;
import org.opensearch.serverless.transport.TaskCalls;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.node.NodeClient;

import java.io.IOException;
import java.util.List;
import java.util.function.Supplier;

/**
 * {@code GET /_tasks}, {@code GET /_tasks/{task_id}} and {@code POST /_tasks/{task_id}/_cancel}, for the operations a
 * caller started with {@code wait_for_completion=false}.
 *
 * <p>A task lives on the node that runs it, in memory. An id naming another node is read or cancelled there, over the
 * transport, and its answer relayed; the listing is this node's running tasks. Any other parameter is refused, as core
 * refuses an unknown one. Each call passes the plugins' action filters under core's own action name: a listing under
 * {@code cluster:monitor/tasks/lists}, a read under {@code cluster:monitor/task/get}, a cancel under
 * {@code cluster:admin/tasks/cancel}. A read with {@code wait_for_completion=true} waits for the task to end, up to its
 * {@code timeout} (core's 30 s by default, at most {@code serverless.tasks.wait.max}), then answers core's 504. Off by default, with {@code wait_for_completion=false}: then every route answers 501.
 */
public final class TasksHandler extends BaseRestHandler {

    private final Supplier<NodeContext> node;

    /**
     * Creates the handler.
     *
     * @param node supplies the node
     */
    public TasksHandler(Supplier<NodeContext> node) {
        this.node = node;
    }

    /**
     * A node's background tasks, made on first use.
     *
     * @param serving the node
     * @return its tasks
     */
    public static BackgroundTasks tasks(NodeContext serving) {
        synchronized (serving) {
            BackgroundTasks tasks = serving.part(BackgroundTasks.class);
            if (tasks == null) {
                tasks = new BackgroundTasks(serving.localNode().getId(), System::nanoTime, System::currentTimeMillis);
                serving.attach(BackgroundTasks.class, tasks);
            }
            return tasks;
        }
    }

    /**
     * An error as a task's {@code error} object: its type and reason, as core writes a failure.
     *
     * @param e the failure
     * @return the JSON
     */
    static BytesReference errorBody(Throwable e) {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            org.opensearch.OpenSearchException.generateThrowableXContent(builder, org.opensearch.core.xcontent.ToXContent.EMPTY_PARAMS, e);
            builder.endObject();
            return BytesReference.bytes(builder);
        } catch (IOException nested) {
            return new org.opensearch.core.common.bytes.BytesArray(
                "{\"type\":\"task_failed\",\"reason\":\"the error could not be written\"}"
            );
        }
    }

    @Override
    public String getName() {
        return "serverless_tasks_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(
            new Route(RestRequest.Method.GET, "/_tasks"),
            new Route(RestRequest.Method.GET, "/_tasks/{task_id}"),
            new Route(RestRequest.Method.DELETE, "/_tasks/{task_id}"),
            new Route(RestRequest.Method.POST, "/_tasks/{task_id}/_cancel")
        );
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        final NodeContext serving = node.get();
        final String taskId = request.param("task_id");
        final String[] actions = org.opensearch.core.common.Strings.splitStringByCommaToArray(request.param("actions"));
        if (org.opensearch.serverless.tasks.TaskSettings.BACKGROUND.get(serving.settings()) == false) {
            return channel -> send(
                channel,
                TaskAnswers.error(
                    RestStatus.NOT_IMPLEMENTED,
                    "not_implemented",
                    "background tasks are off on this node (serverless.tasks.background.enabled): work here runs in the request "
                        + "that asked for it, so there is no task to look up"
                )
            );
        }
        if (request.method() == RestRequest.Method.DELETE) {
            return channel -> send(
                channel,
                TaskAnswers.error(
                    RestStatus.NOT_IMPLEMENTED,
                    "not_implemented",
                    "no task result is stored in an index here, so there is none to delete: an ended task's answer is kept in its "
                        + "node's memory for an hour"
                )
            );
        }
        if (taskId == null) {
            final boolean detailed = request.paramAsBoolean("detailed", false);
            final var listing = new org.opensearch.action.admin.cluster.node.tasks.list.ListTasksRequest().setActions(actions)
                .setDetailed(detailed);
            return channel -> gatedOffThread(
                channel,
                serving,
                org.opensearch.action.admin.cluster.node.tasks.list.ListTasksAction.NAME,
                listing,
                () -> TaskAnswers.list(tasks(serving), actions, detailed, serving.localNode())
            );
        }
        final TaskAnswers.Op op = request.method() == RestRequest.Method.POST ? TaskAnswers.Op.CANCEL : TaskAnswers.Op.GET;
        final int colon = taskId.lastIndexOf(':');
        final long number;
        try {
            if (colon <= 0) {
                throw new NumberFormatException();
            }
            number = Long.parseLong(taskId.substring(colon + 1));
        } catch (NumberFormatException e) {
            return channel -> send(
                channel,
                TaskAnswers.error(RestStatus.BAD_REQUEST, "illegal_argument_exception", "malformed task id " + taskId)
            );
        }
        final String owner = taskId.substring(0, colon);
        final org.opensearch.core.tasks.TaskId id = new org.opensearch.core.tasks.TaskId(owner, number);
        final String action;
        final org.opensearch.action.ActionRequest described;
        if (op == TaskAnswers.Op.CANCEL) {
            action = org.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksAction.NAME;
            final var cancel = new org.opensearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest();
            cancel.setTaskId(id);
            described = cancel;
        } else {
            action = org.opensearch.action.admin.cluster.node.tasks.get.GetTaskAction.NAME;
            described = new org.opensearch.action.admin.cluster.node.tasks.get.GetTaskRequest().setTaskId(id);
        }
        // Read only here, so a listing or a cancel still refuses them as unknown.
        final boolean wait = op == TaskAnswers.Op.GET && request.paramAsBoolean("wait_for_completion", false);
        if (op == TaskAnswers.Op.GET) {
            final TimeValue asked = request.paramAsTime("timeout", DEFAULT_WAIT);
            final TimeValue longest = org.opensearch.serverless.tasks.TaskSettings.WAIT_MAX.get(serving.settings());
            final TimeValue timeout = asked.compareTo(longest) > 0 ? longest : asked;
            if (wait) {
                ((org.opensearch.action.admin.cluster.node.tasks.get.GetTaskRequest) described).setWaitForCompletion(true)
                    .setTimeout(timeout);
                return channel -> waitOffThread(channel, serving, action, described, taskId, timeout, () -> read(serving, owner, number));
            }
        }
        // Another node's task is asked there, which waits for that node; the filters may wait too. Neither on this thread.
        return channel -> gatedOffThread(
            channel,
            serving,
            action,
            described,
            () -> owner.equals(serving.localNode().getId())
                ? TaskAnswers.answer(tasks(serving), op, number, serving.localNode())
                : TaskCalls.of(serving).call(owner, op, number)
        );
    }

    /** How long a wait lasts when the caller names no timeout: core's. */
    static final TimeValue DEFAULT_WAIT = TimeValue.timeValueSeconds(30);

    private static TaskAnswers.Answer read(NodeContext serving, String owner, long number) throws IOException {
        return owner.equals(serving.localNode().getId())
            ? TaskAnswers.answer(tasks(serving), TaskAnswers.Op.GET, number)
            : TaskCalls.of(serving).call(owner, TaskAnswers.Op.GET, number);
    }

    /**
     * Waits for a task to end, through the plugins' action filters once for the whole wait. The reads run on the generic
     * pool: a relayed one waits up to the transport timeout, and the management pool is kept for listings and cancels.
     */
    private void waitOffThread(
        RestChannel channel,
        NodeContext serving,
        String action,
        org.opensearch.action.ActionRequest described,
        String taskId,
        TimeValue timeout,
        org.opensearch.common.CheckedSupplier<TaskAnswers.Answer, Exception> read
    ) {
        final org.opensearch.core.action.ActionListener<TaskAnswers.Answer> reply = org.opensearch.core.action.ActionListener.wrap(
            answer -> send(channel, answer),
            e -> {
                try {
                    channel.sendResponse(org.opensearch.serverless.restcore.RestReplies.failure(channel, e));
                } catch (IOException nested) {
                    org.opensearch.serverless.restcore.RestReplies.logResponseFailure(logger, "tasks", nested);
                }
            }
        );
        try {
            serving.threadPool()
                .executor(ThreadPool.Names.GENERIC)
                .execute(
                    () -> serving.services()
                        .actionGate()
                        .runAsync(
                            action,
                            described,
                            (admitted, listener) -> TaskWait.start(serving.threadPool(), tasks(serving), taskId, read, timeout, listener),
                            org.opensearch.serverless.action.ActionGate.<TaskAnswers.Answer>opaque(),
                            reply
                        )
                );
        } catch (RuntimeException e) {
            reply.onFailure(e);
        }
    }

    /**
     * Runs a read, list or cancel through the plugins' action filters under core's own action name, on the management pool,
     * and sends its answer or the refusal. The node a relayed call reaches does not filter it again: the call is signed.
     */
    private void gatedOffThread(
        RestChannel channel,
        NodeContext serving,
        String action,
        org.opensearch.action.ActionRequest described,
        org.opensearch.common.CheckedSupplier<TaskAnswers.Answer, Exception> work
    ) {
        serving.threadPool().executor(ThreadPool.Names.MANAGEMENT).execute(() -> {
            try {
                send(channel, serving.services().actionGate().run(action, described, work));
            } catch (Exception e) {
                try {
                    channel.sendResponse(org.opensearch.serverless.restcore.RestReplies.failure(channel, e));
                } catch (IOException nested) {
                    org.opensearch.serverless.restcore.RestReplies.logResponseFailure(logger, "tasks", nested);
                }
            }
        });
    }

    private static void send(RestChannel channel, TaskAnswers.Answer answer) {
        channel.sendResponse(new BytesRestResponse(answer.status(), MediaTypeRegistry.JSON.mediaType(), answer.body()));
    }
}
