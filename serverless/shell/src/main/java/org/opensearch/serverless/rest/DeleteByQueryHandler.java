/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.rest;

import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestRequest;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.node.NodeContext;
import org.opensearch.serverless.ops.ShardOperations;
import org.opensearch.serverless.restcore.RestReplies;
import org.opensearch.serverless.shard.DeleteByQueryOutcome;
import org.opensearch.serverless.shard.NoSuchIndexException;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.node.NodeClient;

import java.io.IOException;
import java.util.List;
import java.util.function.Supplier;

/**
 * {@code POST /{index}/_delete_by_query} — every document a query matches, removed.
 *
 * <p>Parsing and refusal only; the operation itself is {@link ShardOperations#deleteByQuery}, gated once
 * under its own action name rather than once per document — see that method's javadoc for how it matches what a
 * search sees when it starts, one shard at a time in sequence-number order.
 *
 * <p><b>Only {@code query}, and it is required.</b> No {@code script}: this endpoint deletes matches
 * rather than running update scripts. No {@code sort}, {@code size} or {@code aggs} — it chooses how it walks
 * a shard and does not offer a caller a window into that. No implicit {@code match_all}: a caller who
 * means to delete everything says so, explicitly, with {@code {"query":{"match_all":{}}}}.
 */
public final class DeleteByQueryHandler extends BaseRestHandler {

    private final Supplier<NodeContext> node;
    private final Supplier<MetadataPlane> plane;

    /**
     * Creates the handler.
     *
     * @param node supplies the node
     * @param plane supplies the metadata plane
     */
    public DeleteByQueryHandler(Supplier<NodeContext> node, Supplier<MetadataPlane> plane) {
        this.node = node;
        this.plane = plane;
    }

    @Override
    public String getName() {
        return "serverless_delete_by_query_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(RestRequest.Method.POST, "/{index}/_delete_by_query"));
    }

    @Override
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        // Every parameter and the body read before any early return, or BaseRestHandler turns a
        // deliberate refusal into a 400 about an unconsumed parameter.
        final String index = request.param("index");
        final long maxDocs = request.paramAsLong("max_docs", Long.MAX_VALUE);
        final boolean refresh = RestReplies.refresh(request);
        final boolean waitForCompletion = request.paramAsBoolean("wait_for_completion", true);
        final String routing = request.param("routing");
        final QueryBuilder urlQuery = org.opensearch.rest.action.RestActions.urlParamsToQueryBuilder(request);
        final String unsupportedSelection = readUnsupportedSelection(request);
        // Core's default: the first document that changed since the query was taken stops the operation.
        final String conflicts = request.param("conflicts", "abort");
        // Hints, each with one possible answer here. The operation runs inline over one-shard searches and
        // deletes through the ordinary write path: there is no scroll to size, no task to throttle or
        // slice, one copy of each shard for preference to choose between, and a conflict is a document
        // changed under a delete that reads its target once -- proceed is what happens.
        for (String hint : new String[] {
            "scroll_size",
            "scroll",
            "slices",
            "requests_per_second",
            "timeout",
            "wait_for_active_shards",
            "search_timeout",
            "search_type",
            "preference",
            "request_cache",
            "ignore_unavailable",
            "allow_no_indices",
            "expand_wildcards",
            "stats",
            "version",
            "_source",
            "_source_includes",
            "_source_excludes",
            "df",
            "analyzer",
            "analyze_wildcard",
            "default_operator",
            "lenient" }) {
            request.param(hint);
        }

        if (unsupportedSelection != null) {
            return channel -> channel.sendResponse(
                RestReplies.error(
                    channel,
                    RestStatus.NOT_IMPLEMENTED,
                    "unsupported_delete_by_query",
                    "'" + unsupportedSelection + "' is not supported in delete_by_query: only the query and max_docs select documents"
                )
            );
        }

        final MetadataPlane metadata = plane.get();
        if (metadata == null) {
            return channel -> channel.sendResponse(
                RestReplies.error(channel, RestStatus.SERVICE_UNAVAILABLE, "no_metadata_plane", "no metadata plane configured")
            );
        }
        if (routing != null) {
            return channel -> channel.sendResponse(
                RestReplies.error(
                    channel,
                    RestStatus.NOT_IMPLEMENTED,
                    "unsupported_delete_by_query",
                    "routing on delete-by-query is not supported yet; send the query without routing, which visits every shard"
                )
            );
        }
        if ("abort".equals(conflicts) == false && "proceed".equals(conflicts) == false) {
            return channel -> channel.sendResponse(
                RestReplies.error(
                    channel,
                    RestStatus.BAD_REQUEST,
                    "illegal_argument_exception",
                    "conflicts may not be [" + conflicts + "], valid values are: [abort, proceed]"
                )
            );
        }
        final boolean abortOnConflict = "abort".equals(conflicts);
        final NodeContext serving = node.get();
        if (request.hasContent() == false && urlQuery == null) {
            return channel -> channel.sendResponse(
                RestReplies.error(
                    channel,
                    RestStatus.BAD_REQUEST,
                    "missing_query",
                    "a delete_by_query body is required, naming a 'query'; there is no implicit match_all"
                )
            );
        }

        final QueryBody body;
        if (request.hasContent() == false) {
            return channel -> run(channel, serving, metadata, index, urlQuery, maxDocs, refresh, abortOnConflict, waitForCompletion);
        }
        try (
            XContentParser parser = org.opensearch.common.xcontent.XContentType.JSON.xContent()
                .createParser(
                    serving.services().searchXContentRegistry(),
                    org.opensearch.core.xcontent.DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                    request.content().streamInput()
                )
        ) {
            body = readQueryBody(parser);
        } catch (Exception e) {
            return channel -> channel.sendResponse(
                RestReplies.error(channel, RestStatus.BAD_REQUEST, "bad_query", "could not parse the query: " + e.getMessage())
            );
        }
        if (body.query() == null && urlQuery == null) {
            return channel -> channel.sendResponse(
                RestReplies.error(
                    channel,
                    RestStatus.BAD_REQUEST,
                    "missing_query",
                    "a delete_by_query body needs a 'query'; there is no implicit match_all"
                )
            );
        }
        final String unsupported = body.unsupported();
        if (unsupported != null) {
            return channel -> channel.sendResponse(
                RestReplies.error(
                    channel,
                    RestStatus.NOT_IMPLEMENTED,
                    "unsupported_delete_by_query",
                    "'" + unsupported + "' is not supported in delete_by_query: only 'query' is read"
                )
            );
        }

        final QueryBuilder query = urlQuery == null ? body.query() : urlQuery;
        return channel -> run(channel, serving, metadata, index, query, maxDocs, refresh, abortOnConflict, waitForCompletion);
    }

    private void run(
        org.opensearch.rest.RestChannel channel,
        NodeContext serving,
        MetadataPlane metadata,
        String index,
        org.opensearch.index.query.QueryBuilder query,
        long maxDocs,
        boolean refresh,
        boolean abortOnConflict,
        boolean waitForCompletion
    ) throws IOException {
        if (waitForCompletion == false) {
            background(channel, serving, metadata, index, query, maxDocs, refresh, abortOnConflict);
            return;
        }
        serving.threadPool().executor(ThreadPool.Names.WRITE).execute(() -> {
            try {
                final var operations = new ShardOperations(serving, metadata, true);
                final var outcome = operations.deleteByQuery(index, query, maxDocs, refresh, abortOnConflict);
                respond(channel, outcome);
            } catch (NoSuchIndexException e) {
                sendError(channel, RestStatus.NOT_FOUND, "index_not_found", "no such index: " + e.index());
            } catch (Exception e) {
                try {
                    channel.sendResponse(RestReplies.failure(channel, e));
                } catch (IOException nested) {
                    RestReplies.logResponseFailure(logger, "delete_by_query", nested);
                }
            }
        });
    }

    /**
     * Runs the operation as a background task and answers with its id once it is admitted; {@code GET /_tasks/{id}} reads the
     * answer the request would have sent. Off by default, when this answers 501 as it always did.
     *
     * <p>A slot is held first, so a node already running its most tasks answers 429 at once. The rest runs off the network
     * thread, on the generic pool rather than the write pool so that long walks never queue ordinary writes: the action
     * filters, validation, the system-index refusal and finding the index all happen before the task id is sent, so each of
     * them is still the request's own answer, and a refused request leaves no task behind.
     */
    private void background(
        org.opensearch.rest.RestChannel channel,
        NodeContext serving,
        MetadataPlane metadata,
        String index,
        org.opensearch.index.query.QueryBuilder query,
        long maxDocs,
        boolean refresh,
        boolean abortOnConflict
    ) {
        if (org.opensearch.serverless.tasks.TaskSettings.BACKGROUND.get(serving.settings()) == false) {
            sendError(
                channel,
                RestStatus.NOT_IMPLEMENTED,
                "unsupported_delete_by_query",
                "wait_for_completion=false asks for a task to poll, and background tasks are off on this node "
                    + "(serverless.tasks.background.enabled); the operation runs inline and answers when it is done"
            );
            return;
        }
        final org.opensearch.serverless.tasks.BackgroundTasks tasks = TasksHandler.tasks(serving);
        final org.opensearch.serverless.tasks.BackgroundTask task;
        try {
            task = tasks.start(org.opensearch.index.reindex.DeleteByQueryAction.NAME, "delete-by-query [" + index + "]");
        } catch (org.opensearch.serverless.tasks.BackgroundTasks.TooManyTasks e) {
            sendError(channel, RestStatus.TOO_MANY_REQUESTS, "too_many_tasks", e.getMessage());
            return;
        }
        try {
            serving.threadPool()
                .executor(ThreadPool.Names.GENERIC)
                .execute(() -> runTask(channel, tasks, task, serving, metadata, index, query, maxDocs, refresh, abortOnConflict));
        } catch (RuntimeException e) {
            tasks.discard(task);
            sendError(channel, RestStatus.SERVICE_UNAVAILABLE, "task_not_started", "the task could not be started: " + e.getMessage());
        }
    }

    private void runTask(
        org.opensearch.rest.RestChannel channel,
        org.opensearch.serverless.tasks.BackgroundTasks tasks,
        org.opensearch.serverless.tasks.BackgroundTask task,
        NodeContext serving,
        MetadataPlane metadata,
        String index,
        org.opensearch.index.query.QueryBuilder query,
        long maxDocs,
        boolean refresh,
        boolean abortOnConflict
    ) {
        final java.util.concurrent.atomic.AtomicBoolean admitted = new java.util.concurrent.atomic.AtomicBoolean();
        final org.opensearch.serverless.tasks.TaskProgress progress = new org.opensearch.serverless.tasks.TaskProgress();
        task.statusFrom(() -> progress.status(task.isCancelled()));
        try {
            final var operations = new ShardOperations(serving, metadata, true).cancelledBy(task::isCancelled)
                .progressTo(progress)
                .startedBy(() -> {
                    admitted.set(true);
                    try (XContentBuilder builder = channel.newBuilder()) {
                        builder.startObject().field("task", task.taskId()).endObject();
                        channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
                    } catch (IOException e) {
                        RestReplies.logResponseFailure(logger, "delete_by_query", e);
                    }
                });
            final var outcome = operations.deleteByQuery(index, query, maxDocs, refresh, abortOnConflict);
            if (admitted.get() == false) {
                // A filter answered without the walk starting, so the answer is the request's own.
                tasks.discard(task);
                respond(channel, outcome);
                return;
            }
            final var response = outcome.response();
            // Ended, a read shows the answer's own counts.
            final var ended = response.getStatus();
            task.statusFrom(() -> ended);
            tasks.finish(task, rendered(response, true), () -> {
                try {
                    return rendered(response, false);
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            });
        } catch (Exception | Error e) {
            if (admitted.get()) {
                tasks.fail(task, TasksHandler.errorBody(e));
            } else {
                tasks.discard(task);
                if (e instanceof NoSuchIndexException missing) {
                    sendError(channel, RestStatus.NOT_FOUND, "index_not_found", "no such index: " + missing.index());
                } else {
                    try {
                        channel.sendResponse(RestReplies.failure(channel, e instanceof Exception ex ? ex : new RuntimeException(e)));
                    } catch (IOException nested) {
                        RestReplies.logResponseFailure(logger, "delete_by_query", nested);
                    }
                }
            }
            if (e instanceof Error error) {
                throw error;
            }
        }
    }

    /** The answer the request would have sent, as JSON; without its failures when {@code withFailures} is false. */
    private static org.opensearch.core.common.bytes.BytesReference rendered(
        org.opensearch.index.reindex.BulkByScrollResponse response,
        boolean withFailures
    ) throws IOException {
        final var kept = withFailures
            ? response
            : new org.opensearch.index.reindex.BulkByScrollResponse(
                response.getTook(),
                response.getStatus(),
                List.of(),
                List.of(),
                response.isTimedOut()
            );
        try (XContentBuilder builder = org.opensearch.common.xcontent.XContentFactory.jsonBuilder()) {
            render(builder, kept, org.opensearch.core.xcontent.ToXContent.EMPTY_PARAMS);
            return org.opensearch.core.common.bytes.BytesReference.bytes(builder);
        }
    }

    /** Writes a by-query answer as core does, with the legacy matched counter. */
    private static void render(
        XContentBuilder builder,
        org.opensearch.index.reindex.BulkByScrollResponse response,
        org.opensearch.core.xcontent.ToXContent.Params params
    ) throws IOException {
        builder.startObject();
        response.toXContent(
            builder,
            new org.opensearch.core.xcontent.ToXContent.DelegatingMapParams(
                java.util.Map.of("include_created", "false", "include_updated", "false"),
                params
            )
        );
        builder.field("matched", response.getTotal());
        builder.endObject();
    }

    private static String readUnsupportedSelection(RestRequest request) {
        String unsupported = null;
        for (String field : new String[] { "sort", "from", "size", "terminate_after", "min_score" }) {
            if (request.param(field) != null && unsupported == null) {
                unsupported = field;
            }
        }
        return unsupported;
    }

    private record QueryBody(QueryBuilder query, String unsupported) {
    }

    /** Parses exactly the supported query body without accepting and then discarding selection options. */
    private static QueryBody readQueryBody(XContentParser parser) throws IOException {
        if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
            throw new IOException("expected a query object");
        }
        QueryBuilder query = null;
        String unsupported = null;
        boolean sawQuery = false;
        XContentParser.Token token;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token != XContentParser.Token.FIELD_NAME) {
                throw new IOException("expected a query field");
            }
            final String field = parser.currentName();
            if (parser.nextToken() == null) {
                throw new IOException("unexpected end of query body");
            }
            if ("query".equals(field)) {
                if (sawQuery) {
                    throw new IOException("duplicate query field");
                }
                sawQuery = true;
                query = org.opensearch.index.query.AbstractQueryBuilder.parseInnerQueryBuilder(parser);
            } else {
                if (unsupported == null) {
                    unsupported = field;
                }
                parser.skipChildren();
            }
        }
        if (parser.nextToken() != null) {
            throw new IOException("trailing content after query body");
        }
        return new QueryBody(query, unsupported);
    }

    private void sendError(org.opensearch.rest.RestChannel channel, RestStatus status, String type, String reason) {
        try {
            channel.sendResponse(RestReplies.error(channel, status, type, reason));
        } catch (IOException nested) {
            RestReplies.logResponseFailure(logger, "delete_by_query", nested);
        }
    }

    /** Renders the result after the response filters, preserving the legacy matched counter. */
    private void respond(org.opensearch.rest.RestChannel channel, DeleteByQueryOutcome outcome) throws IOException {
        final var response = outcome.response();
        RestStatus status = response.isTimedOut() ? RestStatus.REQUEST_TIMEOUT : RestStatus.OK;
        for (var failure : response.getBulkFailures()) {
            if (failure.getStatus().getStatus() > status.getStatus()) {
                status = failure.getStatus();
            }
        }
        for (var failure : response.getSearchFailures()) {
            if (failure.getStatus().getStatus() > status.getStatus()) {
                status = failure.getStatus();
            }
        }
        try (XContentBuilder builder = channel.newBuilder()) {
            render(builder, response, channel.request());
            channel.sendResponse(new BytesRestResponse(status, builder));
        }
    }
}
