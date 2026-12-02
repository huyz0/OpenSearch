/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.rest;

import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsAction;
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.opensearch.action.admin.cluster.settings.ClusterUpdateSettingsResponse;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.rest.BaseRestHandler;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.rest.RestRequest;
import org.opensearch.serverless.metadata.ClusterConfig;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.node.NodeContext;
import org.opensearch.serverless.restcore.RestReplies;
import org.opensearch.transport.client.node.NodeClient;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * {@code /_cluster/settings} — the {@code cluster/config} register, at the surface a caller reaches.
 *
 * <p>The one piece of {@code /_cluster/*} that is not refused. Everything else under that prefix answers
 * for cluster-wide state this design does not have — routing tables, node lists, health computed across a
 * fleet — and a node-local answer to any of those would mislead. Settings are different: they are one
 * register, exactly like an index descriptor, and this node can answer for it the same honest way it
 * answers for an index. The shell's own keys are checked against its settings registry before anything is written
 * ({@link #admit}); other keys are left to plugins' checks, and {@link ClusterConfig} stores what passes.
 *
 * <p><b>Only {@code persistent}.</b> A {@code transient} block that is not empty is refused rather than
 * silently dropped or silently applied as if it were persistent — the same discipline as everywhere else
 * on this surface: a caller who asked for one thing must not be quietly given another.
 */
public final class ClusterSettingsHandler extends BaseRestHandler {

    private final Supplier<MetadataPlane> plane;
    private final Supplier<NodeContext> node;

    /**
     * Creates the handler.
     *
     * @param plane supplies the metadata plane
     * @param node supplies the node, for the read and write action gates
     */
    public ClusterSettingsHandler(Supplier<MetadataPlane> plane, Supplier<NodeContext> node) {
        this.plane = plane;
        this.node = node;
    }

    @Override
    public String getName() {
        return "serverless_cluster_settings_action";
    }

    @Override
    public List<Route> routes() {
        return List.of(new Route(RestRequest.Method.GET, "/_cluster/settings"), new Route(RestRequest.Method.PUT, "/_cluster/settings"));
    }

    @Override
    @SuppressWarnings("unchecked")
    protected RestChannelConsumer prepareRequest(RestRequest request, NodeClient client) throws IOException {
        final MetadataPlane metadata = plane.get();
        // There is no defaults registry or cluster manager to time out against. Formatting is passed
        // to the native response serializer after the action filters finish.
        request.param("include_defaults");
        request.param("master_timeout");
        request.param("cluster_manager_timeout");
        request.param("timeout");
        request.paramAsBoolean("flat_settings", false);
        if (metadata == null) {
            return channel -> channel.sendResponse(
                RestReplies.error(channel, RestStatus.SERVICE_UNAVAILABLE, "no_metadata_plane", "no metadata plane configured")
            );
        }

        if (request.method() == RestRequest.Method.GET) {
            final NodeContext reader = node.get();
            if (reader == null) {
                return channel -> channel.sendResponse(
                    RestReplies.error(channel, RestStatus.SERVICE_UNAVAILABLE, "node_unavailable", "the serving node is unavailable")
                );
            }
            final var nativeRequest = new org.opensearch.action.admin.cluster.state.ClusterStateRequest().clear().metadata(true);
            final var indicesOptions = nativeRequest.indicesOptions();
            return channel -> reader.threadPool().executor(org.opensearch.threadpool.ThreadPool.Names.GENERIC).execute(() -> {
                try {
                    final var result = reader.services()
                        .actionGate()
                        .run(org.opensearch.action.admin.cluster.state.ClusterStateAction.NAME, nativeRequest, admitted -> {
                            final var selected = (org.opensearch.action.admin.cluster.state.ClusterStateRequest) admitted;
                            final var invalid = selected.validate();
                            if (invalid != null) {
                                throw invalid;
                            }
                            if (selected.routingTable()
                                || selected.nodes()
                                || selected.blocks()
                                || selected.customs()
                                || selected.indices().length != 0
                                || selected.indicesOptions().equals(indicesOptions) == false
                                || selected.waitForMetadataVersion() != null) {
                                throw new org.opensearch.OpenSearchStatusException(
                                    "cluster settings reads support global configuration metadata only; fleet state, index selection "
                                        + "and metadata-version waits are not supported",
                                    RestStatus.NOT_IMPLEMENTED
                                );
                            }
                            final Settings current = selected.metadata() ? metadata.clusterConfig().read().settings() : Settings.EMPTY;
                            final var clusterName = new org.opensearch.cluster.ClusterName(reader.clusterName());
                            // This endpoint exposes the global settings projection, not fleet topology or index metadata.
                            final var state = org.opensearch.cluster.ClusterState.builder(clusterName)
                                .metadata(org.opensearch.cluster.metadata.Metadata.builder().persistentSettings(current))
                                .build();
                            return new org.opensearch.action.admin.cluster.state.ClusterStateResponse(clusterName, state, false);
                        },
                            org.opensearch.serverless.action.ActionGate.identity(
                                org.opensearch.action.admin.cluster.state.ClusterStateResponse.class
                            )
                        );
                    if (result.isWaitForTimedOut()) {
                        throw new org.opensearch.OpenSearchStatusException("cluster settings read timed out", RestStatus.REQUEST_TIMEOUT);
                    }
                    final var state = java.util.Objects.requireNonNull(result.getState(), "cluster settings response has no state");
                    final var settings = new org.opensearch.action.admin.cluster.settings.ClusterGetSettingsResponse(
                        state.metadata().persistentSettings(),
                        state.metadata().transientSettings(),
                        Settings.EMPTY
                    );
                    try (var builder = channel.newBuilder()) {
                        settings.toXContent(builder, channel.request());
                        channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
                    }
                } catch (Exception e) {
                    try {
                        channel.sendResponse(RestReplies.failure(channel, e));
                    } catch (IOException nested) {
                        RestReplies.logResponseFailure(logger, "cluster_settings", nested);
                    }
                }
            });
        }

        final var content = request.hasContent() ? request.content() : null;
        final var mediaType = request.getMediaType();
        final NodeContext serving = node.get();
        if (serving == null) {
            return channel -> channel.sendResponse(
                RestReplies.error(channel, RestStatus.SERVICE_UNAVAILABLE, "node_unavailable", "the serving node is unavailable")
            );
        }
        return channel -> serving.threadPool().executor(org.opensearch.threadpool.ThreadPool.Names.WRITE).execute(() -> {
            try {
                if (content == null) {
                    throw new IllegalArgumentException("a settings update needs a 'persistent' object");
                }
                final Map<String, Object> body;
                try (
                    var parser = mediaType.xContent()
                        .createParser(
                            org.opensearch.core.xcontent.NamedXContentRegistry.EMPTY,
                            org.opensearch.core.xcontent.DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                            content.streamInput()
                        )
                ) {
                    body = parser.map();
                }
                if (body.get("persistent") instanceof Map == false) {
                    throw new IllegalArgumentException("a settings update needs a 'persistent' object");
                }
                if (body.containsKey("transient") && body.get("transient") instanceof Map == false) {
                    throw new IllegalArgumentException("'transient' settings must be an object");
                }
                final var nativeRequest = new ClusterUpdateSettingsRequest().persistentSettings(
                    (Map<String, Object>) body.get("persistent")
                );
                if (body.get("transient") instanceof Map<?, ?> transientSettings) {
                    nativeRequest.transientSettings((Map<String, Object>) transientSettings);
                }
                final var result = serving.services().actionGate().run(ClusterUpdateSettingsAction.NAME, nativeRequest, admitted -> {
                    final var selected = (ClusterUpdateSettingsRequest) admitted;
                    final var invalid = selected.validate();
                    if (invalid != null) {
                        throw invalid;
                    }
                    if (selected.transientSettings().isEmpty() == false) {
                        throw new org.opensearch.OpenSearchStatusException(
                            "transient settings are not supported; use persistent",
                            RestStatus.NOT_IMPLEMENTED
                        );
                    }
                    final Map<String, Object> flat = settingsMap(selected.persistentSettings());
                    final String listKey = ClusterConfig.firstListValue(flat);
                    if (listKey != null) {
                        throw new org.opensearch.OpenSearchStatusException(
                            "'" + listKey + "' is a list; list-valued settings are not supported on this register",
                            RestStatus.NOT_IMPLEMENTED
                        );
                    }
                    admit(node.get(), flat);
                    final Settings written = metadata.clusterConfig().update(flat);
                    applyWritten(node.get(), written);
                    return nativeResponse(written);
                }, org.opensearch.serverless.action.ActionGate.identity(ClusterUpdateSettingsResponse.class));
                try (var builder = channel.newBuilder()) {
                    result.toXContent(builder, channel.request());
                    channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
                }
            } catch (Exception e) {
                try {
                    channel.sendResponse(RestReplies.failure(channel, e));
                } catch (IOException nested) {
                    RestReplies.logResponseFailure(logger, "cluster_settings", nested);
                }
            }
        });
    }

    /** The shell's settings this register is read for: each is applied when a node reads the register. */
    static final java.util.List<org.opensearch.common.settings.Setting<?>> SERVED = java.util.List.of(
        org.opensearch.serverless.node.NodeSettings.SEGMENT_PLACEMENT_CLUSTER,
        org.opensearch.serverless.bucket.BucketSettings.CLUSTER_POLICY,
        org.opensearch.serverless.node.WriteSettings.LOG_COMMITS_CHECKPOINT_MILLIS,
        org.opensearch.serverless.usage.UsageSettings.TENANT_LEVELS,
        org.opensearch.serverless.transport.ReaderPushSettings.TAIL_OVERLAY_CLUSTER,
        org.opensearch.serverless.transport.ReaderPushSettings.REFRESH_VISIBILITY_CLUSTER
    );

    /**
     * Holds the shell's own keys to the settings registry, as core's {@code ClusterSettings} holds every key: an
     * {@code index.serverless.} key, or a {@code serverless.} key no setting defines, is unknown; a defined one the register
     * is never read for is a node setting, which no update reaches. Keys outside the shell's prefixes are left to plugins'
     * own checks, and so is a key a plugin declares. A key Rust nodes read from the shared register is kept. A removal is always
     * allowed, unlike in the Rust port, so a key stored before this check can still be cleared.
     */
    private static void checkRegistry(org.opensearch.serverless.node.NodeContext serving, Map<String, Object> flat) {
        for (Map.Entry<String, Object> entry : flat.entrySet()) {
            final String key = entry.getKey();
            final boolean index = key.startsWith(org.opensearch.serverless.settings.ServerlessSettings.INDEX_PREFIX);
            if (entry.getValue() == null
                || (index == false && key.startsWith(org.opensearch.serverless.settings.ServerlessSettings.NODE_PREFIX) == false)) {
                continue;
            }
            if (org.opensearch.serverless.node.NodeSettings.READ_BY_RUST_NODES.contains(key)
                || (serving != null && serving.pluginClusterSettings().declares(key))) {
                continue;
            }
            final boolean defined = index == false
                && org.opensearch.serverless.settings.ServerlessSettings.all().stream().anyMatch(setting -> setting.match(key));
            if (defined == false) {
                throw new org.opensearch.OpenSearchStatusException(
                    "unknown setting ["
                        + key
                        + "] please check that any required plugins are installed, or check the breaking changes documentation for "
                        + "removed settings",
                    RestStatus.BAD_REQUEST
                );
            }
            if (SERVED.stream().noneMatch(setting -> setting.match(key))) {
                throw new org.opensearch.OpenSearchStatusException(
                    "persistent setting [" + key + "], not dynamically updateable",
                    RestStatus.BAD_REQUEST
                );
            }
        }
    }

    /**
     * Checks persistent settings the way {@code PUT /_cluster/settings} does, so settings written by another route (a
     * snapshot restore) are held to the same rules.
     *
     * @param serving the node whose plugins and settings the checks consult, or null
     * @param flat dotted key to scalar value
     * @throws org.opensearch.OpenSearchStatusException if a value is refused
     */
    public static void admit(org.opensearch.serverless.node.NodeContext serving, Map<String, Object> flat) {
        checkRegistry(serving, flat);
        final Object bucketPolicy = flat.get(org.opensearch.serverless.bucket.BucketSettings.CLUSTER_POLICY.getKey());
        if (bucketPolicy != null) {
            try {
                org.opensearch.serverless.bucket.BucketPolicy.check(String.valueOf(bucketPolicy));
            } catch (IllegalArgumentException e) {
                throw new org.opensearch.OpenSearchStatusException(e.getMessage(), RestStatus.BAD_REQUEST);
            }
        }
        final Object placement = flat.get(org.opensearch.serverless.node.NodeSettings.SEGMENT_PLACEMENT_CLUSTER.getKey());
        if (placement != null) {
            try {
                org.opensearch.serverless.node.SegmentPlacement.check(String.valueOf(placement));
            } catch (IllegalArgumentException e) {
                throw new org.opensearch.OpenSearchStatusException(e.getMessage(), RestStatus.BAD_REQUEST);
            }
        }
        final Object overlay = flat.get(org.opensearch.serverless.transport.ReaderPushSettings.TAIL_OVERLAY_CLUSTER.getKey());
        if (overlay != null) {
            try {
                org.opensearch.serverless.transport.TailOverlays.check(String.valueOf(overlay));
            } catch (IllegalArgumentException e) {
                throw new org.opensearch.OpenSearchStatusException(e.getMessage(), RestStatus.BAD_REQUEST);
            }
        }
        final Object visibility = flat.get(org.opensearch.serverless.transport.ReaderPushSettings.REFRESH_VISIBILITY_CLUSTER.getKey());
        if (visibility != null) {
            try {
                org.opensearch.serverless.transport.RefreshVisibility.check(String.valueOf(visibility));
            } catch (IllegalArgumentException e) {
                throw new org.opensearch.OpenSearchStatusException(e.getMessage(), RestStatus.BAD_REQUEST);
            }
        }
        final Object checkpoint = flat.get(org.opensearch.serverless.node.WriteSettings.LOG_COMMITS_CHECKPOINT_MILLIS.getKey());
        if (checkpoint != null) {
            try {
                org.opensearch.serverless.node.LogCommitCheckpoint.check(serving, checkpoint);
            } catch (IllegalArgumentException e) {
                throw new org.opensearch.OpenSearchStatusException(e.getMessage(), RestStatus.BAD_REQUEST);
            }
        }
        if (serving != null) {
            try {
                serving.pluginClusterSettings().check(flat);
            } catch (IllegalArgumentException e) {
                throw new org.opensearch.OpenSearchStatusException(e.getMessage(), RestStatus.BAD_REQUEST);
            }
        }
    }

    /**
     * Makes settings just written to the register take effect on this node.
     *
     * @param serving the node, or null
     * @param written the register's settings after the write
     */
    public static void applyWritten(org.opensearch.serverless.node.NodeContext serving, Settings written) {
        // This node's next publishes follow at once; the others read the register when the hint below reaches them, or at
        // their next poll if it does not.
        org.opensearch.serverless.node.SegmentPlacement.applyCluster(serving, written);
        // And this node's plugins see their settings change when the write returns, as on a classic node.
        if (serving != null) {
            serving.pluginClusterSettings().apply(written);
            final org.opensearch.serverless.transport.MetaChangeHints hints = org.opensearch.serverless.transport.MetaChangeHints.of(
                serving
            );
            if (hints != null) {
                hints.changed(org.opensearch.serverless.transport.MetaChangeHints.CLUSTER_SETTINGS);
            }
        }
    }

    /** Serializes through the public Settings API so lists and null removals retain their types. */
    private static Map<String, Object> settingsMap(Settings settings) throws IOException {
        try (var builder = org.opensearch.common.xcontent.XContentFactory.jsonBuilder()) {
            builder.startObject();
            settings.toXContent(builder, new org.opensearch.core.xcontent.ToXContent.MapParams(Map.of("flat_settings", "true")));
            builder.endObject();
            return org.opensearch.common.xcontent.XContentHelper.convertToMap(
                org.opensearch.core.common.bytes.BytesReference.bytes(builder),
                true,
                org.opensearch.common.xcontent.XContentType.JSON
            ).v2();
        }
    }

    private static ClusterUpdateSettingsResponse nativeResponse(Settings settings) throws IOException {
        // Core's value constructor is package private; the public parser builds the native response.
        try (var builder = org.opensearch.common.xcontent.XContentFactory.jsonBuilder()) {
            builder.startObject();
            builder.field("acknowledged", true);
            builder.startObject("persistent");
            settings.toXContent(builder, org.opensearch.core.xcontent.ToXContent.EMPTY_PARAMS);
            builder.endObject();
            builder.startObject("transient").endObject();
            builder.endObject();
            try (
                var parser = org.opensearch.common.xcontent.XContentType.JSON.xContent()
                    .createParser(
                        org.opensearch.core.xcontent.NamedXContentRegistry.EMPTY,
                        org.opensearch.core.xcontent.DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                        org.opensearch.core.common.bytes.BytesReference.bytes(builder).streamInput()
                    )
            ) {
                return ClusterUpdateSettingsResponse.fromXContent(parser);
            }
        }
    }

}
