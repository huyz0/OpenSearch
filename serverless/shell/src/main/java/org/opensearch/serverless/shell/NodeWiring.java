/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.serverless.shell;

import org.opensearch.cluster.ClusterName;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.rest.RestController;
import org.opensearch.rest.RestHandler;
import org.opensearch.serverless.node.SearchReadiness;
import org.opensearch.serverless.plugins.PluginActions;
import org.opensearch.serverless.plugins.PluginInjector;
import org.opensearch.serverless.rest.ServerlessHealthHandler;
import org.opensearch.serverless.rest.ServerlessRootHandler;
import org.opensearch.serverless.warm.SearchDrain;
import org.opensearch.telemetry.metrics.noop.NoopMetricsRegistry;
import org.opensearch.usage.UsageService;

import java.util.Set;
import java.util.function.UnaryOperator;

/**
 * Wires {@link ServerlessNode}'s REST and transport layers: the REST controller, authenticated plugin hops, and
 * the plugin actions it serves.
 */
final class NodeWiring {

    private final ServerlessNode node;

    NodeWiring(ServerlessNode node) {
        this.node = node;
    }

    /**
     * The REST surface is an explicit allowlist. Anything not registered here does not
     * exist, and returns 404/501 rather than an empty success.
     */
    RestController buildRestController(ClusterSettings clusterSettings) {
        final UnaryOperator<RestHandler> authentication = node.plugins().restHandlerWrapper(node.threadPool().getThreadContext(), Set.of());
        final RestRequestMetrics metrics = node.telemetry.metrics() == NoopMetricsRegistry.INSTANCE
            ? null
            : new RestRequestMetrics(node.telemetry.metrics());
        final RestController controller = new RestController(
            Set.of(),
            metrics == null ? authentication : handler -> metrics.wrap(handler, authentication),
            node.nodeClient(),
            node.services().circuitBreakerService(),
            new UsageService()
        );
        // Every shell handler is registered behind the system-index guard, rather than each one checking:
        // a guard a handler has to remember to call is a guard that one handler will not call.
        final java.util.function.UnaryOperator<org.opensearch.rest.RestHandler> guarded =
            handler -> org.opensearch.serverless.rest.SystemIndices.guard(handler, node.systemIndices);
        controller.registerHandler(
            guarded.apply(
                new ServerlessRootHandler(
                    node.nodeName(),
                    ClusterName.CLUSTER_NAME_SETTING.get(node.settings()).value(),
                    node.nodeEnvironment()::nodeId
                )
            )
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.indexadmin.IndexAdminHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.DocumentHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.rest.BulkHandler(() -> node, () -> node.metadataPlane())));
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.rest.GetHandler(() -> node, () -> node.metadataPlane())));
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.MultiGetHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.rest.UpdateHandler(() -> node, () -> node.metadataPlane())));
        // Plugin routes last, so a plugin cannot take over an endpoint the shell has already claimed:
        // RestController refuses a duplicate path rather than replacing it, and refusing loudly at boot
        // is the right answer -- a plugin that silently replaced the write path would be a system whose
        // behaviour depends on registration order.
        for (org.opensearch.rest.RestHandler handler : node.plugins()
            .restHandlers(
                node.settings(),
                controller,
                clusterSettings,
                node.services().indexScopedSettings(),
                node.services().indexNameExpressionResolver(),
                () -> node.clusterService().state().nodes()
            )) {
            controller.registerHandler(handler);
        }
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.rest.SearchHandler(() -> node, () -> node.metadataPlane())));
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.CatalogHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.rest.StatsHandler(() -> node, () -> node.metadataPlane())));
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.alias.AliasHandler(() -> node.metadataPlane(), () -> node)));
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.PointInTimeHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.DeleteByQueryHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.rest.TasksHandler(() -> node)));
        // Snapshot/restore, backed by this deployment's own object store rather than a distinct
        // repository backend.
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.snapshot.RepositoryHandler(() -> node.metadataPlane(), () -> node))
        );
        // Read here so that a bad bound refuses the node's start rather than its first restore.
        node.attach(
            org.opensearch.serverless.snapshot.BackgroundRestores.class,
            new org.opensearch.serverless.snapshot.BackgroundRestores(node.settings())
        );
        controller.registerHandler(
            guarded.apply(
                new org.opensearch.serverless.snapshot.SnapshotHandler(
                    () -> node.metadataPlane(),
                    () -> node,
                    new org.opensearch.serverless.snapshot.GlobalStateChecks() {
                        @Override
                        public void template(org.opensearch.serverless.node.NodeContext serving, boolean component, String body)
                            throws Exception {
                            org.opensearch.serverless.rest.TemplateHandler.validateBody(serving, component, body);
                        }

                        @Override
                        public void storedScript(
                            org.opensearch.serverless.node.NodeContext serving,
                            org.opensearch.script.StoredScriptSource source
                        ) {
                            org.opensearch.serverless.rest.StoredScriptHandler.admit(serving, null, source);
                        }

                        @Override
                        public void settings(org.opensearch.serverless.node.NodeContext serving, java.util.Map<String, Object> flat) {
                            org.opensearch.serverless.rest.ClusterSettingsHandler.admit(serving, flat);
                        }

                        @Override
                        public void settingsWritten(
                            org.opensearch.serverless.node.NodeContext serving,
                            org.opensearch.common.settings.Settings written
                        ) {
                            org.opensearch.serverless.rest.ClusterSettingsHandler.applyWritten(serving, written);
                        }
                    }
                )
            )
        );
        // The one piece of /_cluster/* not refused below: cluster/config is one register, exactly
        // like an index descriptor, and this node can answer for it the same honest way it answers for an
        // index -- unlike health, state or stats, which are genuinely cluster-wide and would mislead
        // coming from one node.
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.ClusterSettingsHandler(() -> node.metadataPlane(), () -> node))
        );
        // Cluster-shaped endpoints this deployment can answer honestly. See ClusterHealthHandler for what
        // green is redefined to mean and why, and NodesHandler for why "no node can answer this" stopped
        // being true the moment leases became an address book.
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.ClusterHealthHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(guarded.apply(new org.opensearch.serverless.rest.NodesHandler(() -> node.metadataPlane(), () -> node)));
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.indexadmin.MappingUpdateHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.FieldCapabilitiesHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.ListIndicesHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.indexadmin.SettingsUpdateHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.AnalyzeHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.TemplateHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.PipelineHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.StoredScriptHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.SearchPipelineHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.SearchTemplateHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.RankEvalHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.indexadmin.RolloverHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.indexadmin.DataStreamHandler(() -> node, () -> node.metadataPlane()))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.ValidateAndResolveHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.MultiSearchHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            guarded.apply(new org.opensearch.serverless.rest.ExplainHandler(() -> node.metadataPlane(), () -> node))
        );
        controller.registerHandler(
            new ServerlessHealthHandler(
                () -> node.isStarted(),
                () -> node.membershipSource() == null ? 1 : node.membershipSource().current().size(),
                node.nodeEnvironment()::nodeId
            )
        );

        final org.opensearch.serverless.usage.Guardrails guardrails = node.part(org.opensearch.serverless.usage.Guardrails.class);
        controller.registerHandler(
            new org.opensearch.serverless.rest.UsageHandler(
                () -> guardrails,
                () -> guardrails == null ? null : guardrails.usage(),
                node.nodeEnvironment()::nodeId,
                System.currentTimeMillis()
            )
        );
        controller.registerHandler(
            new org.opensearch.serverless.rest.ServerlessReadyHandler(() -> node.isStarted(), () -> SearchReadiness.of(node))
        );
        controller.registerHandler(
            new org.opensearch.serverless.rest.ServerlessDrainHandler(
                () -> SearchDrain.drain(node, node.metadataPlane()),
                runnable -> node.threadPool().generic().execute(runnable)
            )
        );

        // Then every endpoint a classic node serves and this one refuses, each with its reason.
        RefusedEndpoints.register(controller);
        return controller;
    }

    /**
     * Wraps the plugins' own interceptors in the one that authenticates a plugin's action across a hop.
     *
     * <p>The shell's is outermost on both paths, and that is the point of the ordering rather than an
     * accident of composition: inbound, an unauthenticated plugin action is refused before any plugin's
     * interceptor is given it; outbound, the signature is on the context before a plugin's interceptor
     * runs, so a plugin that inspects or forwards the request sees it as it will go on the wire.
     *
     * <p>Both dependencies are looked up lazily. This runs while the transport service is being built,
     * which is before the router exists and long before the plugins' actions have been constructed.
     *
     * @param fromPlugins what the network module composed from the installed plugins
     * @return the composed interceptor
     */
    org.opensearch.transport.TransportInterceptor authenticatedPeerHops(org.opensearch.transport.TransportInterceptor fromPlugins) {
        final org.opensearch.transport.TransportInterceptor shell = new org.opensearch.serverless.transport.PluginHopAuthentication(
            () -> node.router(),
            name -> node.pluginActionNames.contains(name)
        );
        return new org.opensearch.transport.TransportInterceptor() {
            @Override
            public <
                T extends org.opensearch.transport.TransportRequest> org.opensearch.transport.TransportRequestHandler<T> interceptHandler(
                    String action,
                    String executor,
                    boolean forceExecution,
                    org.opensearch.transport.TransportRequestHandler<T> actualHandler
                ) {
                return shell.interceptHandler(
                    action,
                    executor,
                    forceExecution,
                    fromPlugins.interceptHandler(action, executor, forceExecution, actualHandler)
                );
            }

            @Override
            public AsyncSender interceptSender(AsyncSender sender) {
                return shell.interceptSender(fromPlugins.interceptSender(sender));
            }
        };
    }

    /**
     * Builds the plugins' own transport actions.
     *
     * <p>What a constructor may be given is listed here rather than discovered: the node's own services,
     * and everything the plugins built. The order is most-specific first, so a plugin component that
     * happens to implement one of core's interfaces wins the parameter over the node's own — which is what
     * a plugin means when it declares that parameter.
     *
     * @return the registry
     */
    /**
     * Every action name the installed plugins declare, read from their handler descriptors.
     *
     * @return the names, empty when no plugin contributes an action
     */
    Set<String> declaredPluginActionNames() {
        final Set<String> names = new java.util.HashSet<>();
        for (org.opensearch.plugins.ActionPlugin plugin : node.plugins().filter(org.opensearch.plugins.ActionPlugin.class)) {
            for (org.opensearch.plugins.ActionPlugin.ActionHandler<?, ?> handler : plugin.getActions()) {
                names.add(handler.getAction().name());
            }
        }
        return Set.copyOf(names);
    }

    PluginActions buildPluginActions() {
        final java.util.List<org.opensearch.plugins.ActionPlugin> actionPlugins = node.plugins()
            .filter(org.opensearch.plugins.ActionPlugin.class);
        final boolean inject = node.plugins().plugins().isEmpty() == false;
        if (actionPlugins.isEmpty() && inject == false) {
            return PluginActions.none();
        }
        final java.util.List<Object> services = java.util.List.of(
            // First, so a plugin asking core's injector for a Client gets the NodeClient, as on a classic node.
            node.nodeClient(),
            new org.opensearch.action.support.ActionFilters(new java.util.HashSet<>(node.plugins().actionFilters())),
            node.transportService,
            node.transportService.getTaskManager(),
            node.threadPool(),
            node.services().client(),
            node.clusterService(),
            node.settings(),
            node.services().namedWriteableRegistry(),
            node.services().indexNameExpressionResolver(),
            node.services().circuitBreakerService(),
            node.indicesService(),
            // What a classic node's injector also hands a transport action and plugins ask for by type: index
            // management takes the NodeClient, query insights and others the services below.
            node.nodeClient(),
            node.searchService(),
            node.services().scriptService(),
            node.services().searchXContentRegistry(),
            node.services().resourceWatcherService(),
            node.services().bigArrays(),
            node.services().identityService(),
            node.clusterService().getClusterSettings(),
            node.services().indexScopedSettings(),
            node.nodeEnvironment(),
            node.pluginsService,
            node.indicesService().getAnalysis(),
            // Index management validates replica counts against zone awareness with it; core builds it from
            // the same two arguments in ClusterModule.
            new org.opensearch.cluster.routing.allocation.AwarenessReplicaBalance(
                node.settings(),
                node.clusterService().getClusterSettings()
            ),
            new org.opensearch.env.Environment(node.settings(), null),
            // An action asks for these where a classic node's injector binds them; the shell traces and meters
            // its own work, so a plugin's spans and metrics go nowhere rather than failing its start.
            node.telemetry.tracer(),
            node.telemetry.metrics(),
            // Core services the shell does not run, which plugins take as constructor arguments and use only on
            // paths that do not arise here. The security plugin takes all three: the repositories to check a
            // snapshot restore against (the shell's snapshots go to its own store, so none are registered),
            // the point-in-time service, and the extensions manager (the shell hosts no extensions).
            new org.opensearch.repositories.RepositoriesService(
                node.settings(),
                node.clusterService(),
                node.transportService,
                java.util.Map.of(),
                java.util.Map.of(),
                node.threadPool()
            ),
            new org.opensearch.action.search.SearchTransportService(node.transportService, NodeWiring.unwrapped()),
            noExtensions()
        );
        if (inject) {
            node.pluginInjector = PluginInjector.build(node.plugins().plugins(), services, node.plugins().components());
        }
        // Each action's constructor is resolved against the node's services and the components *its own*
        // plugin built -- never another plugin's. The aggregate list used to be offered to every action,
        // so a plugin could take a constructor argument of a type only some other plugin's component
        // satisfied, and get that plugin's private object handed to it by reflection.
        return PluginActions.build(actionPlugins, plugin -> {
            final java.util.List<Object> available = new java.util.ArrayList<>(
                node.plugins().componentsOf((org.opensearch.plugins.Plugin) plugin)
            );
            available.addAll(services);
            return available;
        }, node.pluginInjector);
    }

    private org.opensearch.extensions.ExtensionsManager noExtensions() {
        try {
            return new org.opensearch.extensions.NoopExtensionsManager(node.services().identityService());
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** Search responses passed on as they are: core wraps them to collect per-node stats, which nothing reads here. */
    @SuppressWarnings("rawtypes")
    private static <
        C,
        L extends org.opensearch.core.action.ActionListener>
        java.util.function.BiFunction<C, L, org.opensearch.core.action.ActionListener>
        unwrapped() {
        return (connection, listener) -> listener;
    }
}
