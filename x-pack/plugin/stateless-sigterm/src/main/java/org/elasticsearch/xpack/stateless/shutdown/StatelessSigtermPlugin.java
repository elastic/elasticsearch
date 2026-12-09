/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.shutdown;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.node.internal.TerminationHandler;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.xpack.shutdown.NodeSeenService;
import org.elasticsearch.xpack.shutdown.RestGetShutdownStatusAction;
import org.elasticsearch.xpack.shutdown.ShutdownPlugin;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Replaces the Node Shutdown plugin to make it work as desired for stateless, which is primarily converting how k8s wants to talk to
 * Elasticsearch (SIGTERM, you're welcome) into Node Shutdown requests.
 */
public class StatelessSigtermPlugin extends ShutdownPlugin {
    private SigtermTerminationHandler terminationHandler;
    /**
     * The maximum amount of time to wait for an orderly shutdown.
     */
    public static final Setting<TimeValue> TIMEOUT_SETTING = Setting.timeSetting(
        "stateless.sigterm.timeout",
        new TimeValue(1, TimeUnit.HOURS),
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    public static final Setting<TimeValue> POLL_INTERVAL_SETTING = Setting.timeSetting(
        "stateless.sigterm.poll_interval",
        new TimeValue(1, TimeUnit.MINUTES),
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    /**
     * How long a node may keep running after its shard migration completed before it logs a warning. Once the shard migration is
     * complete we would expect the node to shutdown soon, so each such warning needs investigating.
     */
    public static final Setting<TimeValue> LINGERING_NODE_WARN_THRESHOLD_SETTING = Setting.positiveTimeSetting(
        "stateless.sigterm.lingering_node_warn_threshold",
        new TimeValue(5, TimeUnit.MINUTES),
        Setting.Property.NodeScope
    );

    @Override
    public Collection<?> createComponents(PluginServices services) {
        ClusterService clusterService = services.clusterService();

        this.terminationHandler = new SigtermTerminationHandler(
            services.client(),
            services.threadPool(),
            services.clusterService(),
            services.remoteTransportClient(),
            POLL_INTERVAL_SETTING.get(clusterService.getSettings()),
            TIMEOUT_SETTING.get(clusterService.getSettings()),
            services.nodeEnvironment().nodeId(),
            new SigtermShutdownMetrics(services.telemetryProvider().getMeterRegistry()),
            (command, delay) -> SigtermTerminationHandler.runOnOwnTimer(
                EsExecutors.threadName(clusterService.getSettings(), "sigterm_lingering_node_watchdog"),
                command,
                delay
            ),
            LINGERING_NODE_WARN_THRESHOLD_SETTING.get(clusterService.getSettings())
        );

        NodeSeenService nodeSeenService = new NodeSeenService(clusterService);
        SigtermShutdownCleanupService shutdownCleanupService = new SigtermShutdownCleanupService(clusterService, services.rerouteService());
        clusterService.addListener(shutdownCleanupService);
        return List.of(nodeSeenService, shutdownCleanupService);
    }

    @Override
    public List<RestHandler> getRestHandlers(
        RestHandlersServices restHandlersServices,
        Supplier<DiscoveryNodes> nodesInCluster,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        // Nothing should be calling the Put or Delete Shutdown APIs from the REST layer, so don't register them.
        // Exposing Get Status internally will be useful for troubleshooting.
        return Collections.singletonList(new RestGetShutdownStatusAction());
    }

    @Override
    public List<Setting<?>> getSettings() {
        return List.of(TIMEOUT_SETTING, POLL_INTERVAL_SETTING, LINGERING_NODE_WARN_THRESHOLD_SETTING);
    }

    TerminationHandler getTerminationHandler() {
        return this.terminationHandler;
    }
}
