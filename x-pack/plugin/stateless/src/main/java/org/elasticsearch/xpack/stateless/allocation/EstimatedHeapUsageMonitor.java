/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.allocation;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.ClusterInfo;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.routing.RerouteService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.unit.RatioValue;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.GatewayService;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class EstimatedHeapUsageMonitor {

    /**
     * Configures the resource usage and watermarks observed by an {@link EstimatedHeapUsageMonitor}.
     *
     * @param description human-readable resource description used in log messages and reroute reasons
     * @param thresholdEnabledSetting setting that enables monitoring
     * @param lowWatermarkSetting low watermark setting
     * @param highWatermarkEnabledSetting setting that enables the high watermark
     * @param highWatermarkSetting high watermark setting
     * @param rerouteIntervalSetting minimum interval between reroutes retried for nodes that remain above the high watermark
     * @param nodeUsagePercentages extracts the resource usage percentage from cluster information and state, for each node
     *                             the corresponding allocation decider applies to
     */
    public record Configuration(
        String description,
        Setting<Boolean> thresholdEnabledSetting,
        Setting<RatioValue> lowWatermarkSetting,
        Setting<Boolean> highWatermarkEnabledSetting,
        Setting<RatioValue> highWatermarkSetting,
        Setting<TimeValue> rerouteIntervalSetting,
        BiFunction<ClusterInfo, ClusterState, Map<String, Double>> nodeUsagePercentages
    ) {}

    private static final Logger logger = LogManager.getLogger(EstimatedHeapUsageMonitor.class);

    private final Supplier<ClusterState> clusterStateSupplier;
    private final LongSupplier currentTimeMillisSupplier;
    private final RerouteService rerouteService;
    private final String description;
    private final BiFunction<ClusterInfo, ClusterState, Map<String, Double>> nodeUsagePercentages;
    private volatile boolean thresholdEnabled;
    private volatile boolean highWatermarkEnabled;
    private volatile RatioValue lowWatermark;
    private volatile RatioValue highWatermark;
    private volatile TimeValue minimumRerouteInterval;
    // Only read and written by onNewInfo, and InternalClusterInfoService serializes refreshes.
    private long lastRerouteTimeMillis = 0;
    private final AtomicReference<Set<String>> lastKnownNodeIdsExceedingLowWatermark = new AtomicReference<>(Set.of());
    private final AtomicReference<Set<String>> lastKnownNodeIdsExceedingHighWatermark = new AtomicReference<>(Set.of());

    /**
     * Creates a monitor for the resource described by {@code configuration}.
     */
    public EstimatedHeapUsageMonitor(
        ClusterSettings clusterSettings,
        LongSupplier currentTimeMillisSupplier,
        Supplier<ClusterState> clusterStateSupplier,
        RerouteService rerouteService,
        Configuration configuration
    ) {
        this.clusterStateSupplier = clusterStateSupplier;
        this.currentTimeMillisSupplier = currentTimeMillisSupplier;
        this.rerouteService = rerouteService;
        this.description = configuration.description();
        this.nodeUsagePercentages = configuration.nodeUsagePercentages();
        clusterSettings.initializeAndWatch(configuration.thresholdEnabledSetting(), newValue -> this.thresholdEnabled = newValue);
        clusterSettings.initializeAndWatch(configuration.lowWatermarkSetting(), newValue -> this.lowWatermark = newValue);
        clusterSettings.initializeAndWatch(configuration.highWatermarkEnabledSetting(), newValue -> this.highWatermarkEnabled = newValue);
        clusterSettings.initializeAndWatch(configuration.highWatermarkSetting(), newValue -> this.highWatermark = newValue);
        clusterSettings.initializeAndWatch(configuration.rerouteIntervalSetting(), newValue -> this.minimumRerouteInterval = newValue);
    }

    /**
     * Reroutes when a node drops below the low watermark or newly exceeds the high watermark. While a node stays above the high
     * watermark, retries the reroute at most once per {@link #minimumRerouteInterval}.
     */
    public void onNewInfo(ClusterInfo clusterInfo) {
        final ClusterState clusterState = clusterStateSupplier.get();
        if (clusterState.blocks().hasGlobalBlock(GatewayService.STATE_NOT_RECOVERED_BLOCK)) {
            logger.trace("skipping monitor as the cluster state is not recovered yet");
            return;
        }

        if (thresholdEnabled == false) {
            logger.trace("skipping monitor as the {} usage threshold is disabled", description);
            return;
        }

        final Map<String, Double> usagesByNode = nodeUsagePercentages.apply(clusterInfo, clusterState);
        final long currentTimeMillis = currentTimeMillisSupplier.getAsLong();
        final long timeSinceLastRerouteMillis = currentTimeMillis - lastRerouteTimeMillis;
        final boolean intervalElapsed = timeSinceLastRerouteMillis >= minimumRerouteInterval.millis();
        final var nodeIdsExceedingLowWatermark = usagesByNode.entrySet()
            .stream()
            .filter(entry -> entry.getValue() > lowWatermark.getAsPercent())
            .map(Map.Entry::getKey)
            .collect(Collectors.toUnmodifiableSet());

        final var previousNodeIds = lastKnownNodeIdsExceedingLowWatermark.getAndSet(nodeIdsExceedingLowWatermark);
        if (nodeIdsExceedingLowWatermark.containsAll(previousNodeIds) == false) {
            if (logger.isDebugEnabled()) {
                logger.debug(
                    Strings.format(
                        "%s usages dropped below the low watermark [%.2f] for nodes %s, triggering reroute",
                        description,
                        lowWatermark.getAsPercent(),
                        Sets.difference(previousNodeIds, nodeIdsExceedingLowWatermark)
                    )
                );
            }
            final String reason = description + " usages drop below low watermark";
            lastRerouteTimeMillis = currentTimeMillis;
            rerouteService.reroute(
                reason,
                Priority.NORMAL,
                ActionListener.wrap(
                    ignored -> logger.trace("{} reroute successful", reason),
                    e -> logger.debug(() -> Strings.format("reroute failed, reason: %s", reason), e)
                )
            );
        }

        if (highWatermarkEnabled) {
            final var nodeIdsExceedingHighWatermark = usagesByNode.entrySet()
                .stream()
                .filter(entry -> entry.getValue() > highWatermark.getAsPercent())
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());

            // Reroute when a node newly exceeds the high watermark, and retry once the reroute interval has elapsed while a node
            // stays above it. A node's estimate can dip below the high watermark and come back above it between two refreshes,
            // which would not count as a new crossing. A reroute can only move shards to a node at or below the low watermark,
            // so only retry if one exists.
            final var previousHighWatermarkNodeIds = lastKnownNodeIdsExceedingHighWatermark.getAndSet(nodeIdsExceedingHighWatermark);
            final var nodeIdsNewlyExceedingHighWatermark = Sets.difference(nodeIdsExceedingHighWatermark, previousHighWatermarkNodeIds);
            final boolean anyNodeAtOrBelowLowWatermark = nodeIdsExceedingLowWatermark.size() < usagesByNode.size();
            final boolean anyNodeNewlyExceedingHighWatermark = nodeIdsNewlyExceedingHighWatermark.isEmpty() == false;
            final boolean retryForNodesAboveHighWatermark = nodeIdsExceedingHighWatermark.isEmpty() == false
                && anyNodeAtOrBelowLowWatermark;
            if (anyNodeNewlyExceedingHighWatermark || (retryForNodesAboveHighWatermark && intervalElapsed)) {
                if (logger.isDebugEnabled()) {
                    logger.debug(
                        anyNodeNewlyExceedingHighWatermark
                            ? Strings.format(
                                "%s usages exceeded the high watermark [%.2f] for nodes %s, triggering reroute",
                                description,
                                highWatermark.getAsPercent(),
                                nodeIdsNewlyExceedingHighWatermark
                            )
                            : Strings.format(
                                "%s usages for nodes %s remain above the high watermark [%.2f], retrying reroute",
                                description,
                                nodeIdsExceedingHighWatermark,
                                highWatermark.getAsPercent()
                            )
                    );
                }
                final String reason = anyNodeNewlyExceedingHighWatermark
                    ? description + " usages exceeded high watermark"
                    : description + " usages remain above high watermark";
                lastRerouteTimeMillis = currentTimeMillis;
                rerouteService.reroute(
                    reason,
                    Priority.NORMAL,
                    ActionListener.wrap(
                        ignored -> logger.trace("{} reroute successful", reason),
                        e -> logger.debug(() -> Strings.format("reroute failed, reason: %s", reason), e)
                    )
                );
            } else if (retryForNodesAboveHighWatermark) {
                logger.debug(
                    "not retrying reroute for nodes {} above the {} high watermark, last reroute was [{}] ago",
                    nodeIdsExceedingHighWatermark,
                    description,
                    TimeValue.timeValueMillis(timeSinceLastRerouteMillis)
                );
            }
        } else {
            lastKnownNodeIdsExceedingHighWatermark.set(Set.of());
        }
    }
}
