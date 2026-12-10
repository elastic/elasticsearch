/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.ssl.SSLService;
import org.elasticsearch.xpack.core.ssl.SslProfile;

import java.time.Clock;
import java.util.Collection;
import java.util.List;

/**
 * Reports the CPU time of ES|QL queries over external sources, so that Data Federation can be metered: to the Elastic Usage API on
 * hosted deployments, or to the usage store of the cluster on self-managed ones (see {@link SinkMode}).
 * It is a separate plugin so that it ships in the default distribution but does nothing unless Cloud enables it with
 * {@code xpack.esql.usage_reporting.enabled}.
 * <p>
 * It is loaded only where stateless is not enabled ({@code STATEFUL_ONLY}): Serverless has its own collector, and two meters would
 * count the same queries twice, the worst error possible here. If it is loaded on a stateless node anyway, {@code createComponents}
 * builds nothing, whatever the settings, and logs one ERROR.
 * <p>
 * Life cycle: the {@link UsageListener} is created by ES|QL's extension loader before anything else and asks this plugin for the
 * {@link #accumulator()}, a no-op until {@link #createComponents} has built the real pieces. That happens only when the plugin
 * is enabled and a sink is chosen, once, by {@link SinkMode#choose}: a complete Usage API configuration, else a local store if there is
 * one (never on a node that looks hosted: a deployment or cluster id is set), else nothing (one WARN, or one ERROR listing what is
 * wrong when the Usage API configuration was started but not finished).
 * The reporter and the publisher are returned from {@code createComponents} as one {@link UsageReportingLifecycle}, so that the
 * node, not this plugin, starts the reporter once the node starts, stops it (final flush) while the node is still running, and
 * closes the publisher.
 */
public class EsqlUsageReportingPlugin extends Plugin {

    private static final Logger logger = LogManager.getLogger(EsqlUsageReportingPlugin.class);

    private volatile UsageAccumulator accumulator = NoopUsageAccumulator.INSTANCE;
    private volatile boolean reportExempt;

    @Override
    public List<Setting<?>> getSettings() {
        return UsageReportingSettings.settings();
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        // Second, independent protection against double metering: Serverless has its own collector, and the loader should never load
        // this plugin there (STATEFUL_ONLY). Whether to stay inactive depends on no setting of this plugin, so that no configuration can
        // switch it off.
        Settings nodeSettings = services.environment().settings();
        if (DiscoveryNode.isStateless(nodeSettings)) {
            logger.error(
                "{}",
                UsageReportingLogs.line(
                    UsageReportingLogs.INACTIVE,
                    "deployment",
                    UsageReportingSettings.DEPLOYMENT_ID.get(nodeSettings),
                    "reason",
                    "stateless",
                    "detail",
                    "usage reporting is loaded on a stateless node, where it must never run, nothing is reported"
                )
            );
            return List.of();
        }
        UsageReportingSettings settings = UsageReportingSettings.of(nodeSettings);
        if (settings.enabled() == false) {
            return List.of();
        }
        // Like missing settings, a failure to build the pieces must not stop the node: it stays inactive.
        try {
            // A complete Usage API configuration decides without looking for a local store; only otherwise is the factory asked.
            SinkMode mode = SinkMode.choose(settings, () -> localSinkFactory().isAvailable(services));
            List<String> problems = settings.problems();
            if (mode == SinkMode.NONE) {
                logNoSink(settings, problems);
                return List.of();
            }
            UsageReportingLifecycle lifecycle = activate(settings, mode, services);
            if (SinkMode.partlyConfigured(settings)) {
                // Logged only once the local store is built, so that the line is true. No usage is lost, because a local store takes it,
                // but Cloud is expected to inject all of it or nothing.
                logger.error(
                    "{}",
                    UsageReportingLogs.line(
                        UsageReportingLogs.PARTIAL_CONFIGURATION,
                        "deployment",
                        settings.deploymentId(),
                        "detail",
                        "the Usage API configuration is incomplete or invalid, the usage goes to the local store: " + problems
                    )
                );
            }
            logger.info(
                "{}",
                UsageReportingLogs.line(UsageReportingLogs.SINK_SELECTED, "sink", mode.label(), "deployment", settings.deploymentId())
            );
            return List.of(lifecycle);
        } catch (Exception e) {
            logger.error(
                "{}",
                UsageReportingLogs.line(
                    UsageReportingLogs.INACTIVE,
                    "deployment",
                    settings.deploymentId(),
                    "reason",
                    "startup_failure",
                    "detail",
                    "usage reporting failed to start and nothing is reported: " + e
                ),
                e
            );
            return List.of();
        }
    }

    /** Enabled, but there is nowhere to send the usage: one line, ERROR if the Usage API configuration was started but not finished. */
    private static void logNoSink(UsageReportingSettings settings, List<String> problems) {
        if (SinkMode.partlyConfigured(settings)) {
            logger.error(
                "{}",
                UsageReportingLogs.line(
                    UsageReportingLogs.INACTIVE,
                    "deployment",
                    settings.deploymentId(),
                    "reason",
                    "configuration",
                    "detail",
                    "usage reporting is enabled but its configuration is incomplete or invalid, nothing is reported: " + problems
                )
            );
        } else {
            logger.warn(
                "{}",
                UsageReportingLogs.line(
                    UsageReportingLogs.NO_SINK,
                    "deployment",
                    settings.deploymentId(),
                    "detail",
                    "usage reporting is enabled but there is neither a Usage API configuration nor a local usage store, nothing is reported"
                )
            );
        }
    }

    /**
     * Builds the pieces and, only when all of them are built, makes the accumulator visible to the listener, so that a failure
     * leaves the plugin inactive. Nothing runs yet: the reporter starts with the node.
     */
    UsageReportingLifecycle activate(UsageReportingSettings settings, SinkMode mode, PluginServices services) {
        assert mode != SinkMode.NONE : "nothing is built without a sink";
        // The node id comes from the node environment: the cluster service has no local node until the node has started,
        // which is after createComponents.
        String nodeId = services.nodeEnvironment().nodeId();
        SourceIdentity identity = switch (mode) {
            case USAGE_API -> new SourceIdentity(
                nodeId,
                settings.deploymentId(),
                settings.clusterId(),
                settings.provider(),
                settings.region()
            );
            case LOCAL_STORE -> SourceIdentity.local(nodeId);
            case NONE -> throw new AssertionError("nothing is built without a sink");
        };
        // Created here, not in createComponents, so that a plugin that stays inactive registers no metric at all.
        UsageReportingMetrics metrics = newMetrics(services);
        UsagePublisher newPublisher = null;
        UsageAccumulator newAccumulator;
        UsageReporter newReporter;
        boolean built = false;
        try {
            newAccumulator = UsageComponents.newAccumulator(settings, metrics);
            newPublisher = mode == SinkMode.USAGE_API
                ? buildPublisher(settings, metrics)
                : localSinkFactory().create(settings, metrics, services);
            newReporter = buildReporter(settings, newAccumulator, newPublisher, identity, services, metrics);
            built = true;
        } finally {
            // Whatever is thrown, an Error included: no lifecycle component owns the publisher and the metrics yet.
            if (built == false) {
                Releasables.closeWhileHandlingException(newPublisher, metrics);
            }
        }
        // The local store has no exemption field: its usage is never exempt, whatever the setting says.
        this.reportExempt = settings.reportExempt() && mode == SinkMode.USAGE_API;
        this.accumulator = newAccumulator;
        return new UsageReportingLifecycle(newReporter, newPublisher, metrics, settings.deploymentId(), this::deactivate);
    }

    /** The on-prem usage store; a seam, until the real one exists the default says there is none. */
    LocalSinkFactory localSinkFactory() {
        return LocalSinkFactory.NONE;
    }

    /**
     * The metrics are best effort: a registry that refuses an instrument must not keep the usage from being reported, so the
     * reporting then runs with metrics that publish nothing (the log lines are not affected).
     */
    private static UsageReportingMetrics newMetrics(PluginServices services) {
        try {
            return new UsageReportingMetrics(services.telemetryProvider().getMeterRegistry(), Clock.systemUTC());
        } catch (Exception e) {
            logger.warn("could not register the metrics of the usage reporting, they are not published", e);
            return UsageReportingMetrics.noop();
        }
    }

    /** The reporter could not start: the listener goes back to a no-op accumulator, and the node keeps running. */
    private void deactivate() {
        this.accumulator = NoopUsageAccumulator.INSTANCE;
        this.reportExempt = false;
    }

    /** Builds the publisher; a seam so that tests can observe when it is closed. */
    UsagePublisher buildPublisher(UsageReportingSettings settings, UsageReportingMetrics metrics) {
        return UsageComponents.newPublisher(settings, sslProfile(), metrics);
    }

    /**
     * The profile of {@code xpack.esql.usage_reporting.ssl}. X-pack-core builds its SSL service, which resolves the prefix declared
     * by {@link UsageSslProfile}, before this plugin's {@code createComponents}. A seam, because there is no SSL service in a unit
     * test.
     */
    SslProfile sslProfile() {
        return getSslService().profile(UsageReportingSettings.SSL_PREFIX);
    }

    /**
     * The SSL service of x-pack-core. Overridable by tests, like in the other x-pack plugins: the shared one is a JVM-wide static
     * that the in-JVM test clusters (which run several nodes in one JVM) never set, so their local-state wrappers of this plugin
     * override this method with the service of their node.
     */
    protected SSLService getSslService() {
        return XPackPlugin.getSharedSslService();
    }

    /** Builds the reporter with the other pieces; a seam so that tests can make the reporter fail. */
    UsageReporter buildReporter(
        UsageReportingSettings settings,
        UsageAccumulator accumulator,
        UsagePublisher publisher,
        SourceIdentity identity,
        PluginServices services,
        UsageReportingMetrics metrics
    ) {
        return UsageComponents.newReporter(
            settings,
            accumulator,
            UsageComponents.newRecordBuilder(settings),
            UsageComponents.newPendingStore(settings, metrics),
            publisher,
            identity,
            services.threadPool(),
            Clock.systemUTC(),
            metrics
        );
    }

    /** The accumulator that {@link UsageListener} feeds: a no-op until the plugin has built the real one. */
    UsageAccumulator accumulator() {
        return accumulator;
    }

    /** Whether the usage of queries that did not succeed is to be accumulated, as exempt. */
    boolean reportExempt() {
        return reportExempt;
    }
}
