/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.apache.logging.log4j.Level;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.component.LifecycleComponent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginBundle;
import org.elasticsearch.plugins.PluginDescriptor;
import org.elasticsearch.plugins.PluginsLoader;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.core.ssl.SslProfile;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** ExtrasFS adds entries to the plugins directory of the loader test, which treats each entry as a plugin. */
@LuceneTestCase.SuppressFileSystems(value = "ExtrasFS")
public class EsqlUsageReportingPluginTests extends ESTestCase {

    /** The node's recording registry, to see what the plugin registers; a real class, only its registry is replaced. */
    private final RecordingMeterRegistry meters = new RecordingMeterRegistry();
    private final TelemetryProvider telemetryProvider = new TelemetryProvider.NoopTelemetryProvider() {
        @Override
        public MeterRegistry getMeterRegistry() {
            return registryUnderTest;
        }
    };
    /** The registry the node hands out; a test replaces it with one that refuses instruments. */
    private MeterRegistry registryUnderTest = meters;

    private List<String> registeredMetrics() {
        List<String> names = new ArrayList<>();
        for (InstrumentType type : InstrumentType.values()) {
            names.addAll(meters.getRecorder().getRegisteredMetrics(type));
        }
        return names;
    }

    private List<String> registeredAsyncMetrics() {
        List<String> names = new ArrayList<>(meters.getRecorder().getRegisteredMetrics(InstrumentType.LONG_ASYNC_GAUGE));
        names.addAll(meters.getRecorder().getRegisteredMetrics(InstrumentType.LONG_ASYNC_COUNTER));
        return names;
    }

    private static Settings.Builder complete() {
        return Settings.builder()
            .put(UsageReportingSettings.ENABLED.getKey(), true)
            .put(UsageReportingSettings.URL.getKey(), "https://usage.example.com")
            .put(UsageReportingSettings.DEPLOYMENT_ID.getKey(), "d")
            .put(UsageReportingSettings.CLUSTER_ID.getKey(), "c")
            .put(UsageReportingSettings.PROVIDER.getKey(), "aws")
            .put(UsageReportingSettings.REGION.getKey(), "eu-west-1")
            .put(UsageReportingSettings.SSL_PREFIX + ".certificate", "client.crt")
            .put(UsageReportingSettings.SSL_PREFIX + ".key", "client.key");
    }

    /** A unit test has no SSL service of x-pack-core to resolve the profile from, and the no-op publisher does not need one. */
    private static class TestPlugin extends EsqlUsageReportingPlugin {
        /**
         * No store by default: the real factory looks at the feature flag of the store plugin, which is on in snapshot builds and off in
         * release builds, and these tests must not depend on the build. {@link StoreLocalSinkFactoryTests} covers the real one.
         */
        @Override
        LocalSinkFactory localSinkFactory() {
            return LocalSinkFactory.NONE;
        }

        @Override
        SslProfile sslProfile() {
            return null;
        }

        /** There is no SSL profile here, and these tests are not about sending: the real publisher needs a profile. */
        @Override
        UsagePublisher buildPublisher(UsageReportingSettings settings, UsageReportingMetrics metrics) {
            return NoopUsagePublisher.INSTANCE;
        }
    }

    /**
     * Runs {@code createComponents} with real settings, environment, thread pool and cluster service. Only the
     * {@link Plugin.PluginServices} interface is mocked: it has sixteen accessors of which the plugin reads four.
     */
    private Collection<?> createComponents(EsqlUsageReportingPlugin plugin, Settings settings) throws Exception {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try (
            ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
            NodeEnvironment nodeEnvironment = newNodeEnvironment()
        ) {
            Environment environment = TestEnvironment.newEnvironment(
                Settings.builder().put(settings).put("path.home", createTempDir()).build()
            );
            Plugin.PluginServices services = mock(Plugin.PluginServices.class);
            when(services.environment()).thenReturn(environment);
            when(services.clusterService()).thenReturn(clusterService);
            when(services.nodeEnvironment()).thenReturn(nodeEnvironment);
            when(services.threadPool()).thenReturn(threadPool);
            when(services.telemetryProvider()).thenReturn(telemetryProvider);
            return plugin.createComponents(services);
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * A plugin whose reporter and publisher only record what is done to them, because the real ones do not exist yet and the order
     * matters: the final flush of the reporter needs the publisher.
     */
    private static class RecordingPlugin extends TestPlugin {
        final List<String> events = new ArrayList<>();
        private final boolean failToBuildReporter;
        private final boolean failToStartReporter;
        boolean reporterCloseError;
        boolean reporterCloseFailure;
        boolean buildError;

        RecordingPlugin(boolean failToBuildReporter, boolean failToStartReporter) {
            this.failToBuildReporter = failToBuildReporter;
            this.failToStartReporter = failToStartReporter;
        }

        @Override
        UsagePublisher buildPublisher(UsageReportingSettings settings, UsageReportingMetrics metrics) {
            return new UsagePublisher() {
                @Override
                public PublishResult publish(List<UsageRecord> records) {
                    return PublishResult.empty();
                }

                @Override
                public void close() {
                    events.add("publisher closed");
                }
            };
        }

        @Override
        UsageReporter buildReporter(
            UsageReportingSettings settings,
            UsageAccumulator accumulator,
            UsagePublisher publisher,
            SourceIdentity identity,
            PluginServices services,
            UsageReportingMetrics metrics
        ) {
            if (buildError) {
                throw new AssertionError("build error");
            }
            if (failToBuildReporter) {
                throw new IllegalStateException("cannot build");
            }
            return new UsageReporter() {
                @Override
                public void start() {
                    events.add("reporter started");
                    if (failToStartReporter) {
                        throw new IllegalStateException("cannot start");
                    }
                }

                @Override
                public void tick(Instant now) {}

                @Override
                public void close() {
                    events.add("reporter closed");
                    if (reporterCloseError) {
                        throw new AssertionError("reporter close error");
                    }
                    if (reporterCloseFailure) {
                        throw new IllegalStateException("flush failed");
                    }
                }
            };
        }
    }

    private static LifecycleComponent lifecycleOf(Collection<?> components) {
        assertThat(components.size(), equalTo(1));
        Object component = components.iterator().next();
        assertThat(component, instanceOf(LifecycleComponent.class));
        return (LifecycleComponent) component;
    }

    public void testDisabledByDefaultBuildsNothing() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no error", EsqlUsageReportingPlugin.class.getCanonicalName(), Level.ERROR, "*")
            );
            EsqlUsageReportingPlugin plugin = new TestPlugin();
            assertThat(createComponents(plugin, Settings.EMPTY), empty());
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
            assertThat(plugin.reportExempt(), is(false));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testEnabledAndCompleteReturnsALifecycleComponent() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no error", EsqlUsageReportingPlugin.class.getCanonicalName(), Level.ERROR, "*")
            );
            EsqlUsageReportingPlugin plugin = new TestPlugin();
            LifecycleComponent component = lifecycleOf(
                createComponents(plugin, complete().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build())
            );
            assertThat(plugin.reportExempt(), is(true));
            assertThat(plugin.accumulator(), instanceOf(AtomicUsageAccumulator.class));
            component.start();
            component.close();
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testADisabledPluginRegistersNoMetric() throws Exception {
        assertThat(createComponents(new TestPlugin(), Settings.EMPTY), empty());
        assertThat(registeredMetrics(), empty());
    }

    public void testAnIncompletePluginRegistersNoMetric() throws Exception {
        assertThat(
            createComponents(new TestPlugin(), Settings.builder().put(UsageReportingSettings.ENABLED.getKey(), true).build()),
            empty()
        );
        assertThat(registeredMetrics(), empty());
    }

    public void testAnEnabledPluginRegistersItsMetricsAndTheNodeUnregistersTheAsynchronousOnesWhenItCloses() throws Exception {
        EsqlUsageReportingPlugin plugin = new TestPlugin();
        LifecycleComponent component = lifecycleOf(createComponents(plugin, complete().build()));

        assertThat(
            registeredMetrics(),
            hasItems(
                UsageReportingMetrics.REQUESTS_TOTAL,
                UsageReportingMetrics.ERRORS_TOTAL,
                UsageReportingMetrics.REQUEST_DURATION,
                UsageReportingMetrics.REQUEST_SIZE,
                UsageReportingMetrics.CYCLES_TOTAL,
                UsageReportingMetrics.RECORDS_SENT_TOTAL,
                UsageReportingMetrics.USAGE_SENT_MILLIS_TOTAL,
                UsageReportingMetrics.RECORDS_DROPPED_TOTAL,
                UsageReportingMetrics.RECORDS_PENDING,
                UsageReportingMetrics.RECORDS_PENDING_OLDEST_AGE,
                UsageReportingMetrics.CPU_NANOS_TOTAL
            )
        );
        assertThat(registeredMetrics(), everyItem(startsWith("es.esql.usage_reporting.")));

        // Not started: the thread pool of this test is gone once the components are built. The close is what unregisters.
        assertThat(registeredAsyncMetrics(), not(empty()));
        component.close();
        assertThat(registeredAsyncMetrics(), empty());
    }

    public void testTheQueryThreadFeedsTheCpuCounterThatTheNodeReads() throws Exception {
        EsqlUsageReportingPlugin plugin = new TestPlugin();
        LifecycleComponent component = lifecycleOf(createComponents(plugin, complete().build()));
        plugin.accumulator().record(QueryMetricsListener.Outcome.SUCCESS, Map.of(QueryMetricsListener.CPU_NANOS, 42L));

        meters.getRecorder().collect();
        List<Measurement> measurements = meters.getRecorder()
            .getMeasurements(InstrumentType.LONG_ASYNC_COUNTER, UsageReportingMetrics.CPU_NANOS_TOTAL);
        assertThat(
            measurements.stream()
                .filter(m -> m.attributes().equals(Map.of(UsageReportingMetrics.OUTCOME_ATTRIBUTE, "success")))
                .mapToLong(Measurement::getLong)
                .sum(),
            equalTo(42L)
        );
        component.close();
    }

    public void testFailureToBuildTheReporterUnregistersTheMetrics() throws Exception {
        RecordingPlugin plugin = new RecordingPlugin(true, false);
        assertThat(createComponents(plugin, complete().build()), empty());
        assertThat(registeredAsyncMetrics(), empty());
    }

    public void testFailureToBuildLogsOneErrorAndStaysInactive() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "failed to start",
                    EsqlUsageReportingPlugin.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting inactive: deployment=\"d\" reason=\"startup_failure\" detail=\""
                        + "usage reporting failed to start and nothing is reported: java.lang.IllegalStateException: boom\""
                )
            );
            EsqlUsageReportingPlugin plugin = new TestPlugin() {
                @Override
                UsageReportingLifecycle activate(UsageReportingSettings settings, SinkMode mode, PluginServices services) {
                    throw new IllegalStateException("boom");
                }
            };
            assertThat(createComponents(plugin, complete().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build()), empty());
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
            assertThat(plugin.reportExempt(), is(false));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testFailureToBuildTheReporterClosesThePublisher() throws Exception {
        RecordingPlugin plugin = new RecordingPlugin(true, false);
        assertThat(createComponents(plugin, complete().build()), empty());
        assertThat(plugin.events, equalTo(List.of("publisher closed")));
        assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
    }

    /** Nothing runs while the components are built: the node starts the reporter, stops it, and then closes the publisher. */
    public void testTheNodeStartsAndStopsTheReporterAndClosesThePublisherLast() throws Exception {
        RecordingPlugin plugin = new RecordingPlugin(false, false);
        LifecycleComponent component = lifecycleOf(createComponents(plugin, complete().build()));
        assertThat(plugin.events, empty());
        component.start();
        assertThat(plugin.events, equalTo(List.of("reporter started")));
        component.stop();
        assertThat(plugin.events, equalTo(List.of("reporter started", "reporter closed")));
        component.close();
        assertThat(plugin.events, equalTo(List.of("reporter started", "reporter closed", "publisher closed")));
    }

    public void testCloseWithoutStartClosesTheReporterThenThePublisher() throws Exception {
        RecordingPlugin plugin = new RecordingPlugin(false, false);
        lifecycleOf(createComponents(plugin, complete().build())).close();
        assertThat(plugin.events, equalTo(List.of("reporter closed", "publisher closed")));
    }

    /** A reporter that cannot start must not stop the node: one ERROR, and the plugin is inactive again. */
    public void testFailureToStartTheReporterIsLoggedAndTheNodeKeepsRunning() throws Exception {
        try (MockLog mockLog = MockLog.capture(UsageReportingLifecycle.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "failed to start",
                    UsageReportingLifecycle.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting inactive: deployment=\"*\" reason=\"startup_failure\" detail=\"usage reporting failed to "
                        + "start and nothing is reported: *\""
                )
            );
            RecordingPlugin plugin = new RecordingPlugin(false, true);
            LifecycleComponent component = lifecycleOf(
                createComponents(plugin, complete().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build())
            );
            assertThat(plugin.reportExempt(), is(true));
            component.start();
            assertThat(plugin.reportExempt(), is(false));
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
            mockLog.assertAllExpectationsMatched();
            // Released at once, not at the shutdown of the node, and the later stop and close do not release again.
            assertThat(plugin.events, equalTo(List.of("reporter started", "reporter closed", "publisher closed")));
            component.stop();
            component.close();
            assertThat(plugin.events, equalTo(List.of("reporter started", "reporter closed", "publisher closed")));
        }
    }

    /** Every step of the release is attempted, an Error from the reporter's close included, which still propagates. */
    public void testAnErrorClosingTheReporterAfterAFailedStartDoesNotSkipTheRest() throws Exception {
        RecordingPlugin plugin = new RecordingPlugin(false, true);
        LifecycleComponent component = lifecycleOf(
            createComponents(plugin, complete().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build())
        );
        plugin.reporterCloseError = true;
        expectThrows(AssertionError.class, component::start);
        assertThat(plugin.events, equalTo(List.of("reporter started", "reporter closed", "publisher closed")));
        assertThat(plugin.reportExempt(), is(false));
        assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
    }

    /** Whatever is thrown, an Error included, nothing owns the publisher yet, so it is closed. */
    public void testAnErrorWhileBuildingTheReporterClosesThePublisher() throws Exception {
        RecordingPlugin plugin = new RecordingPlugin(false, false);
        plugin.buildError = true;
        expectThrows(AssertionError.class, () -> createComponents(plugin, complete().build()));
        assertThat(plugin.events, equalTo(List.of("publisher closed")));
    }

    /** Node#close calls stop without a guard: a failed final flush must not abort the shutdown of the node. */
    public void testAFailedFinalFlushDoesNotAbortTheStop() throws Exception {
        try (MockLog mockLog = MockLog.capture(UsageReportingLifecycle.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "flush failed",
                    UsageReportingLifecycle.class.getCanonicalName(),
                    Level.WARN,
                    "failed to flush the usage of this node while stopping: some usage may not be reported"
                )
            );
            RecordingPlugin plugin = new RecordingPlugin(false, false);
            LifecycleComponent component = lifecycleOf(createComponents(plugin, complete().build()));
            component.start();
            plugin.reporterCloseFailure = true;
            component.stop();
            mockLog.assertAllExpectationsMatched();
            component.close();
            assertThat(plugin.events, equalTo(List.of("reporter started", "reporter closed", "publisher closed")));
        }
    }

    /** Not only exceptions: the publisher must be closed even if the final flush of the reporter throws an Error. */
    public void testPublisherIsClosedEvenIfStoppingTheReporterThrowsAnError() throws Exception {
        RecordingPlugin plugin = new RecordingPlugin(false, false);
        LifecycleComponent component = lifecycleOf(createComponents(plugin, complete().build()));
        component.start();
        plugin.reporterCloseError = true;
        expectThrows(AssertionError.class, component::stop);
        component.close();
        assertThat(plugin.events, equalTo(List.of("reporter started", "reporter closed", "publisher closed")));
    }

    public void testEnabledButIncompleteLogsOneErrorAndStaysInactive() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "missing settings",
                    EsqlUsageReportingPlugin.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting inactive: deployment=\"d\" reason=\"configuration\" detail=\"usage reporting is enabled but its "
                        + "configuration is incomplete or invalid, nothing is reported: *xpack.esql.usage_reporting.url*"
                        + "xpack.esql.usage_reporting.region*\""
                )
            );
            EsqlUsageReportingPlugin plugin = new TestPlugin();
            Settings incomplete = complete().putNull(UsageReportingSettings.URL.getKey())
                .putNull(UsageReportingSettings.REGION.getKey())
                .put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true)
                .build();
            assertThat(createComponents(plugin, incomplete), empty());
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
            assertThat(plugin.reportExempt(), is(false));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** A registry that refuses an instrument must not turn off the reporting: telemetry is best effort, billing is not. */
    public void testAMeterRegistryThatRefusesInstrumentsDoesNotKeepTheUsageFromBeingReported() throws Exception {
        registryUnderTest = new RecordingMeterRegistry() {
            @Override
            public LongCounter registerLongCounter(String name, String description, String unit) {
                throw new IllegalArgumentException("refused [" + name + "]");
            }
        };
        RecordingPlugin plugin = new RecordingPlugin(false, false);
        Collection<?> components = createComponents(plugin, complete().build());
        assertThat(components, hasSize(1));
        assertThat(plugin.accumulator(), not(sameInstance(NoopUsageAccumulator.INSTANCE)));
        lifecycleOf(components).close();
    }

    /** On a stateless node the plugin builds nothing, whatever its settings say, and says so once. */
    public void testStatelessNodeBuildsNothingAndLogsOneErrorWhateverTheSettings() throws Exception {
        Settings stateless = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
        Settings[] variants = new Settings[] {
            stateless,
            Settings.builder().put(stateless).put(UsageReportingSettings.ENABLED.getKey(), false).build(),
            Settings.builder().put(stateless).put(UsageReportingSettings.ENABLED.getKey(), true).build(),
            Settings.builder().put(stateless).put(complete().build()).put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build() };
        for (Settings settings : variants) {
            try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "loaded on a stateless node",
                        EsqlUsageReportingPlugin.class.getCanonicalName(),
                        Level.ERROR,
                        "usage-reporting inactive: deployment=\"*\" reason=\"stateless\" detail=\"usage reporting is loaded on a "
                            + "stateless node, where it must never run, nothing is reported\""
                    )
                );
                // Any attempt to build a piece (accumulator, publisher of any kind, reporter, metrics) goes through activate.
                EsqlUsageReportingPlugin plugin = new TestPlugin() {
                    @Override
                    UsageReportingLifecycle activate(UsageReportingSettings settings, SinkMode mode, PluginServices services) {
                        throw new AssertionError("a stateless node must build nothing");
                    }
                };
                assertThat(createComponents(plugin, settings), empty());
                assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
                assertThat(plugin.reportExempt(), is(false));
                mockLog.assertAllExpectationsMatched();
            }
        }
        assertThat(registeredMetrics(), empty());
    }

    /** The log line of a stateless node never carries the value of a setting such as the URL, which can hold credentials. */
    public void testStatelessNodeLogsNoSettingValue() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "url",
                    EsqlUsageReportingPlugin.class.getCanonicalName(),
                    Level.ERROR,
                    "*usage.example.com*"
                )
            );
            Settings settings = Settings.builder().put(complete().build()).put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
            assertThat(createComponents(new TestPlugin(), settings), empty());
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testStatelessOffBehavesAsWithoutTheSetting() throws Exception {
        Settings notStateless = complete().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, false).build();
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no error", EsqlUsageReportingPlugin.class.getCanonicalName(), Level.ERROR, "*")
            );
            EsqlUsageReportingPlugin plugin = new TestPlugin();
            LifecycleComponent component = lifecycleOf(createComponents(plugin, notStateless));
            assertThat(plugin.accumulator(), instanceOf(AtomicUsageAccumulator.class));
            component.close();
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * A plugin with a local usage store: a real {@link LocalSinkFactory} (not a mock) whose publisher only records that it was
     * closed, because the real store publisher needs a node with the store plugin ({@code StoreSinkClusterIT} covers that).
     * It counts how often the rule asked for the store, which must be never when the Usage API is chosen, the plugin is disabled or
     * the node is stateless.
     */
    private static class StorePlugin extends TestPlugin {
        final boolean storeAvailable;
        final AtomicInteger asked = new AtomicInteger();
        final AtomicInteger created = new AtomicInteger();
        final AtomicBoolean storePublisherClosed = new AtomicBoolean();
        final AtomicReference<SourceIdentity> identity = new AtomicReference<>();
        boolean failToCreate;

        StorePlugin(boolean storeAvailable) {
            this.storeAvailable = storeAvailable;
        }

        @Override
        LocalSinkFactory localSinkFactory() {
            return new LocalSinkFactory() {
                @Override
                public boolean isAvailable(PluginServices services) {
                    asked.incrementAndGet();
                    return storeAvailable;
                }

                @Override
                public UsagePublisher create(UsageReportingSettings settings, UsageReportingMetrics metrics, PluginServices services) {
                    created.incrementAndGet();
                    if (failToCreate) {
                        throw new IllegalStateException("cannot create the store publisher");
                    }
                    return new UsagePublisher() {
                        @Override
                        public PublishResult publish(List<UsageRecord> records) {
                            return PublishResult.empty();
                        }

                        @Override
                        public void close() {
                            storePublisherClosed.set(true);
                        }
                    };
                }
            };
        }

        @Override
        UsageReporter buildReporter(
            UsageReportingSettings settings,
            UsageAccumulator accumulator,
            UsagePublisher publisher,
            SourceIdentity identity,
            PluginServices services,
            UsageReportingMetrics metrics
        ) {
            this.identity.set(identity);
            return super.buildReporter(settings, accumulator, publisher, identity, services, metrics);
        }
    }

    private static final String LOGGER = EsqlUsageReportingPlugin.class.getCanonicalName();

    private static Settings.Builder noUsageApi() {
        return Settings.builder().put(UsageReportingSettings.ENABLED.getKey(), true);
    }

    /** A complete Usage API configuration decides alone: the local store is not even looked for, however available it is. */
    public void testACompleteUsageApiConfigurationNeverAsksForTheLocalStore() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "sink",
                    LOGGER,
                    Level.INFO,
                    "usage-reporting sink-selected: deployment=\"d\" sink=\"usage_api\""
                )
            );
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no warning", LOGGER, Level.WARN, "*"));
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no error", LOGGER, Level.ERROR, "*"));
            StorePlugin plugin = new StorePlugin(true);
            LifecycleComponent component = lifecycleOf(
                createComponents(plugin, complete().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build())
            );
            assertThat(plugin.asked.get(), equalTo(0));
            assertThat(plugin.created.get(), equalTo(0));
            assertThat(plugin.identity.get(), equalTo(new SourceIdentity(plugin.identity.get().nodeId(), "d", "c", "aws", "eu-west-1")));
            assertThat(plugin.identity.get().local(), is(false));
            assertThat(plugin.reportExempt(), is(true));
            assertThat(plugin.accumulator(), instanceOf(AtomicUsageAccumulator.class));
            component.close();
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testWithoutAUsageApiConfigurationTheLocalStoreIsUsedIfThereIsOne() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "sink",
                    LOGGER,
                    Level.INFO,
                    "usage-reporting sink-selected: deployment=\"*\" sink=\"local_store\""
                )
            );
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no warning", LOGGER, Level.WARN, "*"));
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no error", LOGGER, Level.ERROR, "*"));
            StorePlugin plugin = new StorePlugin(true);
            // report_exempt is set, but the store has no exemption field: nothing exempt is accumulated
            LifecycleComponent component = lifecycleOf(
                createComponents(plugin, noUsageApi().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build())
            );
            assertThat(plugin.created.get(), equalTo(1));
            assertThat(plugin.identity.get().local(), is(true));
            assertThat(plugin.identity.get().isComplete(), is(true));
            assertThat(
                "the node id is the label of the local logs",
                plugin.identity.get().logLabel(),
                equalTo(plugin.identity.get().nodeId())
            );
            assertThat(plugin.reportExempt(), is(false));
            assertThat(plugin.accumulator(), instanceOf(AtomicUsageAccumulator.class));
            component.start();
            component.close();
            assertThat("the node closes the publisher of the store", plugin.storePublisherClosed.get(), is(true));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** The listener drops exempt outcomes of the local sink, so that they are never accumulated, whatever the setting says. */
    public void testTheListenerDoesNotAccumulateExemptUsageForTheLocalStore() throws Exception {
        StorePlugin plugin = new StorePlugin(true);
        LifecycleComponent component = lifecycleOf(
            createComponents(plugin, noUsageApi().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build())
        );
        UsageListener listener = new UsageListener(plugin);
        Map<String, Long> metrics = Map.of(QueryMetricsListener.CPU_NANOS, 5_000_000L);
        listener.onQueryCompleted(QueryMetricsListener.Outcome.FAILED, metrics);
        listener.onQueryCompleted(QueryMetricsListener.Outcome.CANCELLED, metrics);
        assertThat(plugin.accumulator().drain(Instant.now()).isEmpty(), is(true));
        listener.onQueryCompleted(QueryMetricsListener.Outcome.SUCCESS, metrics);
        assertThat(plugin.accumulator().drain(Instant.now()).isEmpty(), is(false));
        component.close();
    }

    public void testNothingConfiguredAndNoStoreWarnsOnceAndStaysInactive() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "no sink",
                    LOGGER,
                    Level.WARN,
                    "usage-reporting no-sink: deployment=\"unknown\" detail=\"usage reporting is enabled but there is neither a Usage API "
                        + "configuration nor a local usage store, nothing is reported\""
                )
            );
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no error", LOGGER, Level.ERROR, "*"));
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no info", LOGGER, Level.INFO, "*"));
            StorePlugin plugin = new StorePlugin(false);
            assertThat(createComponents(plugin, noUsageApi().put(UsageReportingSettings.REPORT_EXEMPT.getKey(), true).build()), empty());
            assertThat(plugin.asked.get(), equalTo(1));
            assertThat(plugin.created.get(), equalTo(0));
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
            assertThat(plugin.reportExempt(), is(false));
            assertThat(registeredMetrics(), empty());
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** The real factory with the flag of the store off: there is no store, so the rule logs no-sink and nothing is built. */
    public void testWithoutAStoreTheRuleLogsNoSink() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(new MockLog.SeenEventExpectation("no sink", LOGGER, Level.WARN, "usage-reporting no-sink:*"));
            EsqlUsageReportingPlugin plugin = new TestPlugin() {
                @Override
                LocalSinkFactory localSinkFactory() {
                    return new StoreLocalSinkFactory(() -> false);
                }
            };
            assertThat(createComponents(plugin, noUsageApi().build()), empty());
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** The production default is the real store factory: only the tests replace it, so that they do not depend on the build flavour. */
    public void testTheDefaultFactoryIsTheStoreFactory() {
        assertThat(new EsqlUsageReportingPlugin().localSinkFactory(), instanceOf(StoreLocalSinkFactory.class));
    }

    /**
     * Each of the six Usage API values, unset or blank, makes the configuration partial. Cloud ids always remain (the other one),
     * so the node looks hosted: one ERROR that names what is missing and never a setting value, the store is not even asked, and the
     * plugin stays inactive, whether or not a store exists.
     */
    public void testAPartialConfigurationOfAHostedNodeLogsOneErrorAndNeverAsksForTheLocalStore() throws Exception {
        String[] keys = {
            UsageReportingSettings.URL.getKey(),
            UsageReportingSettings.DEPLOYMENT_ID.getKey(),
            UsageReportingSettings.CLUSTER_ID.getKey(),
            UsageReportingSettings.PROVIDER.getKey(),
            UsageReportingSettings.REGION.getKey(),
            UsageReportingSettings.SSL_PREFIX + ".certificate" };
        for (String key : keys) {
            for (boolean blank : new boolean[] { false, true }) {
                for (boolean store : new boolean[] { true, false }) {
                    Settings.Builder builder = complete();
                    if (blank && key.endsWith(".certificate") == false) {
                        builder.put(key, "  ");
                    } else {
                        builder.putNull(key);
                    }
                    String label = key + (blank ? " blank" : " unset") + (store ? " with a store" : " without a store");
                    try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
                        mockLog.addExpectation(
                            new MockLog.SeenEventExpectation(
                                label + " error",
                                LOGGER,
                                Level.ERROR,
                                "usage-reporting inactive: deployment=\"*\" reason=\"configuration\" detail=\""
                                    + "usage reporting is enabled but its configuration is incomplete or invalid, "
                                    + "nothing is reported: [*]\""
                            )
                        );
                        mockLog.addExpectation(new MockLog.UnseenEventExpectation(label + " no info", LOGGER, Level.INFO, "*"));
                        mockLog.addExpectation(new MockLog.UnseenEventExpectation(label + " no warning", LOGGER, Level.WARN, "*"));
                        mockLog.addExpectation(
                            new MockLog.UnseenEventExpectation(label + " no value", LOGGER, Level.ERROR, "*usage.example.com*")
                        );
                        StorePlugin plugin = new StorePlugin(store);
                        assertThat(label, createComponents(plugin, builder.build()), empty());
                        assertThat(label, plugin.asked.get(), equalTo(0));
                        assertThat(label, plugin.created.get(), equalTo(0));
                        assertThat(label, plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
                        mockLog.assertAllExpectationsMatched();
                    }
                }
            }
        }
    }

    /**
     * Settings that Cloud could inject without the ids (a provider and a region, or a url and its certificate) are still a partial
     * configuration: one ERROR, the store is not asked and the plugin stays inactive, even when a store exists.
     */
    public void testAPartialConfigurationWithoutCloudIdsNeverAsksForTheLocalStore() throws Exception {
        Settings[] partials = new Settings[] {
            noUsageApi().put(UsageReportingSettings.PROVIDER.getKey(), "aws")
                .put(UsageReportingSettings.REGION.getKey(), "eu-west-1")
                .build(),
            noUsageApi().put(UsageReportingSettings.URL.getKey(), "https://usage.example.com")
                .put(UsageReportingSettings.SSL_PREFIX + ".certificate", "client.crt")
                .put(UsageReportingSettings.SSL_PREFIX + ".key", "client.key")
                .build() };
        for (Settings settings : partials) {
            try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
                mockLog.addExpectation(new MockLog.SeenEventExpectation("error", LOGGER, Level.ERROR, "usage-reporting inactive: *"));
                mockLog.addExpectation(new MockLog.UnseenEventExpectation("no info", LOGGER, Level.INFO, "*"));
                mockLog.addExpectation(new MockLog.UnseenEventExpectation("no warning", LOGGER, Level.WARN, "*"));
                mockLog.addExpectation(new MockLog.UnseenEventExpectation("no value", LOGGER, Level.ERROR, "*usage.example.com*"));
                StorePlugin plugin = new StorePlugin(true);
                assertThat(createComponents(plugin, settings), empty());
                assertThat(plugin.asked.get(), equalTo(0));
                assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
                mockLog.assertAllExpectationsMatched();
            }
        }
    }

    /** A disabled plugin never looks for a store, whatever else is set. */
    public void testADisabledPluginNeverAsksForTheLocalStore() throws Exception {
        for (Settings settings : new Settings[] {
            Settings.EMPTY,
            Settings.builder().put(UsageReportingSettings.ENABLED.getKey(), false).build(),
            Settings.builder().put(complete().build()).put(UsageReportingSettings.ENABLED.getKey(), false).build() }) {
            StorePlugin plugin = new StorePlugin(true);
            assertThat(createComponents(plugin, settings), empty());
            assertThat(plugin.asked.get(), equalTo(0));
            assertThat(plugin.created.get(), equalTo(0));
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
        }
        assertThat(registeredMetrics(), empty());
    }

    /** From the guard: a stateless node builds no sink of any kind, a local one included, and does not even look for a store. */
    public void testAStatelessNodeNeverAsksForTheLocalStore() throws Exception {
        for (Settings.Builder base : List.of(noUsageApi(), complete())) {
            StorePlugin plugin = new StorePlugin(true) {
                @Override
                UsageReportingLifecycle activate(UsageReportingSettings settings, SinkMode mode, PluginServices services) {
                    throw new AssertionError("a stateless node must build nothing");
                }
            };
            Settings stateless = base.put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
            assertThat(createComponents(plugin, stateless), empty());
            assertThat(plugin.asked.get(), equalTo(0));
            assertThat(plugin.created.get(), equalTo(0));
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
        }
    }

    /** A store that cannot be built is a failure to start like any other: one ERROR, inactive, nothing leaked. */
    public void testAFailureToCreateTheLocalPublisherLogsOneErrorAndStaysInactive() throws Exception {
        try (MockLog mockLog = MockLog.capture(EsqlUsageReportingPlugin.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "startup failure",
                    LOGGER,
                    Level.ERROR,
                    "usage-reporting inactive: deployment=\"*\" reason=\"startup_failure\" detail=\""
                        + "*cannot create the store publisher*"
                )
            );
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no sink selected", LOGGER, Level.INFO, "*"));
            // the failure line of a local store carries the node id, not an unknown deployment
            mockLog.addExpectation(new MockLog.UnseenEventExpectation("no unknown label", LOGGER, Level.ERROR, "*deployment=\"unknown\"*"));
            StorePlugin plugin = new StorePlugin(true);
            plugin.failToCreate = true;
            assertThat(createComponents(plugin, noUsageApi().build()), empty());
            assertThat(plugin.accumulator(), sameInstance(NoopUsageAccumulator.INSTANCE));
            assertThat(registeredAsyncMetrics(), empty());
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * The first protection: the descriptor that the build generates for this plugin declares {@code STATEFUL_ONLY}, and the loader
     * of the node leaves a bundle with it out when stateless mode is on and keeps it when it is off.
     */
    public void testTheLoaderExcludesThePluginOnAStatelessNode() throws Exception {
        Path pluginsDir = createTempDir();
        Path pluginDir = pluginsDir.resolve("esql-usage-reporting");
        Files.createDirectories(pluginDir);
        try (
            InputStream descriptor = EsqlUsageReportingPlugin.class.getResourceAsStream(
                "/META-INF/es-plugins/esql-usage-reporting/" + PluginDescriptor.INTERNAL_DESCRIPTOR_FILENAME
            )
        ) {
            assertThat("the generated descriptor of the plugin is on the classpath", descriptor, notNullValue());
            Files.copy(descriptor, pluginDir.resolve(PluginDescriptor.INTERNAL_DESCRIPTOR_FILENAME));
        }
        assertThat(
            PluginDescriptor.readFromProperties(pluginDir).getDeploymentTarget(),
            is(PluginDescriptor.DeploymentTarget.STATEFUL_ONLY)
        );
        assertThat(PluginsLoader.loadPluginsBundles(pluginsDir, true), empty());
        // The artifact ships as a module of the default distribution: same predicate, other entry point.
        assertThat(PluginsLoader.loadModulesBundles(pluginsDir, true), empty());
        assertThat(
            PluginsLoader.loadPluginsBundles(pluginsDir, false)
                .stream()
                .map(PluginBundle::pluginDescriptor)
                .map(PluginDescriptor::getName)
                .toList(),
            equalTo(List.of("esql-usage-reporting"))
        );
    }
}
