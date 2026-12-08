/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.MockAppender;
import org.elasticsearch.common.logging.activity.ActivityLogWriter;
import org.elasticsearch.common.logging.activity.QueryLogMessage;
import org.elasticsearch.common.logging.activity.QueryLogger;
import org.elasticsearch.common.logging.activity.QueryLogging.QueryLanguage;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.index.ActionLoggingFieldsContext;
import org.elasticsearch.index.ActionLoggingFieldsProvider;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.TimeSpan;
import org.elasticsearch.xpack.esql.action.TimeSpanMarker;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Result;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_PREFIX;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_QUERY;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_TOOK;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_TOOK_MILLIS;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_TOOK_MILLIS_SUFFIX;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_TOOK_SUFFIX;
import static org.elasticsearch.xpack.esql.querylog.EsqlQueryLog.ELASTICSEARCH_QUERYLOG_VIEW_SETTINGS;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class EsqlQueryLogTests extends ESTestCase {
    private static final ResolvedSettings RESOLVED_SETTINGS = ResolvedSettings.EMPTY.withOverride(
        QuerySettings.APPROXIMATION,
        new ApproximationSettings(123456, 0.789)
    )
        .withOverride(QuerySettings.PROJECT_ROUTING, "_alias:_origin")
        .withOverride(QuerySettings.UNMAPPED_FIELDS, UnmappedResolution.NULLIFY)
        .withOverride(QuerySettings.TIME_ZONE, ZoneId.of("Europe/Paris"));
    /** One view with a SET and one without, both logged apart from the caller's settings. */
    private static final Map<String, ViewQuerySettings> VIEW_SETTINGS = Map.of(
        "nullifying_view",
        new ViewQuerySettings(UnmappedResolution.NULLIFY, true, false, Set.of("unmapped_fields", "wildcards_match_views")),
        "plain_view",
        ViewQuerySettings.DEFAULTS
    );

    private static ClusterSettings settings = new ClusterSettings(
        Settings.builder()
            .put(EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_WARN_SETTING.getKey(), "40ms")
            .put(EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_INFO_SETTING.getKey(), "30ms")
            .put(EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_DEBUG_SETTING.getKey(), "20ms")
            .put(EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_TRACE_SETTING.getKey(), "10ms")
            .put(EsqlPlugin.ESQL_QUERYLOG_INCLUDE_USER_SETTING.getKey(), true)

            .build(),
        new HashSet<>(
            Arrays.asList(
                EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_WARN_SETTING,
                EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_INFO_SETTING,
                EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_DEBUG_SETTING,
                EsqlPlugin.ESQL_QUERYLOG_THRESHOLD_TRACE_SETTING,
                EsqlPlugin.ESQL_QUERYLOG_INCLUDE_USER_SETTING
            )
        )
    );

    static MockAppender appender;
    static Logger queryLog = LogManager.getLogger(EsqlQueryLog.LOGGER_NAME);
    static Level origQueryLogLevel = queryLog.getLevel();

    @BeforeClass
    public static void init() throws IllegalAccessException {
        appender = new MockAppender("test_appender");
        appender.start();
        Loggers.addAppender(queryLog, appender);

        Loggers.setLevel(queryLog, Level.TRACE);
    }

    @AfterClass
    public static void cleanup() {
        Loggers.removeAppender(queryLog, appender);
        appender.stop();
        Loggers.setLevel(queryLog, origQueryLogLevel);
    }

    public static ActionLoggingFieldsProvider mockLogFieldProvider() {
        return context -> new ActionLoggingFields(context) {};
    }

    private static Configuration configurationWith(ResolvedSettings settings) {
        Configuration configuration = EsqlTestUtils.TEST_CFG;
        for (QuerySettingDef<?> def : QuerySettings.all()) {
            configuration = withSetting(configuration, def, settings);
        }
        return configuration;
    }

    private static <T> Configuration withSetting(Configuration configuration, QuerySettingDef<T> def, ResolvedSettings settings) {
        return configuration.withSetting(def, def.get(settings));
    }

    private static void assertResolvedSettingsLogged(ESLogMessage msg) {
        assertThat(
            msg.get(ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX + ".approximation"),
            is("ApproximationSettings[rows=123456, confidenceLevel=0.789]")
        );
        assertThat(msg.get(ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX + ".time_zone"), is("Europe/Paris"));
        assertThat(msg.get(ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX + ".project_routing"), is("_alias:_origin"));
        assertThat(msg.get(ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX + ".unmapped_fields"), is("NULLIFY"));
    }

    private static Map<String, ViewQuerySettings> randomViewSettings() {
        return randomFrom(VIEW_SETTINGS, Map.of(), Map.of("plain_view", ViewQuerySettings.DEFAULTS));
    }

    private static void assertViewSettingsLogged(ESLogMessage msg, Map<String, ViewQuerySettings> viewSettings) {
        if (viewSettings.isEmpty()) {
            assertThat(msg.getData(), not(hasKey(ELASTICSEARCH_QUERYLOG_VIEW_SETTINGS)));
            return;
        }
        // every resolved view, with what its definition SETs and the default for the rest
        Map<String, Map<String, String>> expected = new HashMap<>();
        expected.put(
            "plain_view",
            Map.of("unmapped_fields", "DEFAULT", "wildcards_match_views", "false", "wildcards_match_datasets", "false")
        );
        if (viewSettings.containsKey("nullifying_view")) {
            expected.put(
                "nullifying_view",
                Map.of("unmapped_fields", "NULLIFY", "wildcards_match_views", "true", "wildcards_match_datasets", "false")
            );
        }
        assertThat(msg.getData().get(ELASTICSEARCH_QUERYLOG_VIEW_SETTINGS), equalTo(expected));
        // the caller's settings fields are untouched by the views' own
        assertThat(msg.get(ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX + ".unmapped_fields"), is("NULLIFY"));
    }

    /** A snapshot-only setting doesn't exist on a release build, so even its default is not logged there. */
    public void testSnapshotOnlySettingsAreOnlyLoggedOnSnapshotBuilds() {
        String field = ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX + "." + QuerySettings.PARAM_ANY_VALUE.name();

        Map<String, Object> onSnapshot = new HashMap<>();
        EsqlQueryLog.Message.addSettingsFields(onSnapshot, RESOLVED_SETTINGS, Map.of(), true);
        assertThat(onSnapshot.get(field), is(QuerySettings.PARAM_ANY_VALUE_DEFAULT));

        Map<String, Object> onRelease = new HashMap<>();
        EsqlQueryLog.Message.addSettingsFields(onRelease, RESOLVED_SETTINGS, Map.of(), false);
        assertThat(onRelease, not(hasKey(field)));
        // the settings that exist on every build are still logged
        assertThat(onRelease.get(ELASTICSEARCH_QUERYLOG_SETTINGS_PREFIX + ".time_zone"), is("Europe/Paris"));
    }

    /** The activity log follows the same rule as the legacy one: no snapshot-only setting, not even its default, on a release build. */
    public void testActivityLogSnapshotOnlySettingsAreOnlyLoggedOnSnapshotBuilds() {
        String field = EsqlLogProducer.SETTINGS_PREFIX + QuerySettings.PARAM_ANY_VALUE.name();

        ESLogMessage onSnapshot = new ESLogMessage();
        EsqlLogProducer.addSettingsFields(new QueryLogMessage(onSnapshot, QueryLanguage.ESQL), RESOLVED_SETTINGS, true);
        assertThat(onSnapshot.get(field), is(QuerySettings.PARAM_ANY_VALUE_DEFAULT));

        ESLogMessage onRelease = new ESLogMessage();
        EsqlLogProducer.addSettingsFields(new QueryLogMessage(onRelease, QueryLanguage.ESQL), RESOLVED_SETTINGS, false);
        assertThat(onRelease.getData(), not(hasKey(field)));
        // the settings that exist on every build are still logged
        assertThat(onRelease.get(EsqlLogProducer.SETTINGS_PREFIX + "time_zone"), is("Europe/Paris"));
    }

    public void testPrioritiesOnSuccess() {
        EsqlQueryLog queryLog = new EsqlQueryLog(settings, mockLogFieldProvider());
        assertWarnings(EsqlQueryLog.DEPRECATION_MESSAGE);
        String query = "from " + randomAlphaOfLength(10);
        Configuration configuration = configurationWith(RESOLVED_SETTINGS);
        Map<String, ViewQuerySettings> viewSettings = randomViewSettings();

        long[] actualTook = {
            randomLongBetween(10_000_000, 20_000_000),
            randomLongBetween(20_000_000, 30_000_000),
            randomLongBetween(30_000_000, 40_000_000),
            randomLongBetween(40_000_000, 50_000_000),
            randomLongBetween(0, 9_999_999) };
        Level[] expectedLevel = { Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN, null };
        for (int i = 0; i < actualTook.length; i++) {
            EsqlExecutionInfo warnQuery = getEsqlExecutionInfo(actualTook[i]);
            queryLog.onQueryPhase(
                new Versioned<>(
                    new Result(List.of(), List.of(), null, configuration, DriverCompletionInfo.EMPTY, warnQuery, null),
                    TransportVersion.current()
                ),
                query,
                viewSettings
            );
            if (expectedLevel[i] != null) {
                assertThat(appender.lastEvent(), is(not(nullValue())));
                var msg = (ESLogMessage) appender.lastMessage();
                long took = Long.valueOf(msg.get(ELASTICSEARCH_QUERYLOG_TOOK));
                long tookMillisExpected = took / 1_000_000L;
                long tookMillis = Long.valueOf(msg.get(ELASTICSEARCH_QUERYLOG_TOOK_MILLIS));
                assertThat(took, is(actualTook[i]));
                assertThat(tookMillis, is(tookMillisExpected));

                // Checks values for all planning timespans
                for (TimeSpanMarker timeSpan : warnQuery.queryProfile().timeSpanMarkers()) {
                    String tookValue = msg.get(ELASTICSEARCH_QUERYLOG_PREFIX + timeSpan.name() + ELASTICSEARCH_QUERYLOG_TOOK_SUFFIX);
                    assertNotNull(tookValue);
                    Long timeSpanTook = Long.valueOf(tookValue);
                    long timeSpanTookMillisExpected = timeSpanTook / 1_000_000;
                    String tookValueMillis = msg.get(
                        ELASTICSEARCH_QUERYLOG_PREFIX + timeSpan.name() + ELASTICSEARCH_QUERYLOG_TOOK_MILLIS_SUFFIX
                    );
                    assertNotNull(tookValueMillis);
                    long timeSpanTookMillis = Long.valueOf(tookValueMillis);
                    assertThat(timeSpanTookMillis, is(timeSpanTookMillisExpected));
                }
                assertThat(msg.get(ELASTICSEARCH_QUERYLOG_QUERY), is(query));
                assertResolvedSettingsLogged(msg);
                assertViewSettingsLogged(msg, viewSettings);
                assertThat(appender.getLastEventAndReset().getLevel(), equalTo(expectedLevel[i]));
            } else {
                assertThat(appender.lastEvent(), is(nullValue()));
            }
        }

    }

    public void testPrioritiesOnFailure() {
        EsqlQueryLog queryLog = new EsqlQueryLog(settings, mockLogFieldProvider());
        assertWarnings(EsqlQueryLog.DEPRECATION_MESSAGE);
        String query = "from " + randomAlphaOfLength(10);

        long[] actualTook = {
            randomLongBetween(10_000_000, 20_000_000),
            randomLongBetween(20_000_000, 30_000_000),
            randomLongBetween(30_000_000, 40_000_000),
            randomLongBetween(40_000_000, 50_000_000),
            randomLongBetween(0, 9_999_999) };

        Level[] expectedLevel = { Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN, null };

        String validationError = randomAlphaOfLength(10);
        ValidationException ex = new ValidationException().addValidationError(validationError);
        Map<String, ViewQuerySettings> viewSettings = randomViewSettings();
        for (int i = 0; i < actualTook.length; i++) {
            queryLog.onQueryFailure(query, RESOLVED_SETTINGS, viewSettings, ex, actualTook[i]);
            if (expectedLevel[i] != null) {
                assertThat(appender.lastEvent(), is(not(nullValue())));
                var msg = (ESLogMessage) appender.lastMessage();
                long took = Long.valueOf(msg.get(ELASTICSEARCH_QUERYLOG_TOOK));
                long tookMillisExpected = took / 1_000_000L;
                long tookMillis = Long.valueOf(msg.get(ELASTICSEARCH_QUERYLOG_TOOK_MILLIS));
                assertThat(took, is(actualTook[i]));
                assertThat(tookMillis, is(tookMillisExpected));
                assertThat(msg.get(ELASTICSEARCH_QUERYLOG_QUERY), is(query));
                assertResolvedSettingsLogged(msg);
                assertViewSettingsLogged(msg, viewSettings);
                assertThat(appender.getLastEventAndReset().getLevel(), equalTo(expectedLevel[i]));
            } else {
                assertThat(appender.lastEvent(), is(nullValue()));
            }
        }
    }

    private static EsqlExecutionInfo getEsqlExecutionInfo(long tookNanos) {
        EsqlExecutionInfo esqlExecutionInfo = new EsqlExecutionInfo(
            Predicates.always(),
            EsqlExecutionInfo.IncludeExecutionMetadata.CCS_ONLY
        ) {
            @Override
            public TimeValue overallTook() {
                return new TimeValue(tookNanos, TimeUnit.NANOSECONDS);
            }

            @Override
            public EsqlQueryProfile queryProfile() {
                return new EsqlQueryProfile(
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomTimeSpan(),
                    randomIntBetween(0, 100),
                    randomIntBetween(0, 100),
                    randomIntBetween(0, 1000),
                    randomNonNegativeLong(),
                    randomFrom(UnmappedResolution.values()),
                    randomIntBetween(0, 100),
                    randomNonNegativeLong(),
                    randomNonNegativeLong()
                );
            }
        };

        return esqlExecutionInfo;
    }

    private static TimeSpan randomTimeSpan() {
        long startNanos = randomNonNegativeLong();
        long stopNanos = startNanos + randomLongBetween(1, 100_000);
        return new TimeSpan(startNanos / 1_000_000, startNanos, stopNanos / 1_000_000, stopNanos);
    }

    /** Planning CPU is always logged, and each split discovery field only when it is not zero, as the profile writes them. */
    public void testProducerLogsPlanningAndSplitDiscovery() {
        long planningCpu = randomLongBetween(1, 1_000_000);
        long splitDiscovery = randomLongBetween(1, 1_000_000);
        long splitDiscoveryCpu = randomLongBetween(1, 1_000_000);

        ESLogMessage msg = logPlanningAndSplitDiscovery(planningCpu, splitDiscovery, splitDiscoveryCpu);

        assertThat(msg.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.PLANNING_CPU), equalTo(Long.toString(planningCpu)));
        assertThat(msg.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY), equalTo(Long.toString(splitDiscovery)));
        assertThat(
            msg.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY_CPU),
            equalTo(Long.toString(splitDiscoveryCpu))
        );
    }

    /** Planning CPU is logged even when it is zero, as where thread CPU time is unsupported; split discovery is absent when zero. */
    public void testProducerLogsZeroPlanningCpuAndNoSplitDiscovery() {
        ESLogMessage msg = logPlanningAndSplitDiscovery(0, 0, 0);

        assertThat(msg.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.PLANNING_CPU), equalTo("0"));
        assertThat(msg.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY), nullValue());
        assertThat(msg.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY_CPU), nullValue());
    }

    /** A failure leaves the phase it failed in running: the log has it with the time it ran, and leaves it running. */
    public void testProducerLogsThePhaseAFailureLeftRunning() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        EsqlQueryProfile profile = executionInfo.queryProfile();
        profile.parsing().start();
        profile.parsing().stop();
        profile.datasetResolution().start();
        EsqlCaptureContext context = new EsqlCaptureContextBuilder(
            new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of()),
            syncEsqlQueryRequest("FROM test"),
            executionInfo
        ).build(new RuntimeException("dataset closed"));

        ESLogMessage msg = new EsqlLogProducer().produce(
            context,
            new ActionLoggingFields(new ActionLoggingFieldsContext()) {},
            ToXContent.EMPTY_PARAMS
        ).orElseThrow().message();

        String prefix = EsqlLogProducer.PROFILE_PREFIX;
        assertThat(msg.get(prefix + EsqlQueryProfile.PARSING + ".took"), equalTo(Long.toString(profile.parsing().timeTook().nanos())));
        assertThat(msg.get(prefix + EsqlQueryProfile.DATASET_RESOLUTION + ".took"), notNullValue());
        assertThat(msg.get(prefix + EsqlQueryProfile.ANALYSIS + ".took"), nullValue());
        assertNull("logging must not stop the marker", profile.datasetResolution().timeTook());
    }

    /** Each split discovery field is omitted by its own zero, not by the other's. */
    public void testProducerOmitsEachZeroSplitDiscoveryFieldIndependently() {
        long value = randomLongBetween(1, 1_000_000);

        ESLogMessage onlyTime = logPlanningAndSplitDiscovery(1, value, 0);
        assertThat(onlyTime.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY), equalTo(Long.toString(value)));
        assertThat(onlyTime.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY_CPU), nullValue());

        ESLogMessage onlyCpu = logPlanningAndSplitDiscovery(1, 0, value);
        assertThat(onlyCpu.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY), nullValue());
        assertThat(onlyCpu.get(EsqlLogProducer.PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY_CPU), equalTo(Long.toString(value)));
    }

    private static ESLogMessage logPlanningAndSplitDiscovery(long planningCpu, long splitDiscovery, long splitDiscoveryCpu) {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        executionInfo.queryProfile().planningCpuNanos(planningCpu);
        executionInfo.queryProfile().addSplitDiscoveryNanos(splitDiscovery);
        executionInfo.queryProfile().addSplitDiscoveryCpuNanos(splitDiscoveryCpu);
        return produce(executionInfo, syncEsqlQueryRequest("FROM test"));
    }

    private static ESLogMessage produce(EsqlExecutionInfo executionInfo, EsqlQueryRequest request) {
        executionInfo.markEndQuery();
        Result result = new Result(List.of(), List.of(), Map.of(), EsqlTestUtils.TEST_CFG, DriverCompletionInfo.EMPTY, executionInfo, null);
        EsqlCaptureContext context = new EsqlStreamCaptureContextBuilder(
            new Task(1, "transport", EsqlQueryAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of()),
            request,
            executionInfo,
            new PageStreamPublisher(),
            () -> result
        ).build(ActionResponse.Empty.INSTANCE);
        return new EsqlLogProducer().produce(context, new ActionLoggingFields(new ActionLoggingFieldsContext()) {}, ToXContent.EMPTY_PARAMS)
            .orElseThrow()
            .message();
    }

    /** The datasets, data sources and views a query resolved are logged sorted, each once. */
    public void testProducerLogsDatasetsDataSourcesAndViews() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        executionInfo.addDataset("sales", "s3_main");
        executionInfo.addDataset("clicks", "gcs_web");
        executionInfo.addDataset("returns", "s3_main");
        EsqlQueryRequest request = syncEsqlQueryRequest("FROM sales_view, clicks, returns");
        request.setViewSettings(Map.of("sales_view", ViewQuerySettings.DEFAULTS, "inner_view", ViewQuerySettings.DEFAULTS));

        ESLogMessage msg = produce(executionInfo, request);

        assertThat((String[]) msg.getData().get(EsqlLogProducer.DATASETS_FIELD), arrayContaining("clicks", "returns", "sales"));
        assertThat((String[]) msg.getData().get(EsqlLogProducer.DATA_SOURCES_FIELD), arrayContaining("gcs_web", "s3_main"));
        assertThat((String[]) msg.getData().get(EsqlLogProducer.VIEWS_FIELD), arrayContaining("inner_view", "sales_view"));
    }

    public void testSinkDescriptionNamesTheProducer() {
        var clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        var queryLogger = new QueryLogger<>(
            clusterSettings,
            new EsqlLogProducer(),
            name -> ActivityLogWriter.NOOP,
            context -> new ActionLoggingFields(context) {}
        );

        assertThat(queryLogger.toString(), equalTo("query_log/EsqlLogProducer"));
    }
}
