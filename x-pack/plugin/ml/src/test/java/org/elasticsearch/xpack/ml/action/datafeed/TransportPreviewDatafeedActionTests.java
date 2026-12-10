/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.action.datafeed;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesBuilder;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.crossproject.NoMatchingProjectException;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.ml.action.PreviewDatafeedAction;
import org.elasticsearch.xpack.core.ml.datafeed.ChunkingConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.SearchIntervalTests;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.security.cloud.CloudCredentialsExtension;
import org.elasticsearch.xpack.core.security.cloud.PersistedCloudCredential;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.MachineLearningExtensionHolder;
import org.elasticsearch.xpack.ml.datafeed.DatafeedRunnerTests;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.persistence.DatafeedConfigProvider;
import org.elasticsearch.xpack.ml.job.persistence.JobConfigProvider;
import org.junit.After;
import org.junit.Before;
import org.mockito.stubbing.Answer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.core.security.cloud.CloudCredentialTestUtils.randomCloudCredentialEncryptedData;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TransportPreviewDatafeedActionTests extends ESTestCase {

    /** The interval DESCRIBE reports for the BUCKET(@timestamp, 1 hour) time column of {@link #esqlDatafeedBuilder}. */
    private static final long ONE_HOUR_BUCKET_MS = Duration.ofHours(1).toMillis();

    public void testEsqlDatafeedWhenFlagOnShouldAllowPreview() {
        assumeTrue("Only relevant when the ES|QL datafeeds feature flag is on", MachineLearning.ESQL_DATAFEEDS_FEATURE_FLAG.isEnabled());
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        TransportPreviewDatafeedAction.validateEsqlDatafeedEnabled(datafeed, currentCompatibleClusterState());
    }

    public void testStoredEsqlDatafeedOnMixedVersionClusterShouldRejectPreview() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").setChunkingConfig(
            ChunkingConfig.newManual(TimeValue.timeValueMinutes(10))
        ).build();
        TransportVersion mixedVersion = TransportVersionUtils.getPreviousVersion(DatafeedConfig.ML_DATAFEED_ESQL_QUERY);
        ClusterState state = ClusterState.builder(new ClusterName("test"))
            .putCompatibilityVersions("older-node", mixedVersion, SystemIndices.SERVER_SYSTEM_MAPPINGS_VERSIONS)
            .build();

        ElasticsearchStatusException exception = expectThrows(
            ElasticsearchStatusException.class,
            () -> TransportPreviewDatafeedAction.validateEsqlDatafeedEnabled(datafeed, state)
        );
        assertThat(exception.getMessage(), containsString("cluster upgrade is in progress"));
        assertThat(exception.getMessage(), containsString("before previewing it"));
        assertThat(exception.getMessage(), containsString("esql-datafeed"));
    }

    /** Runs the real action, so it fails if the preview callback chain stops wording a missing-project failure. */
    public void testPreviewWhenSourceProjectIsMissingShouldFailWithThePreviewAction() {
        Client client = mock(Client.class);
        when(client.threadPool()).thenReturn(threadPool);
        doAnswer(invocation -> {
            invocation.<ActionListener<FieldCapabilitiesResponse>>getArgument(2).onFailure(new NoMatchingProjectException("remote1", null));
            return null;
        }).when(client).execute(same(TransportFieldCapabilitiesAction.TYPE), any(FieldCapabilitiesRequest.class), any());
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.localNode()).thenReturn(DiscoveryNodeUtils.create("node"));
        when(clusterService.state()).thenReturn(ClusterState.EMPTY_STATE);
        TransportPreviewDatafeedAction action = new TransportPreviewDatafeedAction(
            Settings.builder().put(XPackSettings.SECURITY_ENABLED.getKey(), false).build(),
            threadPool,
            mock(TransportService.class),
            ActionFilters.EMPTY,
            client,
            clusterService,
            mock(JobConfigProvider.class),
            mock(DatafeedConfigProvider.class),
            new NamedXContentRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedXContents()),
            new MachineLearningExtensionHolder()
        );
        Job.Builder job = DatafeedRunnerTests.createDatafeedJob();
        DatafeedConfig datafeed = new DatafeedConfig.Builder("df", job.getId()).setIndices(List.of("remote1:logs")).build();
        AtomicReference<Exception> failure = new AtomicReference<>();

        action.execute(
            new Task(1, "transport", PreviewDatafeedAction.NAME, "", TaskId.EMPTY_TASK_ID, Map.of()),
            new PreviewDatafeedAction.Request(datafeed, job, 0L, 1000L),
            ActionListener.wrap(r -> fail("expected failure"), failure::set)
        );

        assertThat(failure.get(), instanceOf(NoMatchingProjectException.class));
        assertThat(((NoMatchingProjectException) failure.get()).status(), equalTo(RestStatus.NOT_FOUND));
        assertThat(failure.get().getMessage(), containsString("Cannot preview datafeed [df]."));
        assertThat(failure.get().getCause(), instanceOf(NoMatchingProjectException.class));
        assertThat(failure.get().getCause().getMessage(), equalTo("No such project: [remote1]"));
        assertThat(failure.get().getMessage(), containsString("(No such project: [remote1])"));
    }

    public void testPreviewWhenOtherFailureShouldPassItThroughUnchanged() {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("df", "job");
        builder.setEsqlQuery("FROM logs | KEEP @timestamp");
        AtomicReference<Exception> failure = new AtomicReference<>();
        ActionListener<PreviewDatafeedAction.Response> listener = ActionListener.wrap(r -> fail("expected failure"), failure::set);
        IllegalStateException other = new IllegalStateException("boom");

        TransportPreviewDatafeedAction.enrichProjectRoutingFailure(listener, builder.build()).onFailure(other);

        assertThat(failure.get(), org.hamcrest.Matchers.sameInstance(other));
    }

    public void testClassicDatafeedAlwaysAllowedToPreview() {
        DatafeedConfig datafeed = new DatafeedConfig.Builder("classic-datafeed", "job").setIndices(List.of("logs")).build();
        TransportPreviewDatafeedAction.validateEsqlDatafeedEnabled(datafeed, ClusterState.builder(new ClusterName("test")).build());
    }

    public void testPreviewShouldUseRequestWindowNotPersistedCheckpoint() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, 1_000L, 7_200_000L);
        assertThat(request.getStartTime(), equalTo(OptionalLong.of(1_000L)));
        assertThat(TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, ONE_HOUR_BUCKET_MS), equalTo(7_200_000L));
    }

    public void testResolvePreviewEndTimeEsqlDatafeedWithUnalignedEndShouldCoverBucketContainingEnd() {
        long nineHours = Duration.ofHours(9).toMillis();
        long tenHours = Duration.ofHours(10).toMillis();
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        // 09:29:53: the bucket [09:00, 10:00) overlaps the requested range and must be part of the preview
        long unalignedEnd = Duration.ofHours(9).plusMinutes(29).plusSeconds(53).toMillis();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, nineHours, unalignedEnd);

        assertThat(TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, ONE_HOUR_BUCKET_MS), equalTo(tenHours));
    }

    public void testResolvePreviewEndTimeEsqlDatafeedWithAlignedEndShouldKeepEnd() {
        long nineHours = Duration.ofHours(9).toMillis();
        long tenHours = Duration.ofHours(10).toMillis();
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, nineHours, tenHours);

        assertThat(TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, ONE_HOUR_BUCKET_MS), equalTo(tenHours));
    }

    public void testResolvePreviewEndTimeEsqlDatafeedWithNoEndShouldStayUnbounded() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, null, null);

        assertThat(
            TransportPreviewDatafeedAction.resolvePreviewEndTime(request, false, datafeed, ONE_HOUR_BUCKET_MS),
            equalTo(Long.MAX_VALUE)
        );
    }

    public void testResolvePreviewEndTimeRawEsqlDatafeedShouldNotAlignEnd() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").setEsqlQuery("FROM logs").build();
        long unalignedEnd = Duration.ofHours(9).plusMinutes(29).plusSeconds(53).toMillis();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, 1_000L, unalignedEnd);

        assertThat(TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, 0L), equalTo(unalignedEnd));
    }

    public void testResolvePreviewEndTimeRawEsqlDatafeedBeyondDateNanosMaxShouldCapAtNanosMax() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").setEsqlQuery("FROM logs").build();
        long nanosMax = DateUtils.MAX_NANOSECOND_INSTANT.toEpochMilli();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, 0L, nanosMax + 1_000L);

        assertThat(TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, 0L), equalTo(nanosMax));
    }

    public void testRawEsqlPreviewWithBothBoundsAboveDateNanosMaxShouldBeEmptyWindow() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").setEsqlQuery("FROM logs").build();
        long nanosMax = DateUtils.MAX_NANOSECOND_INSTANT.toEpochMilli();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, nanosMax + 2_000L, nanosMax + 5_000L);

        long end = TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, 0L);

        assertThat(end, equalTo(nanosMax));
        assertTrue(TransportPreviewDatafeedAction.isEmptyEsqlPreviewWindow(datafeed, nanosMax + 2_000L, end));
    }

    public void testAggregatingEsqlPreviewWithBothBoundsAboveDateNanosMaxShouldBeEmptyWindow() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        long nanosMax = DateUtils.MAX_NANOSECOND_INSTANT.toEpochMilli();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, nanosMax + 2_000L, nanosMax + 5_000L);

        long end = TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, ONE_HOUR_BUCKET_MS);

        assertTrue(TransportPreviewDatafeedAction.isEmptyEsqlPreviewWindow(datafeed, nanosMax + 2_000L, end));
    }

    public void testEsqlPreviewWithStartBelowEndShouldNotBeEmptyWindow() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").setEsqlQuery("FROM logs").build();

        assertFalse(TransportPreviewDatafeedAction.isEmptyEsqlPreviewWindow(datafeed, 1_000L, 1_000L));
        assertFalse(TransportPreviewDatafeedAction.isEmptyEsqlPreviewWindow(datafeed, 0L, 5_000L));
    }

    public void testClassicPreviewWithStartAboveEndShouldNotBeEmptyWindow() {
        DatafeedConfig datafeed = new DatafeedConfig.Builder("classic", "job").setIndices(List.of("logs-*")).build();

        assertFalse(TransportPreviewDatafeedAction.isEmptyEsqlPreviewWindow(datafeed, 9_000L, 5_000L));
    }

    public void testResolvePreviewEndTimeClassicDatafeedShouldNotAlignEnd() {
        DatafeedConfig datafeed = new DatafeedConfig.Builder("classic", "job").setIndices(List.of("logs-*")).build();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, 1_000L, 5_123L);

        assertThat(TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, 0L), equalTo(5_123L));
    }

    public void testResolvePreviewEndTimeEsqlDatafeedNearLongMaxShouldCapAtLongMaxValue() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        long endNearMax = Long.MAX_VALUE - 1_000L;
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, 0L, endNearMax);

        assertThat(
            TransportPreviewDatafeedAction.resolvePreviewEndTime(request, false, datafeed, ONE_HOUR_BUCKET_MS),
            equalTo(Long.MAX_VALUE)
        );
    }

    public void testResolvePreviewEndTimeEsqlDatafeedNearDateNanosMaxShouldCapAtNanosMax() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql-datafeed", "job").build();
        long nanosMax = DateUtils.MAX_NANOSECOND_INSTANT.toEpochMilli();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(datafeed, null, 0L, nanosMax - 1L);

        assertThat(TransportPreviewDatafeedAction.resolvePreviewEndTime(request, true, datafeed, ONE_HOUR_BUCKET_MS), equalTo(nanosMax));
    }

    private static DatafeedConfig.Builder esqlDatafeedBuilder(String datafeedId, String jobId) {
        return new DatafeedConfig.Builder(datafeedId, jobId).setEsqlQuery(
            "FROM logs | STATS c = COUNT(*) BY bucket = BUCKET(@timestamp, 1 hour)"
        );
    }

    private static ClusterState currentCompatibleClusterState() {
        return ClusterState.builder(new ClusterName("test"))
            .putCompatibilityVersions("current-node", TransportVersion.current(), SystemIndices.SERVER_SYSTEM_MAPPINGS_VERSIONS)
            .build();
    }

    private DataExtractor dataExtractor;
    private ActionListener<PreviewDatafeedAction.Response> actionListener;
    private String capturedResponse;
    private Exception capturedFailure;
    private TestThreadPool threadPool;

    @Before
    @SuppressWarnings("unchecked")
    public void setUpTests() {
        threadPool = new TestThreadPool(getTestName());
        dataExtractor = mock(DataExtractor.class);
        actionListener = mock(ActionListener.class);

        doAnswer((Answer<Void>) invocationOnMock -> {
            PreviewDatafeedAction.Response response = (PreviewDatafeedAction.Response) invocationOnMock.getArguments()[0];
            capturedResponse = response.toString();
            return null;
        }).when(actionListener).onResponse(any());

        doAnswer((Answer<Void>) invocationOnMock -> {
            capturedFailure = (Exception) invocationOnMock.getArguments()[0];
            return null;
        }).when(actionListener).onFailure(any());
    }

    @After
    public void tearDownTests() {
        ThreadPool.terminate(threadPool, 30, TimeUnit.SECONDS);
    }

    public void testBuildPreviewDatafeed_GivenPersistedCredential_ShouldClearForPreview() {
        DatafeedConfig.Builder datafeed = new DatafeedConfig.Builder("cred_feed", "job_foo");
        datafeed.setIndices(Collections.singletonList("my_index"));
        datafeed.setCloudInternalCredential(new PersistedCloudCredential("id", randomCloudCredentialEncryptedData()));

        DatafeedConfig previewDatafeed = TransportPreviewDatafeedAction.buildPreviewDatafeed(datafeed.build())
            .setCloudInternalCredential(null)
            .build();

        assertThat(previewDatafeed.getCloudInternalCredential(), nullValue());
    }

    public void testIsCrossProjectPreviewAllowed_GivenPersistedLegacyWithoutEnvelope_ShouldReturnFalse() {
        DatafeedConfig persisted = new DatafeedConfig.Builder("legacy_feed", "job_foo").setIndices(List.of("logs-*")).build();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request("legacy_feed", (String) null, (String) null);

        assertThat(TransportPreviewDatafeedAction.isCrossProjectPreviewAllowed(request, persisted, true), is(false));
    }

    public void testIsCrossProjectPreviewAllowed_GivenPersistedWithEnvelopeAndCaller_ShouldReturnTrue() {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("uiam_feed", "job_foo");
        builder.setIndices(List.of("logs-*"));
        builder.setCloudInternalCredential(new PersistedCloudCredential("id", randomCloudCredentialEncryptedData()));
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request("uiam_feed", (String) null, (String) null);

        assertThat(TransportPreviewDatafeedAction.isCrossProjectPreviewAllowed(request, builder.build(), true), is(true));
    }

    public void testIsCrossProjectPreviewAllowed_GivenInlinePreviewAndCaller_ShouldReturnTrue() {
        DatafeedConfig inline = new DatafeedConfig.Builder("inline_feed", "job_foo").setIndices(List.of("logs-*")).build();
        PreviewDatafeedAction.Request request = new PreviewDatafeedAction.Request(inline, null, null, null);

        assertThat(TransportPreviewDatafeedAction.isCrossProjectPreviewAllowed(request, inline, true), is(true));
    }

    public void testIsCrossProjectPreviewAllowed_GivenNoCallerCredential_ShouldReturnFalse() {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("uiam_feed", "job_foo");
        builder.setIndices(List.of("logs-*"));
        builder.setCloudInternalCredential(new PersistedCloudCredential("id", randomCloudCredentialEncryptedData()));
        PreviewDatafeedAction.Request persistedRequest = new PreviewDatafeedAction.Request("uiam_feed", (String) null, (String) null);
        PreviewDatafeedAction.Request inlineRequest = new PreviewDatafeedAction.Request(builder.build(), null, null, null);

        assertThat(TransportPreviewDatafeedAction.isCrossProjectPreviewAllowed(persistedRequest, builder.build(), false), is(false));
        assertThat(TransportPreviewDatafeedAction.isCrossProjectPreviewAllowed(inlineRequest, builder.build(), false), is(false));
    }

    public void testWithCrossProjectModeIfEnabled_GivenCpsEnabled_ShouldEnableCrossProjectIndicesOptions() {
        assumeTrue("CPS feature flag must be enabled", CloudCredentialsExtension.ML_CROSS_PROJECT.isEnabled());
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("preview_cps_feed", "job_foo");
        builder.setIndices(Collections.singletonList("logs-*"));
        builder.setIndicesOptions(org.elasticsearch.action.support.IndicesOptions.STRICT_EXPAND_OPEN);
        CrossProjectModeDecider decider = new CrossProjectModeDecider(
            Settings.builder().put("serverless.cross_project.enabled", true).build()
        );

        DatafeedConfig result = DatafeedConfig.withCrossProjectModeIfEnabled(builder.build(), decider, true);

        assertThat(result.getIndicesOptions().resolveCrossProjectIndexExpression(), is(true));
    }

    public void testWithCrossProjectModeIfEnabled_FlagOffPreviewClearsProjectRouting() {
        assumeFalse("Run with -Des.ml_cross_project_feature_flag_enabled=false", CloudCredentialsExtension.ML_CROSS_PROJECT.isEnabled());
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("preview_flag_off_feed", "job_foo");
        builder.setIndices(Collections.singletonList("logs-*"));
        builder.setProjectRouting("_alias:prod-*");
        CrossProjectModeDecider decider = new CrossProjectModeDecider(
            Settings.builder().put("serverless.cross_project.enabled", true).build()
        );

        DatafeedConfig previewConfig = TransportPreviewDatafeedAction.buildPreviewDatafeed(builder.build()).build();
        DatafeedConfig effective = DatafeedConfig.withCrossProjectModeIfEnabled(previewConfig, decider, true);

        assertThat(effective.getProjectRouting(), nullValue());
        assertThat(effective.getIndicesOptions().resolveCrossProjectIndexExpression(), is(false));
        assertThat(previewConfig.getProjectRouting(), equalTo("_alias:prod-*"));
    }

    public void testWithCrossProjectModeIfEnabled_GivenNoCallerCredential_DoesNotPromote() {
        assumeTrue("CPS feature flag must be enabled", CloudCredentialsExtension.ML_CROSS_PROJECT.isEnabled());
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("preview_no_cred_feed", "job_foo");
        builder.setIndices(Collections.singletonList("logs-*"));
        builder.setIndicesOptions(org.elasticsearch.action.support.IndicesOptions.STRICT_EXPAND_OPEN);
        CrossProjectModeDecider decider = new CrossProjectModeDecider(
            Settings.builder().put("serverless.cross_project.enabled", true).build()
        );

        DatafeedConfig result = DatafeedConfig.withCrossProjectModeIfEnabled(builder.build(), decider, false);

        assertThat(result.getIndicesOptions().resolveCrossProjectIndexExpression(), is(false));
    }

    public void testBuildDateNanosFieldCapsRequest_GivenCpsIndicesOptions_ShouldRequestResolvedTo() {
        assumeTrue("CPS feature flag must be enabled", CloudCredentialsExtension.ML_CROSS_PROJECT.isEnabled());
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("preview_cps_feed", "job_foo");
        builder.setIndices(List.of("local-*", "linked_project:remote-*"));
        builder.setIndicesOptions(org.elasticsearch.action.support.IndicesOptions.STRICT_EXPAND_OPEN);
        CrossProjectModeDecider decider = new CrossProjectModeDecider(
            Settings.builder().put("serverless.cross_project.enabled", true).build()
        );
        DatafeedConfig datafeed = DatafeedConfig.withCrossProjectModeIfEnabled(builder.build(), decider, true);
        assertThat(datafeed.getIndicesOptions().resolveCrossProjectIndexExpression(), is(true));

        FieldCapabilitiesRequest request = TransportPreviewDatafeedAction.buildDateNanosFieldCapsRequest(datafeed, "time");

        // Without includeResolvedTo, the coordinator's cross-project resolution validator runs against an empty
        // per-project map and trips a node-fatal assertion for explicitly qualified expressions.
        assertThat(request.includeResolvedTo(), is(true));
    }

    public void testBuildDateNanosFieldCapsRequest_GivenNonCpsIndicesOptions_ShouldNotRequestResolvedTo() {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder("preview_feed", "job_foo");
        builder.setIndices(Collections.singletonList("my_index"));

        FieldCapabilitiesRequest request = TransportPreviewDatafeedAction.buildDateNanosFieldCapsRequest(builder.build(), "time");

        assertThat(request.includeResolvedTo(), is(false));
        assertThat(request.indices(), equalTo(new String[] { "my_index" }));
    }

    public void testBuildDateNanosFieldCapsRequest_GivenEsqlDatafeedWithoutIndicesOptionsShouldUseDefaults() {
        DatafeedConfig datafeed = esqlDatafeedBuilder("esql_feed", "job_foo").build();
        assertThat(datafeed.getIndicesOptions(), nullValue());

        FieldCapabilitiesRequest request = TransportPreviewDatafeedAction.buildDateNanosFieldCapsRequest(datafeed, "time");

        assertThat(request.indicesOptions(), equalTo(SearchRequest.DEFAULT_INDICES_OPTIONS));
        assertThat(request.includeResolvedTo(), is(false));
    }

    public void testBuildPreviewDatafeed_GivenNoAggregations() {
        DatafeedConfig.Builder datafeed = new DatafeedConfig.Builder("no_aggs_feed", "job_foo");
        datafeed.setIndices(Collections.singletonList("my_index"));
        datafeed.setChunkingConfig(ChunkingConfig.newManual(TimeValue.timeValueHours(1)));

        DatafeedConfig previewDatafeed = TransportPreviewDatafeedAction.buildPreviewDatafeed(datafeed.build()).build();

        assertThat(previewDatafeed.getChunkingConfig(), equalTo(ChunkingConfig.newAuto()));
    }

    public void testBuildPreviewDatafeed_GivenAggregations() {
        DatafeedConfig.Builder datafeed = new DatafeedConfig.Builder("no_aggs_feed", "job_foo");
        datafeed.setIndices(Collections.singletonList("my_index"));
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        datafeed.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(AggregationBuilders.histogram("time").interval(300000).subAggregation(maxTime).field("time"))
        );
        datafeed.setChunkingConfig(ChunkingConfig.newManual(TimeValue.timeValueHours(1)));

        DatafeedConfig previewDatafeed = TransportPreviewDatafeedAction.buildPreviewDatafeed(datafeed.build()).build();

        assertThat(previewDatafeed.getChunkingConfig(), not(equalTo(ChunkingConfig.newAuto())));
        assertThat(previewDatafeed.getChunkingConfig(), equalTo(datafeed.build().getChunkingConfig()));
    }

    public void testPreviewDatafeedExtractorWithNothingToExtractShouldReturnEmptyArray() throws IOException {
        when(dataExtractor.hasNext()).thenReturn(false);

        TransportPreviewDatafeedAction.previewDatafeed(dataExtractor, actionListener);

        assertThat(capturedResponse, equalTo("[]"));
        assertThat(capturedFailure, is(nullValue()));
        verify(dataExtractor, never()).next();
        verify(dataExtractor).destroy();
    }

    public void testPreviewDatafeed_GivenEmptyStream() throws IOException {
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(SearchIntervalTests.createRandom(), Optional.empty(), List.of())
        );

        TransportPreviewDatafeedAction.previewDatafeed(dataExtractor, actionListener);

        assertThat(capturedResponse, equalTo("[]"));
        assertThat(capturedFailure, is(nullValue()));
        verify(dataExtractor).destroy();
    }

    public void testPreviewDatafeed_GivenNonEmptyStream() throws IOException {
        String streamAsString = "{\"a\":1, \"b\":2} {\"c\":3, \"d\":4}\n{\"e\":5, \"f\":6}";
        InputStream stream = new ByteArrayInputStream(streamAsString.getBytes(StandardCharsets.UTF_8));
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(SearchIntervalTests.createRandom(), Optional.of(stream), List.of())
        );

        TransportPreviewDatafeedAction.previewDatafeed(dataExtractor, actionListener);

        assertThat(capturedResponse, equalTo("[{\"a\":1,\"b\":2},{\"c\":3,\"d\":4},{\"e\":5,\"f\":6}]"));
        assertThat(capturedFailure, is(nullValue()));
        verify(dataExtractor).destroy();
    }

    public void testEsqlRowsOnSeparateLinesWithLeadingSpaceShouldReturnJsonArray() throws IOException {
        // The ES|QL extractor writes one row per line and the JSON generator prefixes each row after the first with a space.
        String streamAsString = "{\"a\":1}\n {\"b\":2}\n {\"c\":3}\n";
        InputStream stream = new ByteArrayInputStream(streamAsString.getBytes(StandardCharsets.UTF_8));
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(SearchIntervalTests.createRandom(), Optional.of(stream), List.of())
        );

        TransportPreviewDatafeedAction.previewDatafeed(dataExtractor, actionListener);

        assertThat(capturedResponse, equalTo("[{\"a\":1},{\"b\":2},{\"c\":3}]"));
        assertThat(capturedFailure, is(nullValue()));
        verify(dataExtractor).destroy();
    }

    public void testObjectsWithBraceSpaceInsideStringShouldBeReturnedUnchanged() throws IOException {
        previewStream("{\"m\":\"a} {b\"}\n {\"m\":\"say \\\"} {\\\" twice\"}\n");

        assertThat(capturedResponse, equalTo("[{\"m\":\"a} {b\"},{\"m\":\"say \\\"} {\\\" twice\"}]"));
        assertThat(capturedFailure, is(nullValue()));
    }

    public void testBlankLinesBetweenRowsShouldBeIgnored() throws IOException {
        previewStream("{\"a\":1}\n\n   \n {\"b\":2}\n\n");

        assertThat(capturedResponse, equalTo("[{\"a\":1},{\"b\":2}]"));
        assertThat(capturedFailure, is(nullValue()));
    }

    public void testNonObjectRootValueShouldFailPreview() throws IOException {
        previewStream("{\"a\":1}\n 2\n");

        assertThat(capturedResponse, is(nullValue()));
        assertThat(capturedFailure, is(instanceOf(IllegalStateException.class)));
        verify(dataExtractor).destroy();
    }

    private void previewStream(String streamAsString) throws IOException {
        InputStream stream = new ByteArrayInputStream(streamAsString.getBytes(StandardCharsets.UTF_8));
        when(dataExtractor.hasNext()).thenReturn(true);
        when(dataExtractor.next()).thenReturn(
            new DataExtractor.DataResult(SearchIntervalTests.createRandom(), Optional.of(stream), List.of())
        );

        TransportPreviewDatafeedAction.previewDatafeed(dataExtractor, actionListener);
    }

    public void testPreviewDatafeed_GivenFailure() throws IOException {
        when(dataExtractor.hasNext()).thenReturn(true);
        doThrow(new RuntimeException("failed")).when(dataExtractor).next();

        TransportPreviewDatafeedAction.previewDatafeed(dataExtractor, actionListener);

        assertThat(capturedResponse, is(nullValue()));
        assertThat(capturedFailure.getMessage(), equalTo("failed"));
        verify(dataExtractor).destroy();
    }

    public void testTimeFieldIsDateNanos_GivenFieldAbsent_ReturnsFalse() {
        FieldCapabilitiesResponse response = FieldCapabilitiesResponse.empty();
        assertThat(TransportPreviewDatafeedAction.timeFieldIsDateNanos(response, "time"), is(false));
    }

    public void testTimeFieldIsDateNanos_GivenDateNanos_ReturnsTrue() {
        String timeField = "event_time";
        var caps = new FieldCapabilitiesBuilder(timeField, DateFieldMapper.DATE_NANOS_CONTENT_TYPE).build();
        Map<String, FieldCapabilities> byType = Map.of(DateFieldMapper.DATE_NANOS_CONTENT_TYPE, caps);
        FieldCapabilitiesResponse response = new FieldCapabilitiesResponse(Strings.EMPTY_ARRAY, Map.of(timeField, byType));
        assertThat(TransportPreviewDatafeedAction.timeFieldIsDateNanos(response, timeField), is(true));
    }

    public void testTimeFieldIsDateNanos_GivenDateOnly_ReturnsFalse() {
        String timeField = "event_time";
        var caps = new FieldCapabilitiesBuilder(timeField, DateFieldMapper.CONTENT_TYPE).build();
        Map<String, FieldCapabilities> byType = Map.of(DateFieldMapper.CONTENT_TYPE, caps);
        FieldCapabilitiesResponse response = new FieldCapabilitiesResponse(Strings.EMPTY_ARRAY, Map.of(timeField, byType));
        assertThat(TransportPreviewDatafeedAction.timeFieldIsDateNanos(response, timeField), is(false));
    }
}
