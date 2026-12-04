/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.core.esql.action.EsqlResponse;
import org.elasticsearch.xpack.core.esql.action.internal.SharedSecrets;
import org.elasticsearch.xpack.core.ml.datafeed.ChunkingConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.rollup.action.GetRollupIndexCapsAction;
import org.elasticsearch.xpack.core.rollup.action.RollableIndexCaps;
import org.elasticsearch.xpack.core.rollup.action.RollupJobCaps;
import org.elasticsearch.xpack.core.rollup.job.DateHistogramGroupConfig;
import org.elasticsearch.xpack.core.rollup.job.GroupConfig;
import org.elasticsearch.xpack.core.rollup.job.MetricConfig;
import org.elasticsearch.xpack.core.rollup.job.RollupJobConfig;
import org.elasticsearch.xpack.core.rollup.job.TermsGroupConfig;
import org.elasticsearch.xpack.core.security.cloud.CloudCredentialManager;
import org.elasticsearch.xpack.core.security.cloud.CloudCredentialsExtension;
import org.elasticsearch.xpack.core.security.cloud.PersistedCloudCredential;
import org.elasticsearch.xpack.ml.datafeed.DatafeedRunnerTests;
import org.elasticsearch.xpack.ml.datafeed.DatafeedSearchTelemetry;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.extractor.aggregation.AggregationDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.aggregation.RollupDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.chunked.ChunkedDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlRowLimit;
import org.elasticsearch.xpack.ml.datafeed.extractor.scroll.ScrollDataExtractorFactory;
import org.junit.Before;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.core.security.cloud.CloudCredentialTestUtils.randomCloudCredentialEncryptedData;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DataExtractorFactoryTests extends ESTestCase {

    private FieldCapabilitiesResponse fieldsCapabilities;
    private GetRollupIndexCapsAction.Response getRollupIndexResponse;

    private Client client;
    private DatafeedTimingStatsReporter timingStatsReporter;
    private CloudCredentialManager cloudCredentialManager;

    @Override
    protected NamedXContentRegistry xContentRegistry() {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, Collections.emptyList());
        return new NamedXContentRegistry(searchModule.getNamedXContents());
    }

    @Before
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void setUpTests() {
        client = mock(Client.class);
        timingStatsReporter = mock(DatafeedTimingStatsReporter.class);
        cloudCredentialManager = mock(CloudCredentialManager.class);
        when(cloudCredentialManager.wrapClient(any(Client.class), nullable(PersistedCloudCredential.class))).thenAnswer(
            invocation -> invocation.getArgument(0)
        );
        ThreadPool threadPool = mock(ThreadPool.class);
        when(client.threadPool()).thenReturn(threadPool);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        fieldsCapabilities = mock(FieldCapabilitiesResponse.class);
        when(fieldsCapabilities.getIndices()).thenReturn(new String[] { "test_index_1" });
        givenAggregatableField("time", "date");
        givenAggregatableField("field", "keyword");

        getRollupIndexResponse = mock(GetRollupIndexCapsAction.Response.class);
        when(getRollupIndexResponse.getJobs()).thenReturn(new HashMap<>());

        doAnswer(invocationMock -> {
            ActionListener listener = (ActionListener) invocationMock.getArguments()[2];
            listener.onResponse(fieldsCapabilities);
            return null;
        }).when(client).execute(same(TransportFieldCapabilitiesAction.TYPE), any(), any());

        doAnswer(invocationMock -> {
            ActionListener listener = (ActionListener) invocationMock.getArguments()[2];
            listener.onResponse(getRollupIndexResponse);
            return null;
        }).when(client).execute(same(GetRollupIndexCapsAction.INSTANCE), any(), any());
    }

    public void testCreateDataExtractorFactoryGivenDefaultScrollAndNoMatchingIndices() {
        when(fieldsCapabilities.getIndices()).thenReturn(new String[0]);

        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo").build();

        ActionListener<DataExtractorFactory> listener = ActionListener.wrap(
            dataExtractorFactory -> fail("factory creation should have failed as there are no matching indices"),
            e -> assertThat(
                e.getMessage(),
                equalTo("datafeed [datafeed1] cannot retrieve data because no index " + "matches datafeed's indices [myIndex]")
            )
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig,
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenDefaultScroll() {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo").build();

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig,
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenScrollWithAutoChunk() {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newAuto());

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenScrollWithOffChunk() {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ScrollDataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenDefaultAggregation() {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(AggregationBuilders.histogram("time").interval(300000).subAggregation(maxTime).field("time"))
        );

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenAggregationWithOffChunk() {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(AggregationBuilders.histogram("time").interval(300000).subAggregation(maxTime).field("time"))
        );

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(AggregationDataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenDefaultAggregationWithAutoChunk() {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(AggregationBuilders.histogram("time").interval(300000).subAggregation(maxTime).field("time"))
        );
        datafeedConfig.setChunkingConfig(ChunkingConfig.newAuto());

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupAndValidAggregationAndRuntimeFields() {
        givenAggregatableRollup("myField", "max", 5, "termField");
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        MaxAggregationBuilder myField = AggregationBuilders.max("myField").field("myField");
        TermsAggregationBuilder myTerm = AggregationBuilders.terms("termAgg").field("termField").subAggregation(myField);
        Map<String, Object> settings = new HashMap<>();
        settings.put("type", "keyword");
        settings.put("script", "");
        Map<String, Object> field = new HashMap<>();
        field.put("runtime_field_bar", settings);
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(
                    AggregationBuilders.dateHistogram("time")
                        .fixedInterval(new DateHistogramInterval("600000ms"))
                        .subAggregation(maxTime)
                        .subAggregation(myTerm)
                        .field("time")
                )
        ).setRuntimeMappings(field);
        ActionListener<DataExtractorFactory> listener = ActionListener.wrap(dataExtractorFactory -> fail(), e -> {
            assertThat(
                e.getMessage(),
                equalTo("The datafeed has runtime_mappings defined, runtime fields are not supported in rollup searches")
            );
            assertThat(e, instanceOf(IllegalArgumentException.class));
        });
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupAndValidAggregation() {
        givenAggregatableRollup("myField", "max", 5, "termField");
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        MaxAggregationBuilder myField = AggregationBuilders.max("myField").field("myField");
        TermsAggregationBuilder myTerm = AggregationBuilders.terms("termAgg").field("termField").subAggregation(myField);
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(
                    AggregationBuilders.dateHistogram("time")
                        .fixedInterval(new DateHistogramInterval("600000ms"))
                        .subAggregation(maxTime)
                        .subAggregation(myTerm)
                        .field("time")
                )
        );
        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(RollupDataExtractorFactory.class))
        );
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupAndRemoteIndex() {
        givenAggregatableRollup("myField", "max", 5, "termField");
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setIndices(Collections.singletonList("cluster_two:my_index"));
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        MaxAggregationBuilder myField = AggregationBuilders.max("myField").field("myField");
        TermsAggregationBuilder myTerm = AggregationBuilders.terms("termAgg").field("termField").subAggregation(myField);
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(
                    AggregationBuilders.dateHistogram("time")
                        .fixedInterval(new DateHistogramInterval("600000ms"))
                        .subAggregation(maxTime)
                        .subAggregation(myTerm)
                        .field("time")
                )
        );

        // Test with remote index, aggregation, and no chunking
        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(AggregationDataExtractorFactory.class))
        );
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );

        // Test with remote index, aggregation, and chunking
        datafeedConfig.setChunkingConfig(ChunkingConfig.newAuto());
        listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class))
        );
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );

        // Test with remote index, no aggregation, and no chunking
        datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setIndices(Collections.singletonList("cluster_two:my_index"));
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());

        listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ScrollDataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );

        // Test with remote index, no aggregation, and chunking
        datafeedConfig.setChunkingConfig(ChunkingConfig.newAuto());
        listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class))
        );
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupAndValidAggregationAndAutoChunk() {
        givenAggregatableRollup("myField", "max", 5, "termField");
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newAuto());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        MaxAggregationBuilder myField = AggregationBuilders.max("myField").field("myField");
        TermsAggregationBuilder myTerm = AggregationBuilders.terms("termAgg").field("termField").subAggregation(myField);
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(
                    AggregationBuilders.dateHistogram("time")
                        .fixedInterval(new DateHistogramInterval("600000ms"))
                        .subAggregation(maxTime)
                        .subAggregation(myTerm)
                        .field("time")
                )
        );
        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class))
        );
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupButNoAggregations() {
        givenAggregatableRollup("myField", "max", 5);
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());

        ActionListener<DataExtractorFactory> listener = ActionListener.wrap(dataExtractorFactory -> fail(), e -> {
            assertThat(e.getMessage(), equalTo("Aggregations are required when using Rollup indices"));
            assertThat(e, instanceOf(IllegalArgumentException.class));
        });

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupWithBadInterval() {
        givenAggregatableRollup("myField", "max", 7, "termField");
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        MaxAggregationBuilder myField = AggregationBuilders.max("myField").field("myField");
        TermsAggregationBuilder myTerm = AggregationBuilders.terms("termAgg").field("termField").subAggregation(myField);
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(
                    AggregationBuilders.dateHistogram("time")
                        .fixedInterval(new DateHistogramInterval("600000ms"))
                        .subAggregation(maxTime)
                        .subAggregation(myTerm)
                        .field("time")
                )
        );
        ActionListener<DataExtractorFactory> listener = ActionListener.wrap(dataExtractorFactory -> fail(), e -> {
            assertThat(
                e.getMessage(),
                containsString(
                    "Rollup capabilities do not have a [date_histogram] aggregation with an interval "
                        + "that is a multiple of the datafeed's interval."
                )
            );
            assertThat(e, instanceOf(IllegalArgumentException.class));
        });
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupMissingTerms() {
        givenAggregatableRollup("myField", "max", 5);
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        MaxAggregationBuilder myField = AggregationBuilders.max("myField").field("myField");
        TermsAggregationBuilder myTerm = AggregationBuilders.terms("termAgg").field("termField").subAggregation(myField);
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(
                    AggregationBuilders.dateHistogram("time")
                        .fixedInterval(new DateHistogramInterval("600000ms"))
                        .subAggregation(maxTime)
                        .subAggregation(myTerm)
                        .field("time")
                )
        );
        ActionListener<DataExtractorFactory> listener = ActionListener.wrap(dataExtractorFactory -> fail(), e -> {
            assertThat(
                e.getMessage(),
                containsString("Rollup capabilities do not support all the datafeed aggregations at the desired interval.")
            );
            assertThat(e, instanceOf(IllegalArgumentException.class));
        });
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateDataExtractorFactoryGivenRollupMissingMetric() {
        givenAggregatableRollup("myField", "max", 5, "termField");
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig.Builder datafeedConfig = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        datafeedConfig.setChunkingConfig(ChunkingConfig.newOff());
        MaxAggregationBuilder maxTime = AggregationBuilders.max("time").field("time");
        MaxAggregationBuilder myField = AggregationBuilders.max("myField").field("otherField");
        TermsAggregationBuilder myTerm = AggregationBuilders.terms("termAgg").field("termField").subAggregation(myField);
        datafeedConfig.setParsedAggregations(
            AggregatorFactories.builder()
                .addAggregator(
                    AggregationBuilders.dateHistogram("time")
                        .fixedInterval(new DateHistogramInterval("600000ms"))
                        .subAggregation(maxTime)
                        .subAggregation(myTerm)
                        .field("time")
                )
        );
        ActionListener<DataExtractorFactory> listener = ActionListener.wrap(dataExtractorFactory -> fail(), e -> {
            assertThat(
                e.getMessage(),
                containsString("Rollup capabilities do not support all the datafeed aggregations at the desired interval.")
            );
            assertThat(e, instanceOf(IllegalArgumentException.class));
        });
        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            datafeedConfig.build(),
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );
    }

    public void testCreateGivenEsqlQueryShouldRouteToChunkedEsqlFactoryAndBypassRollupCheck() {
        givenAggregatableRollup("myField", "max", 5, "termField");

        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);

        DatafeedConfig datafeedConfig = esqlDatafeedBuilder("esql-datafeed", "foo").setChunkingConfig(ChunkingConfig.newAuto()).build();

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(dataExtractorFactory -> {
            assertThat(dataExtractorFactory, instanceOf(ChunkedDataExtractorFactory.class));
            assertThat(((ChunkedDataExtractorFactory) dataExtractorFactory).getDelegate(), instanceOf(EsqlDataExtractorFactory.class));
        });

        // The factory runs one DESCRIBE at creation.
        withEsqlDescribingDateColumn(
            "time",
            () -> DataExtractorFactory.create(
                client,
                cloudCredentialManager,
                datafeedConfig,
                null,
                jobBuilder.build(new Date()),
                xContentRegistry(),
                timingStatsReporter,
                DatafeedSearchTelemetry.NOOP,
                EsqlRowLimit.DEFAULT,
                listener
            )
        );
        verify(client, never()).execute(same(GetRollupIndexCapsAction.INSTANCE), any(), any());
    }

    public void testCreateGivenEsqlQueryShouldPassExtraFiltersToTheEsqlFactory() {
        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);
        DatafeedConfig datafeedConfig = esqlDatafeedBuilder("esql-datafeed", "foo").setChunkingConfig(ChunkingConfig.newAuto()).build();
        QueryBuilder extraFilters = QueryBuilders.boolQuery().mustNot(QueryBuilders.termsQuery("_tier", "data_frozen", "data_cold"));
        AtomicReference<DataExtractorFactory> created = new AtomicReference<>();

        withEsqlDescribingDateColumn(
            "time",
            () -> DataExtractorFactory.create(
                client,
                cloudCredentialManager,
                datafeedConfig,
                extraFilters,
                jobBuilder.build(new Date()),
                xContentRegistry(),
                timingStatsReporter,
                DatafeedSearchTelemetry.NOOP,
                EsqlRowLimit.DEFAULT,
                ActionTestUtils.assertNoFailureListener(created::set)
            )
        );

        EsqlDataExtractorFactory esqlFactory = (EsqlDataExtractorFactory) ((ChunkedDataExtractorFactory) created.get()).getDelegate();
        assertThat(esqlFactory.extraFilters(), sameInstance(extraFilters));
    }

    /** Runs {@code body} with the ES|QL request builder stubbed so that every query is answered by {@code answer}. */
    @SuppressWarnings("unchecked")
    private static void withEsqlAnswer(Consumer<ActionListener<EsqlQueryResponse>> answer, Runnable body) {
        EsqlQueryRequestBuilder<EsqlQueryRequest, EsqlQueryResponse> builder = mock();
        when(builder.query(any())).thenReturn(builder);
        when(builder.allowPartialResults(anyBoolean())).thenReturn(builder);
        doAnswer(invocation -> {
            answer.accept((ActionListener<EsqlQueryResponse>) invocation.getArgument(0));
            return null;
        }).when(builder).execute(any(ActionListener.class));
        SharedSecrets.setEsqlQueryRequestBuilderAccess(client -> builder);
        try {
            body.run();
        } finally {
            SharedSecrets.setEsqlQueryRequestBuilderAccess(null);
        }
    }

    /** Runs {@code body} with every ES|QL query failing as an index that does not exist yet. */
    private static void withMissingEsqlSource(Runnable body) {
        withEsqlAnswer(listener -> listener.onFailure(new IndexNotFoundException("myIndex")), body);
    }

    /** Runs {@code body} with every ES|QL query answered as a DESCRIBE that reports {@code timeField} as a date column. */
    @SuppressWarnings("unchecked")
    private static void withEsqlDescribingDateColumn(String timeField, Runnable body) {
        ColumnInfo name = mock(ColumnInfo.class);
        when(name.name()).thenReturn("name");
        ColumnInfo type = mock(ColumnInfo.class);
        when(type.name()).thenReturn("type");
        EsqlResponse response = mock(EsqlResponse.class);
        doReturn(List.of(name, type)).when(response).columns();
        when(response.rows()).thenReturn((Iterable<Iterable<Object>>) (Iterable<?>) List.of(List.<Object>of(timeField, "date")));
        EsqlQueryResponse queryResponse = mock(EsqlQueryResponse.class);
        when(queryResponse.response()).thenReturn(response);
        withEsqlAnswer(listener -> listener.onResponse(queryResponse), body);
    }

    private static DatafeedConfig.Builder esqlDatafeedBuilder(String datafeedId, String jobId) {
        DatafeedConfig.Builder builder = new DatafeedConfig.Builder(datafeedId, jobId);
        builder.setEsqlQuery("FROM myIndex");
        return builder;
    }

    private void givenAggregatableRollup(String field, String type, int minuteInterval, String... groupByTerms) {
        List<MetricConfig> metricConfigs = Arrays.asList(
            new MetricConfig(field, Collections.singletonList(type)),
            new MetricConfig("time", Arrays.asList("min", "max"))
        );
        TermsGroupConfig termsGroupConfig = null;
        if (groupByTerms.length > 0) {
            termsGroupConfig = new TermsGroupConfig(groupByTerms);
        }
        RollupJobConfig rollupJobConfig = new RollupJobConfig(
            "rollupJob1",
            "myIndexes*",
            "myIndex_rollup",
            "*/30 * * * * ?",
            300,
            new GroupConfig(
                new DateHistogramGroupConfig.FixedInterval("time", DateHistogramInterval.minutes(minuteInterval)),
                null,
                termsGroupConfig
            ),
            metricConfigs,
            null
        );
        RollupJobCaps rollupJobCaps = new RollupJobCaps(rollupJobConfig);
        RollableIndexCaps rollableIndexCaps = new RollableIndexCaps("myIndex_rollup", Collections.singletonList(rollupJobCaps));
        Map<String, RollableIndexCaps> jobs = Maps.newMapWithExpectedSize(1);
        jobs.put("rollupJob1", rollableIndexCaps);
        when(getRollupIndexResponse.getJobs()).thenReturn(jobs);
    }

    public void testCreateUsesPersistedCredentialWhenCpsFlagOffAndRoutingPresent() {
        assumeFalse("Run with -Des.ml_cross_project_feature_flag_enabled=false", CloudCredentialsExtension.ML_CROSS_PROJECT.isEnabled());
        PersistedCloudCredential cred = new PersistedCloudCredential("cred-id", randomCloudCredentialEncryptedData());
        DatafeedConfig.Builder builder = DatafeedRunnerTests.createDatafeedConfig("datafeed1", "foo");
        builder.setProjectRouting("_alias:_origin");
        builder.setCloudInternalCredential(cred);
        DatafeedConfig persisted = builder.build();

        CrossProjectModeDecider decider = new CrossProjectModeDecider(
            Settings.builder().put("serverless.cross_project.enabled", true).build()
        );
        DatafeedConfig effective = DatafeedConfig.withCrossProjectModeIfEnabled(persisted, decider, true);
        assertThat(effective.getProjectRouting(), nullValue());
        assertThat(effective.getCloudInternalCredential(), equalTo(cred));

        DataDescription.Builder dataDescription = new DataDescription.Builder();
        dataDescription.setTimeField("time");
        Job.Builder jobBuilder = DatafeedRunnerTests.createDatafeedJob();
        jobBuilder.setDataDescription(dataDescription);

        ActionListener<DataExtractorFactory> listener = ActionTestUtils.assertNoFailureListener(
            dataExtractorFactory -> assertThat(dataExtractorFactory, instanceOf(DataExtractorFactory.class))
        );

        DataExtractorFactory.create(
            client,
            cloudCredentialManager,
            effective,
            null,
            jobBuilder.build(new Date()),
            xContentRegistry(),
            timingStatsReporter,
            DatafeedSearchTelemetry.NOOP,
            EsqlRowLimit.DEFAULT,
            listener
        );

        verify(cloudCredentialManager).wrapClient(same(client), eq(cred));
    }

    private void givenAggregatableField(String field, String type) {
        FieldCapabilities fieldCaps = mock(FieldCapabilities.class);
        when(fieldCaps.isSearchable()).thenReturn(true);
        when(fieldCaps.isAggregatable()).thenReturn(true);
        Map<String, FieldCapabilities> fieldCapsMap = new HashMap<>();
        fieldCapsMap.put(type, fieldCaps);
        when(fieldsCapabilities.getField(field)).thenReturn(fieldCapsMap);
    }
}
