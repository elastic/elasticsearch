/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.integration;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedTimingStats;
import org.elasticsearch.xpack.core.ml.datafeed.DelayedDataCheckConfig;
import org.elasticsearch.xpack.core.ml.job.config.AnalysisConfig;
import org.elasticsearch.xpack.core.ml.job.config.DataDescription;
import org.elasticsearch.xpack.core.ml.job.config.Detector;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.encryption.EncryptionPlugin;
import org.elasticsearch.xpack.esql.core.plugin.EsqlCorePlugin;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlDataExtractorFactory;
import org.elasticsearch.xpack.ml.support.BaseMlIntegTestCase;
import org.junit.BeforeClass;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.test.NodeRoles.onlyRoles;
import static org.hamcrest.Matchers.equalTo;

/**
 * Runs the real ES|QL {@code | DESCRIBE} and extraction query through {@link EsqlDataExtractorFactory} and checks which columns reach
 * the data sent to autodetect. The unit tests stub ES|QL, so only this test notices when ES|QL changes how it handles {@code IN} or
 * {@code KEEP} params.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EsqlDatafeedColumnProjectionIT extends BaseMlIntegTestCase {

    private static final String INDEX = "esql-column-projection-data";
    private static final long TIMESTAMP = 1_700_000_000_000L;

    /** The field and type pairs of the index, as passed to {@code setMapping}. */
    private String[] mapping;

    @BeforeClass
    public static void checkFeatureFlagEnabled() {
        assumeTrue("ES|QL datafeeds feature flag must be enabled", MachineLearning.ESQL_DATAFEEDS_FEATURE_FLAG.isEnabled());
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings)).put("esql.federation.enabled", false).build();
    }

    @Override
    @SuppressWarnings("unchecked")
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopyNoNullElements(
            super.nodePlugins(),
            EsqlCorePlugin.class,
            EncryptionPlugin.class,
            EsqlPlugin.class
        );
    }

    public void testRawQueryWithOtherColumnsShouldExtractOnlyTheJobColumns() throws Exception {
        setUpCluster("@timestamp", "type=date", "bytes", "type=long", "host", "type=keyword", "message", "type=keyword");

        assertThat(extractedFields("FROM " + INDEX, "bytes", "host"), equalTo(new TreeSet<>(Set.of("@timestamp", "bytes", "host"))));
    }

    public void testNamesWithSpecialCharactersShouldBeProjectedLiterally() throws Exception {
        setUpCluster("@timestamp", "type=date", "by tes", "type=long", "host.name", "type=keyword", "star*", "type=keyword");

        assertThat(
            extractedFields("FROM " + INDEX, "by tes", "host.name"),
            equalTo(new TreeSet<>(Set.of("@timestamp", "by tes", "host.name")))
        );
    }

    public void testJobFieldMissingFromTheOutputShouldExtractEveryColumn() throws Exception {
        setUpCluster("@timestamp", "type=date", "bytes", "type=long", "message", "type=keyword");

        // The output has no host column. A projection would drop host for the whole task if a later mapping added it.
        assertThat(extractedFields("FROM " + INDEX, "bytes", "host"), equalTo(new TreeSet<>(Set.of("@timestamp", "bytes", "message"))));
    }

    public void testManyOtherColumnsSortingBeforeTheJobColumnsShouldStillExtractOnlyTheJobColumns() throws Exception {
        // Mapping order is not the DESCRIBE order. These columns sort before the job columns, so a DESCRIBE that did not list the job
        // columns first would cut them off at its row limit and the projection would be skipped.
        setUpCluster(
            "@timestamp",
            "type=date",
            "a_extra_1",
            "type=keyword",
            "a_extra_2",
            "type=keyword",
            "a_extra_3",
            "type=keyword",
            "a_extra_4",
            "type=long",
            "a_extra_5",
            "type=long",
            "bytes",
            "type=long",
            "host",
            "type=keyword",
            "z_extra",
            "type=keyword"
        );

        assertThat(extractedFields("FROM " + INDEX, "bytes", "host"), equalTo(new TreeSet<>(Set.of("@timestamp", "bytes", "host"))));
    }

    private void setUpCluster(String... mapping) throws Exception {
        this.mapping = mapping;
        internalCluster().ensureAtMostNumDataNodes(0);
        internalCluster().startMasterOnlyNode();
        internalCluster().startNode(onlyRoles(Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.ML_ROLE)));
        ensureStableCluster(2);
        client().admin().indices().prepareCreate(INDEX).setSettings(indexSettings(1, 0)).setMapping(mapping).get();
        ensureGreen(INDEX);
    }

    /** The field names of the documents extracted for the one indexed row, for a job that analyses {@code bytes} by {@code host}. */
    private Set<String> extractedFields(String esqlQuery, String fieldName, String byFieldName) throws IOException {
        client().prepareIndex(INDEX).setSource(documentSource()).get();
        client().admin().indices().prepareRefresh(INDEX).get();

        Detector.Builder detector = new Detector.Builder("mean", fieldName);
        detector.setByFieldName(byFieldName);
        AnalysisConfig.Builder analysisConfig = new AnalysisConfig.Builder(Collections.singletonList(detector.build()));
        analysisConfig.setBucketSpan(TimeValue.timeValueMinutes(5));
        Job.Builder jobBuilder = new Job.Builder("esql-column-projection-job");
        jobBuilder.setAnalysisConfig(analysisConfig);
        jobBuilder.setDataDescription(new DataDescription.Builder().setTimeField("@timestamp").setTimeFormat(DataDescription.EPOCH_MS));
        Job job = jobBuilder.build(new Date());
        DatafeedConfig datafeed = new DatafeedConfig.Builder("esql-column-projection-datafeed", job.getId()).setEsqlQuery(esqlQuery)
            .setDelayedDataCheckConfig(DelayedDataCheckConfig.disabledDelayedDataCheckConfig())
            .build();

        PlainActionFuture<DataExtractorFactory> factory = new PlainActionFuture<>();
        EsqlDataExtractorFactory.create(
            client(),
            datafeed,
            job,
            new DatafeedTimingStatsReporter(new DatafeedTimingStats(job.getId()), (stats, refreshPolicy, listener) -> {}),
            null,
            null,
            factory
        );
        DataExtractor extractor = factory.actionGet().newExtractor(TIMESTAMP, TIMESTAMP + 1000);
        assertTrue(extractor.hasNext());
        InputStream data = extractor.next().data().orElseThrow();
        Set<String> fields = new TreeSet<>();
        for (String line : new String(data.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
            fields.addAll(XContentHelper.convertToMap(JsonXContent.jsonXContent, line, false).keySet());
        }
        return fields;
    }

    /** One document with every mapped field populated, so a column that is not projected away would show up in the output. */
    private Map<String, Object> documentSource() {
        Map<String, Object> source = new HashMap<>();
        for (int i = 0; i < mapping.length; i += 2) {
            source.put(mapping[i], switch (mapping[i + 1]) {
                case "type=date" -> TIMESTAMP;
                case "type=long" -> 5L;
                case "type=keyword" -> "value";
                default -> throw new AssertionError("unexpected mapping [" + mapping[i + 1] + "]");
            });
        }
        return source;
    }
}
