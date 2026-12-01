/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.plugins.Plugin;
import org.junit.Before;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;

/**
 * Apart from {@link IntoIT} because it needs {@link DataStreamsPlugin}: its index settings provider gives a time series data stream
 * its dimensions, and the wipe after a test needs it to delete a data stream.
 */
public class IntoTemplateDataStreamIT extends AbstractEsqlIntegTestCase {
    private static final String DATA_STREAM = "into-template-ds";
    private static final String TIME_SERIES_DATA_STREAM = "into-template-tsds";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), DataStreamsPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void requiresInto() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
    }

    public void testTemplateCreatesADataStreamOnTheFirstWrite() throws IOException {
        putDataStreamTemplate(DATA_STREAM, Settings.builder(), """
            {"properties":{"@timestamp":{"type":"date"},"k":{"type":"keyword"},"l":{"type":"integer"}}}""");

        try (EsqlQueryResponse response = run(Strings.format("""
            ROW @timestamp = TO_DATETIME("2026-01-15T12:34:56.789Z"), k = "hello", l = 42 | INTO %s""", DATA_STREAM))) {
            assertThat(getValuesList(response), equalTo(List.of(Arrays.asList(1L, 1L, 0L, null))));
        }

        refresh(DATA_STREAM);
        try (EsqlQueryResponse response = run("FROM " + DATA_STREAM + " | KEEP k, l")) {
            assertThat(getValuesList(response), equalTo(List.of(List.of("hello", 42))));
        }
    }

    public void testTemplateCreatesATimeSeriesDataStreamOnTheFirstWrite() throws IOException {
        // The index gets its dimensions when it is created, so the template has none
        putDataStreamTemplate(TIME_SERIES_DATA_STREAM, Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES), """
            {"properties":{
              "@timestamp":{"type":"date"},
              "host":{"type":"keyword","time_series_dimension":true},
              "cpu":{"type":"double","time_series_metric":"gauge"}}}""");

        try (EsqlQueryResponse response = run(Strings.format("""
            ROW @timestamp = NOW(), host = ["a", "b"], cpu = 0.5 | MV_EXPAND host | INTO %s""", TIME_SERIES_DATA_STREAM))) {
            assertThat(getValuesList(response), equalTo(List.of(Arrays.asList(2L, 2L, 0L, null))));
        }

        refresh(TIME_SERIES_DATA_STREAM);
        try (EsqlQueryResponse response = run("FROM " + TIME_SERIES_DATA_STREAM + " | STATS hosts = COUNT_DISTINCT(host)")) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(2L))));
        }
    }

    public void testTemplateWithADimensionInADynamicTemplateIsRefusedWithoutCreatingTheDataStream() throws IOException {
        putDataStreamTemplate(TIME_SERIES_DATA_STREAM, Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES), """
            {
              "dynamic_templates":[{"labels":{"path_match":"labels.*","mapping":{"type":"keyword","time_series_dimension":true}}}],
              "properties":{
                "@timestamp":{"type":"date"},
                "host":{"type":"keyword","time_series_dimension":true},
                "cpu":{"type":"double","time_series_metric":"gauge"}}}""");

        expectThrows(
            ElasticsearchStatusException.class,
            equalTo("INTO [" + TIME_SERIES_DATA_STREAM + "] does not support indices that route from _source"),
            () -> run(Strings.format("ROW @timestamp = NOW(), host = \"a\", cpu = 0.5 | INTO %s", TIME_SERIES_DATA_STREAM)).close()
        );

        assertFalse(indexExists(TIME_SERIES_DATA_STREAM));
    }

    private static void putDataStreamTemplate(String name, Settings.Builder settings, String mappings) throws IOException {
        // INTO writes through batch indexing, which every destination has to enable
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(name))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .template(
                Template.builder()
                    .settings(settings.put(IndexSettings.BATCH_INDEXING.getKey(), true))
                    .mappings(CompressedXContent.fromJSON(mappings))
            )
            .build();
        TransportPutComposableIndexTemplateAction.Request request = new TransportPutComposableIndexTemplateAction.Request(name);
        request.indexTemplate(template);
        assertAcked(client().execute(TransportPutComposableIndexTemplateAction.TYPE, request));
    }
}
