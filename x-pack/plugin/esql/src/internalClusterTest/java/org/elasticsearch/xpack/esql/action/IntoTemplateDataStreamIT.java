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
import org.elasticsearch.action.datastreams.DeleteDataStreamAction;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.plugins.Plugin;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * {@code INTO} a name that does not exist, which a template for a data stream matches, so that the first write creates the data
 * stream. It is apart from {@link IntoIT} since it needs the plugin that deletes data streams, which the cluster of the other tests
 * does not have.
 */
public class IntoTemplateDataStreamIT extends AbstractEsqlIntegTestCase {
    private static final String DATA_STREAM = "into-template-ds";
    private static final String TIME_SERIES_DATA_STREAM = "into-template-tsds";
    private static final String TIME_SERIES_ROUTING_PATH_DATA_STREAM = "into-template-tsds-routing-path";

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
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    /** The wipe after a test cannot delete the write index of a data stream, nor a template that one uses. */
    @After
    public void deleteDataStream() {
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled() && EsqlCapabilities.Cap.INTO_COMMAND.isEnabled()) {
            client().execute(
                DeleteDataStreamAction.INSTANCE,
                new DeleteDataStreamAction.Request(TimeValue.THIRTY_SECONDS, "into-template-*")
            ).actionGet();
        }
    }

    public void testTemplateCreatesADataStreamOnTheFirstWrite() throws IOException {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(DATA_STREAM))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .template(
                Template.builder()
                    .settings(Settings.builder().put(IndexSettings.BATCH_INDEXING.getKey(), true))
                    .mappings(
                        CompressedXContent.fromJSON(
                            "{\"properties\":{\"@timestamp\":{\"type\":\"date\"},\"k\":{\"type\":\"keyword\"},\"l\":{\"type\":\"integer\"}}}"
                        )
                    )
            )
            .build();
        TransportPutComposableIndexTemplateAction.Request request = new TransportPutComposableIndexTemplateAction.Request(
            "into-template-ds"
        );
        request.indexTemplate(template);
        assertAcked(client().execute(TransportPutComposableIndexTemplateAction.TYPE, request));

        try (
            EsqlQueryResponse response = run(
                "ROW @timestamp = TO_DATETIME(\"2026-01-15T12:34:56.789Z\"), k = \"hello\", l = 42 | INTO " + DATA_STREAM
            )
        ) {
            assertThat(getValuesList(response), equalTo(List.of(java.util.Arrays.asList(1L, 1L, 0L, null))));
        }

        refresh(DATA_STREAM);
        try (EsqlQueryResponse response = run("FROM " + DATA_STREAM + " | KEEP k, l")) {
            assertThat(getValuesList(response), equalTo(List.of(List.of("hello", 42))));
        }
    }

    /**
     * A time series destination is routed on its dimensions, which are added to the index when it is created from the mapping, so the
     * template has none. The bulk routes it from the columns of the batch.
     */
    public void testTemplateCreatesATimeSeriesDataStreamOnTheFirstWrite() throws IOException {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(TIME_SERIES_DATA_STREAM))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .template(
                Template.builder()
                    .settings(
                        Settings.builder()
                            .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                    )
                    .mappings(CompressedXContent.fromJSON("""
                        {"properties":{
                          "@timestamp":{"type":"date"},
                          "host":{"type":"keyword","time_series_dimension":true},
                          "cpu":{"type":"double","time_series_metric":"gauge"}}}"""))
            )
            .build();
        TransportPutComposableIndexTemplateAction.Request request = new TransportPutComposableIndexTemplateAction.Request(
            "into-template-tsds"
        );
        request.indexTemplate(template);
        assertAcked(client().execute(TransportPutComposableIndexTemplateAction.TYPE, request));

        try (
            EsqlQueryResponse response = run(
                "ROW @timestamp = NOW(), host = [\"a\", \"b\"], cpu = 0.5 | MV_EXPAND host | INTO " + TIME_SERIES_DATA_STREAM
            )
        ) {
            assertThat(getValuesList(response), equalTo(List.of(java.util.Arrays.asList(2L, 2L, 0L, null))));
        }

        refresh(TIME_SERIES_DATA_STREAM);
        try (EsqlQueryResponse response = run("FROM " + TIME_SERIES_DATA_STREAM + " | STATS hosts = COUNT_DISTINCT(host)")) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(2L))));
        }
    }

    /**
     * The provider that completes the settings of a time series data stream falls back to a routing path when a dimension is mapped by
     * a dynamic template, which the template does not show. The planner accepts the destination, since it only sees the template, and
     * the data stream that the first write creates is routed from the source after all, which a batch cannot do yet. So the query fails
     * when the first bulk arrives, with the error of the bulk, instead of when it is planned.
     * <p>
     * This records what happens, not what should: a check that looks at what the provider adds would refuse it up front, and this test
     * would then expect that instead.
     */
    public void testTimeSeriesTemplateThatEndsUpWithARoutingPath() throws IOException {
        ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(TIME_SERIES_ROUTING_PATH_DATA_STREAM))
            .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
            .template(
                Template.builder()
                    .settings(
                        Settings.builder()
                            .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                    )
                    .mappings(CompressedXContent.fromJSON("""
                        {
                          "dynamic_templates":[{"labels":{"path_match":"labels.*",
                            "mapping":{"type":"keyword","time_series_dimension":true}}}],
                          "properties":{
                            "@timestamp":{"type":"date"},
                            "host":{"type":"keyword","time_series_dimension":true},
                            "cpu":{"type":"double","time_series_metric":"gauge"}}}"""))
            )
            .build();
        TransportPutComposableIndexTemplateAction.Request request = new TransportPutComposableIndexTemplateAction.Request(
            "into-template-tsds-routing-path"
        );
        request.indexTemplate(template);
        assertAcked(client().execute(TransportPutComposableIndexTemplateAction.TYPE, request));

        Exception e = expectThrows(
            ElasticsearchStatusException.class,
            () -> run("ROW @timestamp = NOW(), host = \"a\", cpu = 0.5 | INTO " + TIME_SERIES_ROUTING_PATH_DATA_STREAM).close()
        );
        assertThat(e, instanceOf(ElasticsearchStatusException.class));
        assertThat(e.getMessage(), containsString("INTO [" + TIME_SERIES_ROUTING_PATH_DATA_STREAM + "] failed"));
        assertThat(e.getMessage(), containsString("routes by extracting fields from _source"));
    }
}
