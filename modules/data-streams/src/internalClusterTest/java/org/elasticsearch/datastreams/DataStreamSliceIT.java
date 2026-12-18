/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.datastreams;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverResponse;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.datastreams.GetDataStreamMappingsAction;
import org.elasticsearch.action.datastreams.GetDataStreamSettingsAction;
import org.elasticsearch.action.datastreams.MigrateToDataStreamAction;
import org.elasticsearch.action.datastreams.UpdateDataStreamMappingsAction;
import org.elasticsearch.action.datastreams.UpdateDataStreamSettingsAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchSliceMissingException;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.indices.InvalidIndexTemplateException;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Slice-enabled indices used as the backing indices of a data stream. Data streams add three things a plain slice index
 * does not have: writes are rewritten to the current write index, searches resolve to every backing index, and the
 * write path rejects custom routing unless the template opts in, which a slice write is.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 2)
public class DataStreamSliceIT extends ESIntegTestCase {

    private static final String TEMPLATE = "slice-template";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(DataStreamsPlugin.class);
    }

    /**
     * Creates a data stream template matching {@code pattern}.
     *
     * @param sliceEnabled       value of {@code index.slice.enabled} for the backing indices
     * @param allowCustomRouting whether the template sets {@code allow_custom_routing}
     */
    private static void putTemplate(String pattern, boolean sliceEnabled, boolean allowCustomRouting) throws IOException {
        putTemplate(pattern, sliceEnabled, allowCustomRouting, Settings.EMPTY);
    }

    private static void putTemplate(String pattern, boolean sliceEnabled, boolean allowCustomRouting, Settings extraSettings)
        throws IOException {
        TransportPutComposableIndexTemplateAction.Request request = new TransportPutComposableIndexTemplateAction.Request(TEMPLATE);
        request.indexTemplate(
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of(pattern))
                .template(
                    Template.builder()
                        .settings(
                            Settings.builder()
                                .put("index.number_of_shards", 2)
                                .put("index.number_of_replicas", 0)
                                .put(IndexSettings.SLICE_ENABLED.getKey(), sliceEnabled)
                                .put(extraSettings)
                        )
                        .mappings(CompressedXContent.fromJSON("""
                            { "properties": { "@timestamp": { "type": "date" }, "value": { "type": "keyword" } } }"""))
                )
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate(false, allowCustomRouting))
                .build()
        );
        assertAcked(client().execute(TransportPutComposableIndexTemplateAction.TYPE, request).actionGet());
    }

    private static void createDataStream(String name) {
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, name)
            ).actionGet()
        );
    }

    private static IndexRequest createRequest(String dataStream, String slice, String id, String value) {
        IndexRequest request = new IndexRequest(dataStream).opType(DocWriteRequest.OpType.CREATE)
            .source("{\"@timestamp\": \"2020-12-12\", \"value\": \"" + value + "\"}", XContentType.JSON)
            .routing(slice)
            .setRoutingFromSlice(true);
        if (id != null) {
            request.id(id);
        }
        return request;
    }

    private SearchRequestBuilder searchSlice(String target, String slice) {
        return searchSliceOn(slice, target);
    }

    private SearchRequestBuilder searchSliceOn(String slice, String... targets) {
        SearchRequestBuilder search = prepareSearch(targets);
        search.request().searchSlice(slice);
        return search;
    }

    private static Set<String> values(SearchResponse response) {
        Set<String> values = new HashSet<>();
        for (SearchHit hit : response.getHits().getHits()) {
            values.add((String) hit.getSourceAsMap().get("value"));
        }
        return values;
    }

    private void rollover(String dataStream) {
        RolloverResponse response = indicesAdmin().rolloverIndex(new RolloverRequest(dataStream, null)).actionGet();
        assertTrue("rollover must succeed", response.isRolledOver());
    }

    /**
     * The settings come from the template: the backing index is slice-enabled, a slice write lands in it, and a search
     * through the data stream sees only the requested slice.
     */
    public void testSliceWriteAndSearch() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");

        DocWriteResponse a = client().index(createRequest("slice-ds", "a", "1", "va")).actionGet();
        DocWriteResponse b = client().index(createRequest("slice-ds", "b", "1", "vb")).actionGet();
        assertThat(a.getResult(), equalTo(DocWriteResponse.Result.CREATED));
        assertThat(b.getResult(), equalTo(DocWriteResponse.Result.CREATED));
        assertThat("responses report the plain id", a.getId(), equalTo("1"));
        assertThat(a.getIndex(), equalTo(getDataStreamBackingIndexNames("slice-ds").get(0)));
        refresh("slice-ds");

        assertResponse(searchSlice("slice-ds", "a"), response -> {
            assertHitCount(response, 1);
            assertThat(values(response), equalTo(Set.of("va")));
            assertThat(response.getHits().getAt(0).getId(), equalTo("1"));
        });
        assertResponse(searchSlice("slice-ds", "b"), response -> assertThat(values(response), equalTo(Set.of("vb"))));
        assertResponse(searchSlice("slice-ds", "a,b"), response -> assertThat(values(response), equalTo(Set.of("va", "vb"))));
        expectThrows(SearchSliceMissingException.class, prepareSearch("slice-ds"));
        assertResponse(searchSlice("slice-ds", "unused"), response -> assertHitCount(response, 0));
    }

    /**
     * A slice write is routed with the slice, so a slice-enabled data stream must allow custom routing. A template without
     * {@code allow_custom_routing} is rejected when it is put, because it makes the backing indices' {@code _routing} not
     * required, which a slice-enabled index forbids.
     */
    public void testSliceEnabledTemplateRequiresAllowCustomRouting() {
        Exception e = expectThrows(IllegalArgumentException.class, () -> putTemplate("noroute-ds*", true, false));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("must not configure [_routing] settings when [index.slice.enabled]"));
    }

    /**
     * A slice-enabled backing index requires every write to name its slice, also when it arrives through the data stream.
     */
    public void testWriteWithoutSliceIsRejected() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");

        IndexRequest noSlice = new IndexRequest("slice-ds").opType(DocWriteRequest.OpType.CREATE)
            .source("{\"@timestamp\": \"2020-12-12\"}", XContentType.JSON);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> client().index(noSlice).actionGet());
        assertThat(e.getMessage(), containsString("[_slice] is required"));
    }

    /**
     * A bulk request mixing slices is written through the data stream; the same explicit id in two slices yields two
     * documents, and a repeated create within one slice conflicts.
     */
    public void testBulkAcrossSlices() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");

        BulkRequest bulk = new BulkRequest();
        bulk.add(createRequest("slice-ds", "a", "1", "a1"));
        bulk.add(createRequest("slice-ds", "b", "1", "b1"));
        bulk.add(createRequest("slice-ds", "a", null, "a-auto"));
        bulk.add(createRequest("slice-ds", "a", "1", "a1-again"));
        BulkResponse response = client().bulk(bulk).actionGet();

        BulkItemResponse[] items = response.getItems();
        assertThat(items[0].isFailed(), equalTo(false));
        assertThat(items[1].isFailed(), equalTo(false));
        assertThat(items[2].isFailed(), equalTo(false));
        assertThat("create of an existing (slice, id) conflicts", items[3].isFailed(), equalTo(true));
        assertThat(items[3].getFailure(), notNullValue());
        assertThat(items[3].getFailureMessage(), containsString("version conflict"));
        refresh("slice-ds");

        assertResponse(searchSlice("slice-ds", "a"), r -> assertThat(values(r), equalTo(Set.of("a1", "a-auto"))));
        assertResponse(searchSlice("slice-ds", "b"), r -> assertThat(values(r), equalTo(Set.of("b1"))));
    }

    /**
     * After a rollover the new write index inherits the slice setting from the template, and a slice search spans both
     * generations.
     */
    public void testSliceSearchSpansRollover() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");

        client().index(createRequest("slice-ds", "a", null, "gen1-a")).actionGet();
        client().index(createRequest("slice-ds", "b", null, "gen1-b")).actionGet();
        rollover("slice-ds");
        DocWriteResponse gen2 = client().index(createRequest("slice-ds", "a", null, "gen2-a")).actionGet();
        assertThat(gen2.getIndex(), equalTo(getDataStreamBackingIndexNames("slice-ds").get(1)));
        client().index(createRequest("slice-ds", "c", null, "gen2-c")).actionGet();
        refresh("slice-ds");

        assertResponse(searchSlice("slice-ds", "a"), r -> assertThat(values(r), equalTo(Set.of("gen1-a", "gen2-a"))));
        assertResponse(searchSlice("slice-ds", "b"), r -> assertThat(values(r), equalTo(Set.of("gen1-b"))));
        assertResponse(searchSlice("slice-ds", "c"), r -> assertThat(values(r), equalTo(Set.of("gen2-c"))));
        expectThrows(SearchSliceMissingException.class, prepareSearch("slice-ds"));
    }

    /**
     * Rollover keeps slices on after the template turns them off, and a slice search sees both generations.
     */
    public void testRolloverKeepsSliceEnabledWhenTemplateTurnsItOff() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");
        client().index(createRequest("slice-ds", "a", null, "gen1-a")).actionGet();

        putTemplate("slice-ds*", false, randomBoolean());
        assertThat(effectiveSliceEnabled("slice-ds"), equalTo("true"));
        rollover("slice-ds");
        DocWriteResponse gen2 = client().index(createRequest("slice-ds", "a", null, "gen2-a")).actionGet();
        refresh("slice-ds");

        List<String> backingIndices = getDataStreamBackingIndexNames("slice-ds");
        assertThat(gen2.getIndex(), equalTo(backingIndices.get(1)));
        assertThat(sliceEnabled(backingIndices.get(1)), equalTo("true"));
        assertThat("inherits routing requirement", routingRequired(backingIndices.get(1)), equalTo(routingRequired(backingIndices.get(0))));
        assertResponse(searchSlice("slice-ds", "a"), r -> assertThat(values(r), equalTo(Set.of("gen1-a", "gen2-a"))));
    }

    /**
     * Rollover keeps a plain stream plain after the template turns slices on; a new stream gets slices.
     */
    public void testRolloverKeepsSliceDisabledWhenTemplateTurnsItOn() throws Exception {
        putTemplate("slice-ds*", false, false);
        createDataStream("slice-ds");

        putTemplate("slice-ds*", true, true);
        assertThat(effectiveSliceEnabled("slice-ds"), equalTo("false"));
        rollover("slice-ds");
        IndexRequest plain = new IndexRequest("slice-ds").opType(DocWriteRequest.OpType.CREATE)
            .source("{\"@timestamp\": \"2020-12-12\", \"value\": \"gen2-plain\"}", XContentType.JSON);
        DocWriteResponse gen2 = client().index(plain).actionGet();

        List<String> backingIndices = getDataStreamBackingIndexNames("slice-ds");
        assertThat(gen2.getIndex(), equalTo(backingIndices.get(1)));
        assertThat(sliceEnabled(backingIndices.get(1)), equalTo("false"));
        assertThat("inherits routing requirement", routingRequired(backingIndices.get(1)), equalTo(routingRequired(backingIndices.get(0))));

        createDataStream("slice-ds-new");
        client().index(createRequest("slice-ds-new", "a", null, "gen1-a")).actionGet();
        assertThat(sliceEnabled(getDataStreamBackingIndexNames("slice-ds-new").get(0)), equalTo("true"));
    }

    /**
     * Settings and mapping updates use the plain stream's slice setting after its template enables slices. The mapping adds a
     * field name that only slice-enabled indices reserve, so both updates fail if either validates with the template's setting.
     */
    public void testDataStreamUpdatesUseInheritedSliceSetting() throws Exception {
        putTemplate("slice-ds*", false, false);
        createDataStream("slice-ds");
        putTemplate("slice-ds*", true, true);

        var mappingsResponse = client().execute(
            UpdateDataStreamMappingsAction.INSTANCE,
            new UpdateDataStreamMappingsAction.Request(
                CompressedXContent.fromJSON(Strings.format("""
                    { "runtime": { "%s": { "type": "keyword" } } }""", SliceIndexing.SLICE_HASH_FIELD_NAME)),
                false,
                TEST_REQUEST_TIMEOUT,
                TEST_REQUEST_TIMEOUT
            ).indices("slice-ds")
        ).actionGet().getDataStreamMappingsResponses().getFirst();
        assertTrue(mappingsResponse.dataStreamErrorMessage(), mappingsResponse.dataStreamSucceeded());

        var settingsResponse = client().execute(
            UpdateDataStreamSettingsAction.INSTANCE,
            new UpdateDataStreamSettingsAction.Request(
                Settings.builder().put("index.number_of_shards", 3).build(),
                TEST_REQUEST_TIMEOUT,
                TEST_REQUEST_TIMEOUT
            ).indices("slice-ds")
        ).actionGet().getDataStreamSettingsResponses().getFirst();
        assertTrue(settingsResponse.dataStreamErrorMessage(), settingsResponse.dataStreamSucceeded());
        assertThat(settingsResponse.effectiveSettings().get(IndexSettings.SLICE_ENABLED.getKey()), equalTo("false"));
    }

    /**
     * Rollover takes the routing requirement from a migrated write index, not from the stream's template.
     */
    public void testRolloverAfterMigrationKeepsRoutingOfWriteIndex() throws Exception {
        putTemplate("migrate-ds*", true, true);
        assertAcked(
            prepareCreate("plain-migrate-idx").setMapping("@timestamp", "type=date", "value", "type=keyword")
                .addAlias(new Alias("migrate-ds").writeIndex(true))
        );
        client().index(unroutedRequest("migrate-ds", "before")).actionGet();

        client().execute(
            MigrateToDataStreamAction.INSTANCE,
            new MigrateToDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "migrate-ds")
        ).get();
        rollover("migrate-ds");

        List<String> backingIndices = getDataStreamBackingIndexNames("migrate-ds");
        assertThat(sliceEnabled(backingIndices.get(1)), equalTo("false"));
        assertThat("inherits routing requirement", routingRequired(backingIndices.get(1)), equalTo(routingRequired(backingIndices.get(0))));
        DocWriteResponse after = client().index(unroutedRequest("migrate-ds", "after")).actionGet();
        assertThat(after.getIndex(), equalTo(backingIndices.get(1)));
    }

    /** The mapping preview includes required routing before the first rollover of a migrated stream. */
    public void testEffectiveMappingsBeforeFirstRolloverAfterMigration() throws Exception {
        putTemplate("migrate-ds*", true, true, Settings.builder().put("index.number_of_shards", 3).build());
        assertAcked(prepareCreate("plain-migrate-idx").setMapping("""
            { "_routing": { "required": true }, "properties": { "@timestamp": { "type": "date" } } }
            """).addAlias(new Alias("migrate-ds").writeIndex(true)));
        client().execute(
            MigrateToDataStreamAction.INSTANCE,
            new MigrateToDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, "migrate-ds")
        ).actionGet();

        var response = client().execute(
            GetDataStreamMappingsAction.INSTANCE,
            new GetDataStreamMappingsAction.Request(TEST_REQUEST_TIMEOUT).indices("migrate-ds")
        ).actionGet();
        var mappings = response.getDataStreamMappingsResponses().getFirst().effectiveMappings();
        assertThat(
            XContentHelper.convertToMap(mappings.uncompressed(), true, XContentType.JSON).v2().get("_routing"),
            equalTo(Map.of("required", true))
        );

        rollover("migrate-ds");
        assertTrue(routingRequired(getDataStreamBackingIndexNames("migrate-ds").get(1)));
    }

    /**
     * Mapping overrides are validated against the slice setting rollover inherits, not the template's.
     */
    public void testDataStreamMappingsAreValidatedAgainstInheritedSliceSetting() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");
        putTemplate("slice-ds*", false, false);

        var response = client().execute(
            UpdateDataStreamMappingsAction.INSTANCE,
            new UpdateDataStreamMappingsAction.Request(CompressedXContent.fromJSON("""
                { "_routing": { "required": false } }"""), false, TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).indices("slice-ds")
        ).actionGet();
        var result = response.getDataStreamMappingsResponses().get(0);
        assertThat(result.dataStreamSucceeded(), equalTo(false));
        assertThat(result.dataStreamErrorMessage(), containsString("_routing"));

        rollover("slice-ds");
        assertThat(sliceEnabled(getDataStreamBackingIndexNames("slice-ds").get(1)), equalTo("true"));
    }

    private static IndexRequest unroutedRequest(String target, String value) {
        return new IndexRequest(target).opType(DocWriteRequest.OpType.CREATE)
            .source("{\"@timestamp\": \"2020-12-12\", \"value\": \"" + value + "\"}", XContentType.JSON);
    }

    private static String sliceEnabled(String index) {
        return indicesAdmin().prepareGetSettings(TEST_REQUEST_TIMEOUT, index).get().getSetting(index, IndexSettings.SLICE_ENABLED.getKey());
    }

    private static String effectiveSliceEnabled(String dataStream) {
        return client().execute(
            GetDataStreamSettingsAction.INSTANCE,
            new GetDataStreamSettingsAction.Request(TEST_REQUEST_TIMEOUT).indices(dataStream)
        ).actionGet().getDataStreamSettingsResponses().getFirst().effectiveSettings().get(IndexSettings.SLICE_ENABLED.getKey());
    }

    private static boolean routingRequired(String index) {
        return indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, index).get().mappings().get(index).routingRequired();
    }

    /**
     * The data stream settings API only accepts a fixed set of settings, which does not include {@code index.slice.enabled}.
     */
    public void testDataStreamSettingsApiRejectsSliceEnabled() throws Exception {
        putTemplate("slice-ds*", false, true);
        createDataStream("slice-ds");

        var response = client().execute(
            UpdateDataStreamSettingsAction.INSTANCE,
            new UpdateDataStreamSettingsAction.Request(
                Settings.builder().put("index.slice.enabled", true).build(),
                TimeValue.THIRTY_SECONDS,
                TimeValue.THIRTY_SECONDS
            ).indices("slice-ds")
        ).actionGet();
        var result = response.getDataStreamSettingsResponses().get(0);
        assertThat(result.dataStreamSucceeded(), equalTo(false));
        assertThat(
            result.dataStreamErrorMessage(),
            containsString("Cannot set the following settings on a data stream: [index.slice.enabled]")
        );
    }

    /**
     * A slice search over a slice data stream and a plain index skips the plain index, which holds no slice documents; a
     * search without a slice is rejected.
     */
    public void testSliceSearchSkipsPlainIndexAlongsideDataStream() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");
        client().index(createRequest("slice-ds", "a", null, "ds-a")).actionGet();
        assertAcked(prepareCreate("plain-idx").setMapping("value", "type=keyword"));
        client().prepareIndex("plain-idx").setSource("value", "plain").get();
        refresh("slice-ds", "plain-idx");

        assertResponse(searchSliceOn("a", "slice-ds", "plain-idx"), r -> {
            assertNoFailures(r);
            assertThat(values(r), equalTo(Set.of("ds-a")));
        });
        expectThrows(SearchSliceMissingException.class, prepareSearch("slice-ds", "plain-idx"));
    }

    /**
     * A slice search can address one backing index directly; only that generation's documents match.
     */
    public void testSliceSearchOnBackingIndex() throws Exception {
        putTemplate("slice-ds*", true, true);
        createDataStream("slice-ds");
        client().index(createRequest("slice-ds", "a", null, "gen1-a")).actionGet();
        rollover("slice-ds");
        client().index(createRequest("slice-ds", "a", null, "gen2-a")).actionGet();
        refresh("slice-ds");
        List<String> backingIndices = getDataStreamBackingIndexNames("slice-ds");

        assertResponse(searchSlice(backingIndices.get(0), "a"), r -> assertThat(values(r), equalTo(Set.of("gen1-a"))));
        assertResponse(searchSlice(backingIndices.get(1), "a"), r -> assertThat(values(r), equalTo(Set.of("gen2-a"))));
    }

    /**
     * Time series data streams route on their dimensions, which conflicts with slice routing, so the combination is
     * rejected when the template is put.
     */
    public void testSliceEnabledTimeSeriesTemplateIsRejected() {
        Exception e = expectThrows(
            InvalidIndexTemplateException.class,
            () -> putTemplate(
                "tsdb-ds*",
                true,
                true,
                Settings.builder().put("index.mode", "time_series").putList("index.routing_path", "value").build()
            )
        );
        assertThat(ExceptionsHelper.stackTrace(e), containsString("[index.slice.enabled] cannot be used with [index.mode=time_series]"));
    }

    /**
     * A partitioned routing index spreads one slice over several shards, so slice indices do not support it; the
     * combination is rejected when the template is put. Other templates, index creation, resize and restore, and the rollover of a
     * stream whose stored template still has both settings, are covered by {@code MetadataIndexTemplateServiceTests},
     * {@code MetadataCreateIndexServiceTests}, {@code RestoreServiceTests}, {@code DataStreamTests} and
     * {@code MetadataRolloverServiceTests}.
     */
    public void testSliceEnabledRoutingPartitionSizeTemplateIsRejected() {
        Exception e = expectThrows(
            InvalidIndexTemplateException.class,
            () -> putTemplate("partitioned-ds*", true, true, Settings.builder().put("index.routing_partition_size", 2).build())
        );
        assertThat(
            ExceptionsHelper.stackTrace(e),
            containsString("[index.slice.enabled] is not supported together with [index.routing_partition_size=2]")
        );
    }
}
