/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.mapper;

import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthRequest;
import org.elasticsearch.action.admin.indices.mapping.get.GetMappingsResponse;
import org.elasticsearch.action.admin.indices.mapping.put.PutMappingRequest;
import org.elasticsearch.action.admin.indices.mapping.put.TransportAutoPutMappingAction;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.action.index.MappingUpdatedAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.geo.GeoPoint;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.GeoBoundingBoxQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.ingest.IngestFeatures;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.field.WriteField;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalSettingsPlugin;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.hamcrest.Matchers;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_NESTED_FIELDS_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.MapperService.INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.BBQ_DIMS_DEFAULT_THRESHOLD;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertSearchHits;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.oneOf;

public class DynamicMappingIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(InternalSettingsPlugin.class, MockTransportService.TestPlugin.class);
    }

    public void testConflictingDynamicMappings() {
        // we don't use indexRandom because the order of requests is important here
        createIndex("index");
        prepareIndex("index").setId("1").setSource("foo", 3).get();
        try {
            prepareIndex("index").setId("2").setSource("foo", "bar").get();
            fail("Indexing request should have failed!");
        } catch (DocumentParsingException e) {
            // general case, the parsing code complains that it can't parse "bar" as a "long"
            assertThat(e.getMessage(), Matchers.containsString("failed to parse field [foo] of type [long]"));
        } catch (IllegalArgumentException e) {
            // rare case: the node that processes the index request doesn't have the mappings
            // yet and sends a mapping update to the master node to map "bar" as "text". This
            // fails as it had been already mapped as a long by the previous index request.
            assertThat(e.getMessage(), Matchers.containsString("mapper [foo] cannot be changed from type [long] to [text]"));
        }
    }

    public void testDynamicStringMappingWithoutAutoTextSubfield() {
        internalCluster().ensureAtLeastNumDataNodes(1);
        ClusterState state = clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT).get().getState();
        FeatureService featureService = internalCluster().getInstance(FeatureService.class);
        assumeTrue(
            "cluster must advertise ingest.dynamic_strings.auto_keyword_setting",
            featureService.clusterHasFeature(state, IngestFeatures.DYNAMIC_STRINGS_AUTO_TEXT_SETTING)
        );

        assertAcked(
            indicesAdmin().prepareCreate("test-auto-kw-off")
                .setSettings(Settings.builder().put(IndexSettings.DYNAMIC_STRINGS_AUTO_TEXT.getKey(), false))
                .get()
        );
        prepareIndex("test-auto-kw-off").setId("1").setSource("msg", "hello").get();

        // Wait for all pending cluster state events (including the dynamic mapping update) to be
        // applied on all nodes before retrieving mappings, to avoid a race where GetMappings hits
        // a node that hasn't yet received the new mapping in its cluster state.
        clusterAdmin().health(new ClusterHealthRequest(TEST_REQUEST_TIMEOUT).waitForEvents(Priority.LANGUID)).actionGet();

        GetMappingsResponse mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test-auto-kw-off").get();
        Map<String, Object> source = mappings.mappings().get("test-auto-kw-off").sourceAsMap();
        @SuppressWarnings("unchecked")
        Map<String, Object> props = (Map<String, Object>) source.get("properties");
        @SuppressWarnings("unchecked")
        Map<String, Object> msg = (Map<String, Object>) props.get("msg");
        assertThat(msg.get("type"), equalTo("keyword"));
        assertThat(msg.containsKey("fields"), is(false));
    }

    public void testSimpleDynamicMappingsSuccessful() throws Exception {
        createIndex("index");
        client().prepareIndex("index").setId("1").setSource("a.x", 1).get();
        client().prepareIndex("index").setId("2").setSource("a.y", 2).get();

        assertBusy(() -> {
            Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "index")
                .get()
                .mappings()
                .get("index")
                .sourceAsMap();
            assertTrue(new WriteField("properties.a", () -> mappings).exists());
            assertTrue(new WriteField("properties.a.properties.x", () -> mappings).exists());
        });
    }

    public void testConflictingDynamicMappingsBulk() {
        // we don't use indexRandom because the order of requests is important here
        createIndex("index");
        prepareIndex("index").setId("1").setSource("foo", 3).get();
        BulkResponse bulkResponse = client().prepareBulk().add(prepareIndex("index").setId("1").setSource("foo", 3)).get();
        assertFalse(bulkResponse.hasFailures());
        bulkResponse = client().prepareBulk().add(prepareIndex("index").setId("2").setSource("foo", "bar")).get();
        assertTrue(bulkResponse.hasFailures());
    }

    public void testArrayWithDifferentTypes() {
        createIndex("index");
        BulkResponse bulkResponse = client().prepareBulk()
            .add(client().prepareIndex("index").setId("1").setSource("foo", List.of(42, "bar")))
            .get();

        assertTrue(bulkResponse.hasFailures());
        assertThat(
            bulkResponse.getItems()[0].getFailure().getCause().getMessage(),
            containsString("failed to parse field [foo] of type [long]")
        );
    }

    public void testArraysCountAsOneTowardsFieldLimit() {
        createIndex("index", Settings.builder().put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 2).build());
        BulkResponse bulkResponse = client().prepareBulk()
            .add(client().prepareIndex("index").setId("1").setSource("field1", List.of(1, 2), "field2", 1))
            .get();

        assertFalse(bulkResponse.hasFailures());
    }

    public void testConcurrentDynamicUpdates() throws Throwable {
        int numberOfFieldsToCreate = 32;
        indexConcurrently(numberOfFieldsToCreate, Settings.builder(), properties -> {
            assertThat(properties, aMapWithSize(numberOfFieldsToCreate));
            for (int i = 0; i < numberOfFieldsToCreate; i++) {
                assertThat(properties, hasKey("field" + i));
            }
        });
    }

    public void testConcurrentDynamicIgnoreBeyondLimitUpdates() throws Throwable {
        int numberOfFieldsToCreate = 32;
        indexConcurrently(
            numberOfFieldsToCreate,
            Settings.builder()
                .put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), numberOfFieldsToCreate)
                .put(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true),
            // every field is a multi-field (text + keyword)
            properties -> assertThat(properties, aMapWithSize(16))
        );
        assertResponse(
            prepareSearch("index").setQuery(new MatchAllQueryBuilder()).setSize(numberOfFieldsToCreate).addFetchField("*"),
            response -> {
                long ignoredFields = Arrays.stream(response.getHits().getHits()).filter(hit -> hit.field("_ignored") != null).count();
                assertEquals(16, ignoredFields);
            }
        );
    }

    private void indexConcurrently(int numberOfFieldsToCreate, Settings.Builder settings, Consumer<Map<String, Object>> assertProperties)
        throws Throwable {
        indicesAdmin().prepareCreate("index").setSettings(settings).get();
        ensureGreen("index");
        final AtomicReference<Throwable> error = new AtomicReference<>();
        startInParallel(numberOfFieldsToCreate, i -> {
            final String id = Integer.toString(i);
            try {
                assertEquals(
                    DocWriteResponse.Result.CREATED,
                    prepareIndex("index").setId(id).setSource("field" + id, "bar").get().getResult()
                );
            } catch (Exception e) {
                error.compareAndSet(null, e);
            }
        });
        if (error.get() != null) {
            throw error.get();
        }
        client().admin().indices().prepareRefresh("index").get();
        for (int i = 0; i < numberOfFieldsToCreate; ++i) {
            assertTrue(client().prepareGet("index", Integer.toString(i)).get().isExists());
        }
        assertBusy(() -> {
            GetMappingsResponse mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "index").get();
            MappingMetadata indexMappings = mappings.getMappings().get("index");
            assertNotNull(indexMappings);
            Map<String, Object> typeMappingsMap = indexMappings.getSourceAsMap();
            @SuppressWarnings("unchecked")
            Map<String, Object> properties = (Map<String, Object>) typeMappingsMap.get("properties");
            assertProperties.accept(properties);
        });
    }

    public void testConcurrentDynamicMappingsWithConflictingType() throws Throwable {
        int numberOfDocsToCreate = 16;
        indicesAdmin().prepareCreate("index").setSettings(Settings.builder()).get();
        ensureGreen("index");
        final AtomicReference<Throwable> error = new AtomicReference<>();
        startInParallel(numberOfDocsToCreate, i -> {
            try {
                assertEquals(
                    DocWriteResponse.Result.CREATED,
                    prepareIndex("index").setId(Integer.toString(i)).setSource("field" + i, 0, "field" + (i + 1), 0.1).get().getResult()
                );
            } catch (Exception e) {
                error.compareAndSet(null, e);
            }
        });
        if (error.get() != null) {
            throw error.get();
        }
        client().admin().indices().prepareRefresh("index").get();
        for (int i = 0; i < numberOfDocsToCreate; ++i) {
            assertTrue(client().prepareGet("index", Integer.toString(i)).get().isExists());
        }
        assertBusy(() -> {
            Map<String, Object> index = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "index")
                .get()
                .getMappings()
                .get("index")
                .getSourceAsMap();
            for (int i = 0, j = 1; i < numberOfDocsToCreate; i++, j++) {
                assertThat(new WriteField("properties.field" + i + ".type", () -> index).get(null), is(oneOf("long", "float")));
                assertThat(new WriteField("properties.field" + j + ".type", () -> index).get(null), is(oneOf("long", "float")));
            }
        });
    }

    public void testPreflightCheckAvoidsMaster() throws InterruptedException, IOException {
        // can't use INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING nor INDEX_MAPPING_DEPTH_LIMIT_SETTING as a check here, as that is already
        // checked at parse time, see testTotalFieldsLimitForDynamicMappingsUpdateCheckedAtDocumentParseTime
        createIndex("index", Settings.builder().put(INDEX_MAPPING_NESTED_FIELDS_LIMIT_SETTING.getKey(), 2).build());
        ensureGreen("index");
        indicesAdmin().preparePutMapping("index")
            .setSource(
                Strings.toString(
                    XContentFactory.jsonBuilder()
                        .startObject()
                        .startArray("dynamic_templates")
                        .startObject()
                        .startObject("test")
                        .field("match", "nested*")
                        .startObject("mapping")
                        .field("type", "nested")
                        .endObject()
                        .endObject()
                        .endObject()
                        .endArray()
                        .endObject()
                )
            )
            .get();
        prepareIndex("index").setId("1").setSource("nested1", Map.of("foo", "bar"), "nested2", Map.of("foo", "bar")).get();

        final CountDownLatch masterBlockedLatch = new CountDownLatch(1);
        final CountDownLatch indexingCompletedLatch = new CountDownLatch(1);

        internalCluster().getInstance(ClusterService.class, internalCluster().getMasterName())
            .submitUnbatchedStateUpdateTask("block-state-updates", new ClusterStateUpdateTask() {
                @Override
                public ClusterState execute(ClusterState currentState) throws Exception {
                    masterBlockedLatch.countDown();
                    indexingCompletedLatch.await();
                    return currentState;
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e);
                }
            });

        masterBlockedLatch.await();
        try {
            assertThat(
                expectThrows(MapperParsingException.class, prepareIndex("index").setId("2").setSource("nested3", Map.of("foo", "bar")))
                    .getMessage(),
                Matchers.containsString("Limit of nested fields [2] has been exceeded")
            );
        } finally {
            indexingCompletedLatch.countDown();
        }
    }

    public void testTotalFieldsLimitForDynamicMappingsUpdateCheckedAtDocumentParseTime() throws InterruptedException {
        createIndex("index", Settings.builder().put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 2).build());
        ensureGreen("index");
        prepareIndex("index").setId("1").setSource("field1", "value1").get();

        final CountDownLatch masterBlockedLatch = new CountDownLatch(1);
        final CountDownLatch indexingCompletedLatch = new CountDownLatch(1);

        internalCluster().getInstance(ClusterService.class, internalCluster().getMasterName())
            .submitUnbatchedStateUpdateTask("block-state-updates", new ClusterStateUpdateTask() {
                @Override
                public ClusterState execute(ClusterState currentState) throws Exception {
                    masterBlockedLatch.countDown();
                    indexingCompletedLatch.await();
                    return currentState;
                }

                @Override
                public void onFailure(Exception e) {
                    fail(e);
                }
            });

        masterBlockedLatch.await();
        try {
            Exception e = expectThrows(DocumentParsingException.class, prepareIndex("index").setId("2").setSource("field2", "value2"));
            assertThat(e.getMessage(), Matchers.containsString("failed to parse"));
            assertThat(e.getCause(), instanceOf(IllegalArgumentException.class));
            assertThat(e.getCause().getMessage(), Matchers.containsString("Limit of total fields [2] has been exceeded"));
        } finally {
            indexingCompletedLatch.countDown();
        }
    }

    public void testIgnoreDynamicBeyondLimitSingleMultiField() {
        indexIgnoreDynamicBeyond(1, orderedMap("field1", "text"), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("_ignored")));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("field1")));
        });
    }

    public void testIgnoreDynamicBeyondLimitMultiField() {
        indexIgnoreDynamicBeyond(2, orderedMap("field1", 1, "field2", "text"), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("field1", "_ignored")));
            assertThat(fields.get("field1").getValues(), equalTo(List.of(1L)));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("field2")));
        });
    }

    public void testIgnoreDynamicArrayField() {
        indexIgnoreDynamicBeyond(1, orderedMap("field1", 1, "field2", List.of(1, 2)), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("field1", "_ignored")));
            assertThat(fields.get("field1").getValues(), equalTo(List.of(1L)));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("field2")));
        });
    }

    public void testIgnoreDynamicBeyondLimitObjectField() {
        indexIgnoreDynamicBeyond(3, orderedMap("a.b", 1, "a.c", 2, "a.d", 3), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("a.b", "a.c", "_ignored")));
            assertThat(fields.get("a.b").getValues(), equalTo(List.of(1L)));
            assertThat(fields.get("a.c").getValues(), equalTo(List.of(2L)));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("a.d")));
        });
    }

    public void testIgnoreDynamicBeyondLimitObjectField2() {
        indexIgnoreDynamicBeyond(3, orderedMap("a.b", 1, "a.c", 2, "b.a", 3), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("a.b", "a.c", "_ignored")));
            assertThat(fields.get("a.b").getValues(), equalTo(List.of(1L)));
            assertThat(fields.get("a.c").getValues(), equalTo(List.of(2L)));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("b")));
        });
    }

    public void testIgnoreDynamicBeyondLimitDottedObjectMultiField() {
        indexIgnoreDynamicBeyond(4, orderedMap("a.b", "foo", "a.c", 2, "a.d", 3), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("a.b", "a.b.keyword", "a.c", "_ignored")));
            assertThat(fields.get("a.b").getValues(), equalTo(List.of("foo")));
            assertThat(fields.get("a.b.keyword").getValues(), equalTo(List.of("foo")));
            assertThat(fields.get("a.c").getValues(), equalTo(List.of(2L)));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("a.d")));
        });
    }

    public void testIgnoreDynamicBeyondLimitObjectMultiField() {
        indexIgnoreDynamicBeyond(5, orderedMap("a", orderedMap("b", "foo", "c", "bar", "d", 3)), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("a.b", "a.b.keyword", "a.c", "a.c.keyword", "_ignored")));
            assertThat(fields.get("a.b").getValues(), equalTo(List.of("foo")));
            assertThat(fields.get("a.b.keyword").getValues(), equalTo(List.of("foo")));
            assertThat(fields.get("a.c").getValues(), equalTo(List.of("bar")));
            assertThat(fields.get("a.c.keyword").getValues(), equalTo(List.of("bar")));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("a.d")));
        });
    }

    public void testIgnoreDynamicBeyondLimitObjectArrayField() {
        indexIgnoreDynamicBeyond(2, orderedMap("a", orderedMap("b", 1, "c", List.of(2, 3, 4))), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("a.b", "_ignored")));
            assertThat(fields.get("a.b").getValues(), Matchers.contains(1L));
            assertThat(fields.get("_ignored").getValues(), Matchers.contains("a.c"));
        });
    }

    public void testIgnoreDynamicBeyondLimitRuntimeFields() {
        indexIgnoreDynamicBeyond(1, orderedMap("field1", 1, "field2", List.of(1, 2)), Map.of("dynamic", "runtime"), fields -> {
            assertThat(fields.keySet(), equalTo(Set.of("field1", "_ignored")));
            assertThat(fields.get("field1").getValues(), equalTo(List.of(1L)));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("field2")));
        });
    }

    public void testFieldLimitRuntimeAndDynamic() throws Exception {
        assertAcked(
            indicesAdmin().prepareCreate("test")
                .setSettings(
                    Settings.builder()
                        .put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 5)
                        .put(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true)
                )
                .setMapping("""
                    {
                      "dynamic": "runtime",
                      "properties": {
                        "runtime": {
                          "type": "object"
                        },
                        "mapped_obj": {
                          "type": "object",
                          "dynamic": "true"
                        }
                      }
                    }""")
                .get()
        );

        client().index(
            new IndexRequest("test").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .source(orderedMap("dynamic.keyword", "foo", "mapped_obj.number", 1, "mapped_obj.string", "foo"))
        ).get();

        assertResponse(prepareSearch("test").setQuery(new MatchAllQueryBuilder()).addFetchField("*"), r -> {
            var fields = r.getHits().getHits()[0].getFields();
            assertThat(fields.keySet(), equalTo(Set.of("dynamic.keyword", "mapped_obj.number", "_ignored")));
            assertThat(fields.get("dynamic.keyword").getValues(), equalTo(List.of("foo")));
            assertThat(fields.get("mapped_obj.number").getValues(), equalTo(List.of(1L)));
            assertThat(fields.get("_ignored").getValues(), equalTo(List.of("mapped_obj.string")));
        });
    }

    private LinkedHashMap<String, Object> orderedMap(Object... entries) {
        var map = new LinkedHashMap<String, Object>();
        for (int i = 0; i < entries.length; i += 2) {
            map.put((String) entries[i], entries[i + 1]);
        }
        return map;
    }

    private void indexIgnoreDynamicBeyond(int fieldLimit, Map<String, Object> source, Consumer<Map<String, DocumentField>> fieldsConsumer) {
        indexIgnoreDynamicBeyond(fieldLimit, source, Map.of(), fieldsConsumer);
    }

    private void indexIgnoreDynamicBeyond(
        int fieldLimit,
        Map<String, Object> source,
        Map<String, Object> mapping,
        Consumer<Map<String, DocumentField>> fieldsConsumer
    ) {
        client().admin()
            .indices()
            .prepareCreate("index")
            .setSettings(
                Settings.builder()
                    .put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), fieldLimit)
                    .put(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true)
                    .build()
            )
            .setMapping(mapping)
            .get();
        ensureGreen("index");
        client().prepareIndex("index").setId("1").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).setSource(source).get();
        assertResponse(
            prepareSearch("index").setQuery(new MatchAllQueryBuilder()).addFetchField("*"),
            r -> fieldsConsumer.accept(r.getHits().getHits()[0].getFields())
        );
    }

    public void testTotalFieldsLimitWithRuntimeFields() {
        Settings indexSettings = Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 4)
            .build();

        String mapping = """
                {
                  "dynamic":"runtime",
                  "runtime": {
                    "my_object.rfield1": {
                       "type": "keyword"
                    },
                    "rfield2": {
                      "type": "keyword"
                    }
                  },
                  "properties": {
                    "field3" : {
                      "type": "keyword"
                    }
                  }
                }
            """;

        indicesAdmin().prepareCreate("index1").setSettings(indexSettings).setMapping(mapping).get();
        ensureGreen("index1");

        {
            // introduction of a new object with 2 new sub-fields fails
            Exception exc = expectThrows(
                DocumentParsingException.class,
                prepareIndex("index1").setId("1")
                    .setSource("field3", "value3", "my_object2", Map.of("new_field1", "value1", "new_field2", "value2"))
            );
            assertThat(exc.getMessage(), Matchers.containsString("failed to parse"));
            assertThat(exc.getCause(), instanceOf(IllegalArgumentException.class));
            assertThat(exc.getCause().getMessage(), Matchers.containsString("Limit of total fields [4] has been exceeded"));
        }

        {
            // introduction of a new single field succeeds
            prepareIndex("index1").setId("2").setSource("field3", "value3", "new_field4", 100).get();
        }

        {
            // remove 2 runtime field mappings
            assertAcked(indicesAdmin().preparePutMapping("index1").setSource("""
                    {
                      "runtime": {
                        "my_object.rfield1": null,
                        "rfield2" : null
                      }
                    }
                """));

            // introduction of a new object with 2 new sub-fields succeeds
            prepareIndex("index1").setId("1")
                .setSource("field3", "value3", "my_object2", Map.of("new_field1", "value1", "new_field2", "value2"));
        }
    }

    public void testMappingVersionAfterDynamicMappingUpdate() throws Exception {
        createIndex("test");
        final ClusterService clusterService = internalCluster().clusterService();
        final long previousVersion = clusterService.state().metadata().getProject().index("test").getMappingVersion();
        prepareIndex("test").setId("1").setSource("field", "text").get();
        assertBusy(
            () -> assertThat(clusterService.state().metadata().getProject().index("test").getMappingVersion(), equalTo(1 + previousVersion))
        );
    }

    /**
     * Every document of the bulk request adds a field. The first one sends its own mapping update and the second one sends the
     * updates of all the documents that follow it, so that the mappings are only updated twice.
     */
    public void testBulkRequestCombinesDynamicMappingUpdates() throws Exception {
        createIndex("test", indexSettings(1, 0).put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build());
        final ClusterService clusterService = internalCluster().clusterService();
        final long previousVersion = clusterService.state().metadata().getProject().index("test").getMappingVersion();
        int numDocs = between(3, 100);
        BulkRequest bulkRequest = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(new IndexRequest("test").id(Integer.toString(i)).source("field_" + i, i));
        }
        BulkResponse bulkResponse = client().bulk(bulkRequest).actionGet();
        assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
        assertBusy(
            () -> assertThat(clusterService.state().metadata().getProject().index("test").getMappingVersion(), equalTo(2 + previousVersion))
        );
        assertBusy(() -> {
            Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test")
                .get()
                .mappings()
                .get("test")
                .sourceAsMap();
            @SuppressWarnings("unchecked")
            Map<String, Object> properties = (Map<String, Object>) mappings.get("properties");
            for (int i = 0; i < numDocs; i++) {
                assertThat(properties, hasKey("field_" + i));
            }
        });
        assertHitCount(prepareSearch("test"), numDocs);
    }

    /**
     * The setting is updated on an existing index and applies to the bulk requests that follow.
     */
    public void testCombineDynamicMappingUpdatesSettingIsDynamic() throws Exception {
        createIndex("test", 1, 0);
        final ClusterService clusterService = internalCluster().clusterService();
        int numDocs = between(3, 20);
        int round = 0;
        for (boolean enabled : new boolean[] { false, true, false }) {
            updateIndexSettings(
                Settings.builder().put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), enabled),
                "test"
            );
            long previousVersion = clusterService.state().metadata().getProject().index("test").getMappingVersion();
            BulkRequest bulkRequest = new BulkRequest();
            for (int i = 0; i < numDocs; i++) {
                bulkRequest.add(new IndexRequest("test").source("field_" + round + "_" + i, i));
            }
            BulkResponse bulkResponse = client().bulk(bulkRequest).actionGet();
            assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            final long expectedVersion = previousVersion + (enabled ? 2 : numDocs);
            assertBusy(
                () -> assertThat(clusterService.state().metadata().getProject().index("test").getMappingVersion(), equalTo(expectedVersion))
            );
            round++;
        }
    }

    /**
     * A bulk request must leave the same mappings and return the same result for each of its operations as when the operations
     * are sent one request at a time, which never combines their mapping updates.
     */
    public void testBulkRequestSameOutcomeAsSeparateRequests() throws Exception {
        int numReplicas = between(0, cluster().numDataNodes() - 1);
        createIndex(
            "combined",
            indexSettings(1, numReplicas).put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        createIndex("separate", 1, numReplicas);
        ensureGreen("combined", "separate");
        int numOperations = between(2, 60);
        int numFields = between(1, 15);
        BulkRequest combined = new BulkRequest();
        List<BulkItemResponse> separate = new ArrayList<>();
        for (int i = 0; i < numOperations; i++) {
            String id = Integer.toString(rarely() ? between(0, i) : i);
            String field = "field_" + between(0, numFields - 1);
            Object value = randomFrom(1, 1.5, "text", true, "2024-01-01", Map.of("sub_" + between(0, 2), randomFrom(1, "text")));
            for (String index : List.of("combined", "separate")) {
                DocWriteRequest<?> operation = switch (i % 10) {
                    case 0 -> new DeleteRequest(index, id);
                    case 1, 2 -> new UpdateRequest(index, id).doc(field, value).docAsUpsert(true);
                    default -> new IndexRequest(index).id(id).source(field, value, "other_" + field, i);
                };
                if (index.equals("combined")) {
                    combined.add(operation);
                } else {
                    separate.add(client().bulk(new BulkRequest().add(operation)).actionGet().getItems()[0]);
                }
            }
        }
        BulkItemResponse[] combinedResponses = client().bulk(combined).actionGet().getItems();
        for (int i = 0; i < numOperations; i++) {
            String operation = "operation [" + i + "]";
            assertThat(operation, combinedResponses[i].isFailed(), equalTo(separate.get(i).isFailed()));
            if (separate.get(i).isFailed() == false) {
                assertThat(operation, combinedResponses[i].getResponse().getResult(), equalTo(separate.get(i).getResponse().getResult()));
            }
        }
        assertBusy(() -> {
            Map<String, MappingMetadata> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "combined", "separate")
                .get()
                .mappings();
            assertThat(mappings.get("combined").sourceAsMap(), equalTo(mappings.get("separate").sourceAsMap()));
        });
        refresh("combined", "separate");
        assertResponse(
            prepareSearch("separate"),
            response -> assertHitCount(prepareSearch("combined"), response.getHits().getTotalHits().value())
        );
    }

    /**
     * Bulk requests that add the same fields and fields of their own run at the same time, on an index that may ignore the fields
     * beyond its total fields limit. Every document is indexed and the mappings never go over the limit.
     */
    public void testConcurrentBulkRequestsWithDynamicMappingUpdates() throws Exception {
        int numRequests = between(2, 8);
        int numDocs = between(5, 40);
        boolean limited = randomBoolean();
        int limit = between(10, numRequests * numDocs);
        Settings.Builder settings = indexSettings(between(1, 3), between(0, cluster().numDataNodes() - 1)).put(
            MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(),
            true
        );
        if (limited) {
            settings.put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), limit)
                .put(INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey(), true);
        } else {
            settings.put(INDEX_MAPPING_TOTAL_FIELDS_LIMIT_SETTING.getKey(), 10_000);
        }
        indicesAdmin().prepareCreate("index").setSettings(settings).get();
        ensureGreen("index");
        final AtomicReference<Throwable> error = new AtomicReference<>();
        startInParallel(numRequests, request -> {
            try {
                BulkRequest bulkRequest = new BulkRequest();
                for (int i = 0; i < numDocs; i++) {
                    bulkRequest.add(
                        new IndexRequest("index").id(request + "_" + i).source("shared_" + i, i, "request_" + request + "_" + i, i)
                    );
                }
                BulkResponse bulkResponse = client().bulk(bulkRequest).actionGet();
                assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            } catch (Throwable e) {
                error.compareAndSet(null, e);
            }
        });
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        assertBusy(() -> {
            Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "index")
                .get()
                .mappings()
                .get("index")
                .sourceAsMap();
            @SuppressWarnings("unchecked")
            Map<String, Object> properties = (Map<String, Object>) mappings.get("properties");
            if (limited) {
                assertThat(properties.size(), lessThanOrEqualTo(limit));
            } else {
                assertThat(properties, aMapWithSize(numDocs + numRequests * numDocs));
            }
        });
        refresh("index");
        assertHitCount(prepareSearch("index"), numRequests * numDocs);
    }

    /**
     * Concurrent bulk requests add metrics and dimensions to a time series index, as the first documents sent to a new backing
     * index of a metrics data stream do. The requests share metrics and dimensions, so their mapping updates overlap.
     */
    public void testBulkRequestsCombineDynamicMappingUpdatesOfTimeSeriesIndex() throws Exception {
        Settings settings = indexSettings(1, 0).put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true)
            .put(IndexSettings.MODE.getKey(), "time_series")
            .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("host", "attributes.*"))
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2024-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2024-01-02T00:00:00Z")
            .build();
        assertAcked(indicesAdmin().prepareCreate("test").setSettings(settings).setMapping("""
            {
              "dynamic_templates": [
                { "ip": { "path_match": "attributes.ip_*", "mapping": { "type": "ip" } } },
                { "counter": { "path_match": "metrics.*_total", "mapping": { "type": "double", "time_series_metric": "counter" } } },
                { "gauge": { "path_match": "metrics.*", "mapping": { "type": "double", "time_series_metric": "gauge" } } }
              ],
              "properties": {
                "@timestamp": { "type": "date" },
                "host": { "type": "keyword", "time_series_dimension": true },
                "attributes": { "type": "passthrough", "priority": 1, "time_series_dimension": true },
                "metrics": { "type": "object", "subobjects": false }
              }
            }"""));
        final ClusterService clusterService = internalCluster().clusterService();
        final long previousVersion = clusterService.state().metadata().getProject().index("test").getMappingVersion();
        int numRequests = between(1, 5);
        int numDocs = between(3, 100);
        int numMetrics = between(1, numDocs);
        int numAttributes = between(1, 10);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        startInParallel(numRequests, request -> {
            try {
                BulkRequest bulkRequest = new BulkRequest();
                for (int i = 0; i < numDocs; i++) {
                    int metric = randomIntBetween(0, numMetrics - 1);
                    Map<String, Object> attributes = new HashMap<>();
                    for (int a = 0; a < between(1, 3); a++) {
                        int attribute = randomIntBetween(0, numAttributes - 1);
                        switch (attribute % 3) {
                            case 0 -> attributes.put("keyword_" + attribute, "value-" + i);
                            case 1 -> attributes.put("ip_" + attribute, "10.0." + request + "." + i);
                            case 2 -> attributes.put("long_" + attribute, i);
                            default -> throw new AssertionError();
                        }
                    }
                    bulkRequest.add(
                        new IndexRequest("test").opType(DocWriteRequest.OpType.CREATE)
                            .source(
                                "@timestamp",
                                "2024-01-01T00:00:" + (i % 60 < 10 ? "0" : "") + (i % 60) + "Z",
                                "host",
                                "host-" + request + "-" + i,
                                "attributes",
                                attributes,
                                "metrics",
                                Map.of("metric." + metric + (metric % 2 == 0 ? "_total" : ""), i)
                            )
                    );
                }
                BulkResponse bulkResponse = client().bulk(bulkRequest).actionGet();
                assertFalse(bulkResponse.buildFailureMessage(), bulkResponse.hasFailures());
            } catch (Throwable e) {
                error.compareAndSet(null, e);
            }
        });
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        if (numRequests == 1) {
            // the update of the first document, then the combined update of all the others
            assertThat(
                clusterService.state().metadata().getProject().index("test").getMappingVersion(),
                lessThanOrEqualTo(2 + previousVersion)
            );
        }
        refresh("test");
        assertHitCount(prepareSearch("test"), numRequests * numDocs);

        assertBusy(() -> {
            Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test")
                .get()
                .mappings()
                .get("test")
                .sourceAsMap();
            @SuppressWarnings("unchecked")
            Map<String, Object> properties = (Map<String, Object>) mappings.get("properties");
            @SuppressWarnings("unchecked")
            Map<String, Map<String, Object>> attributes = (Map<String, Map<String, Object>>) ((Map<String, Object>) properties.get(
                "attributes"
            )).get("properties");
            for (Map.Entry<String, Map<String, Object>> attribute : attributes.entrySet()) {
                String expectedType = switch (attribute.getKey().substring(0, attribute.getKey().indexOf('_'))) {
                    case "keyword" -> "keyword";
                    case "ip" -> "ip";
                    case "long" -> "long";
                    default -> throw new AssertionError(attribute.getKey());
                };
                assertThat(attribute.getKey(), attribute.getValue().get("type"), equalTo(expectedType));
            }
            @SuppressWarnings("unchecked")
            Map<String, Map<String, Object>> metrics = (Map<String, Map<String, Object>>) ((Map<String, Object>) properties.get("metrics"))
                .get("properties");
            for (Map.Entry<String, Map<String, Object>> metric : metrics.entrySet()) {
                assertThat(metric.getKey(), metric.getValue().get("type"), equalTo("double"));
                assertThat(
                    metric.getKey(),
                    metric.getValue().get("time_series_metric"),
                    equalTo(metric.getKey().endsWith("_total") ? "counter" : "gauge")
                );
            }
            // every attribute and metric of every document is mapped
            assertResponse(prepareSearch("test").setSize(numRequests * numDocs), response -> {
                for (SearchHit hit : response.getHits()) {
                    Map<String, Object> source = hit.getSourceAsMap();
                    @SuppressWarnings("unchecked")
                    Map<String, Object> attributeSource = (Map<String, Object>) source.get("attributes");
                    for (String attribute : attributeSource.keySet()) {
                        assertThat(attributes, hasKey(attribute));
                    }
                    @SuppressWarnings("unchecked")
                    Map<String, Object> metricSource = (Map<String, Object>) source.get("metrics");
                    for (String metric : metricSource.keySet()) {
                        assertThat(metrics, hasKey(metric));
                    }
                }
            });
            FieldCapabilitiesResponse fieldCaps = client().prepareFieldCaps("test").setFields("attributes.*", "metrics.*").get();
            for (String attribute : attributes.keySet()) {
                for (FieldCapabilities caps : fieldCaps.getField("attributes." + attribute).values()) {
                    assertTrue(attribute, caps.isDimension());
                }
            }
            for (String metric : metrics.keySet()) {
                for (FieldCapabilities caps : fieldCaps.getField("metrics." + metric).values()) {
                    assertThat(metric, caps.getMetricType(), notNullValue());
                }
            }
        });
    }

    public void testBulkRequestWithDynamicTemplates() throws Exception {
        final XContentBuilder mappings = XContentFactory.jsonBuilder();
        mappings.startObject();
        {
            mappings.startArray("dynamic_templates");
            {
                mappings.startObject();
                mappings.startObject("location");
                {
                    if (randomBoolean()) {
                        mappings.field("match", "location");
                    }
                    if (randomBoolean()) {
                        mappings.field("match_mapping_type", "string");
                    }
                    mappings.startObject("mapping");
                    {
                        mappings.field("type", "geo_point");
                    }
                    mappings.endObject();
                }
                mappings.endObject();
                mappings.endObject();
            }
            mappings.endArray();
        }
        mappings.endObject();
        assertAcked(indicesAdmin().prepareCreate("test").setMapping(mappings));
        List<IndexRequest> requests = new ArrayList<>();
        requests.add(
            new IndexRequest("test").id("1").source("location", "41.12,-71.34").setDynamicTemplates(Map.of("location", "location"))
        );
        requests.add(
            new IndexRequest("test").id("2")
                .source(
                    XContentFactory.jsonBuilder()
                        .startObject()
                        .startObject("location")
                        .field("lat", 41.12)
                        .field("lon", -71.34)
                        .endObject()
                        .endObject()
                )
                .setDynamicTemplates(Map.of("location", "location"))
        );
        requests.add(
            new IndexRequest("test").id("3")
                .source("address.location", "41.12,-71.34")
                .setDynamicTemplates(Map.of("address.location", "location"))
        );
        requests.add(
            new IndexRequest("test").id("4")
                .source("location", new double[] { -71.34, 41.12 })
                .setDynamicTemplates(Map.of("location", "location"))
        );
        requests.add(new IndexRequest("test").id("5").source("array_of_numbers", new double[] { -71.34, 41.12 }));

        Randomness.shuffle(requests);
        BulkRequest bulkRequest = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        requests.forEach(bulkRequest::add);
        final BulkResponse bulkResponse = client().bulk(bulkRequest).actionGet();
        assertFalse(bulkResponse.hasFailures());

        assertSearchHits(
            prepareSearch("test").setQuery(
                new GeoBoundingBoxQueryBuilder("location").setCorners(new GeoPoint(42, -72), new GeoPoint(40, -74))
            ),
            "1",
            "2",
            "4"
        );
        assertSearchHits(
            prepareSearch("test").setQuery(
                new GeoBoundingBoxQueryBuilder("address.location").setCorners(new GeoPoint(42, -72), new GeoPoint(40, -74))
            ),
            "3"
        );
    }

    public void testBulkRequestWithNotFoundDynamicTemplate() throws Exception {
        assertAcked(indicesAdmin().prepareCreate("test"));
        final XContentBuilder mappings = XContentFactory.jsonBuilder();
        mappings.startObject();
        {
            mappings.startArray("dynamic_templates");
            {
                if (randomBoolean()) {
                    mappings.startObject();
                    mappings.startObject("location");
                    {
                        if (randomBoolean()) {
                            mappings.field("match", "location");
                        }
                        if (randomBoolean()) {
                            mappings.field("match_mapping_type", "string");
                        }
                        mappings.startObject("mapping");
                        {
                            mappings.field("type", "geo_point");
                        }
                        mappings.endObject();
                    }
                    mappings.endObject();
                    mappings.endObject();
                }
            }
            mappings.endArray();
        }
        mappings.endObject();

        BulkRequest bulkRequest = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulkRequest.add(
            new IndexRequest("test").id("1")
                .source(XContentFactory.jsonBuilder().startObject().field("my_location", "41.12,-71.34").endObject())
                .setDynamicTemplates(Map.of("my_location", "foo_bar")),
            new IndexRequest("test").id("2")
                .source(XContentFactory.jsonBuilder().startObject().field("address.location", "41.12,-71.34").endObject())
                .setDynamicTemplates(Map.of("address.location", "bar_foo"))
        );
        final BulkResponse bulkItemResponses = client().bulk(bulkRequest).actionGet();
        assertTrue(bulkItemResponses.hasFailures());
        assertThat(bulkItemResponses.getItems()[0].getFailure().getCause(), instanceOf(DocumentParsingException.class));
        assertThat(
            bulkItemResponses.getItems()[0].getFailureMessage(),
            containsString("Can't find dynamic template for dynamic template name [foo_bar] of field [my_location]")
        );
        assertThat(bulkItemResponses.getItems()[1].getFailure().getCause(), instanceOf(DocumentParsingException.class));
        assertThat(
            bulkItemResponses.getItems()[1].getFailureMessage(),
            containsString("[1:21] Can't find dynamic template for dynamic template name [bar_foo] of field [address.location]")
        );
    }

    public void testDynamicRuntimeNoConflicts() {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {"_doc":{"dynamic":"runtime"}}""").get());

        List<IndexRequest> docs = new ArrayList<>();
        // the root is mapped dynamic:runtime hence there are no type conflicts
        docs.add(new IndexRequest("test").source("one.two.three", new int[] { 1, 2, 3 }));
        docs.add(new IndexRequest("test").source("one.two", 3.5));
        docs.add(new IndexRequest("test").source("one", "one"));
        docs.add(new IndexRequest("test").source("""
            {"one":{"two": { "three": "three"}}}""", XContentType.JSON));
        Collections.shuffle(docs, random());
        BulkRequest bulkRequest = new BulkRequest();
        for (IndexRequest doc : docs) {
            bulkRequest.add(doc);
        }
        bulkRequest.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        BulkResponse bulkItemResponses = client().bulk(bulkRequest).actionGet();
        assertFalse(bulkItemResponses.buildFailureMessage(), bulkItemResponses.hasFailures());

        assertHitCount(
            1,
            prepareSearch("test").setQuery(new MatchQueryBuilder("one", "one")),
            prepareSearch("test").setQuery(new MatchQueryBuilder("one.two", 3.5)),
            prepareSearch("test").setQuery(new MatchQueryBuilder("one.two.three", "1"))
        );
    }

    public void testDynamicRuntimeObjectFields() {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {
              "_doc": {
                "properties": {
                  "obj": {
                    "properties": {
                      "runtime": {
                        "type": "object",
                        "dynamic": "runtime"
                      }
                    }
                  }
                }
              }
            }""").get());

        List<IndexRequest> docs = new ArrayList<>();
        docs.add(new IndexRequest("test").source("obj.one", 1));
        docs.add(new IndexRequest("test").source("anything", "anything"));
        // obj.runtime is mapped dynamic:runtime hence there are no type conflicts
        docs.add(new IndexRequest("test").source("obj.runtime.one.two", "test"));
        docs.add(new IndexRequest("test").source("obj.runtime.one", "one"));
        docs.add(new IndexRequest("test").source("""
            {"obj":{"runtime":{"one":{"two": 1}}}}""", XContentType.JSON));
        Collections.shuffle(docs, random());
        BulkRequest bulkRequest = new BulkRequest();
        for (IndexRequest doc : docs) {
            bulkRequest.add(doc);
        }
        bulkRequest.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        BulkResponse bulkItemResponses = client().bulk(bulkRequest).actionGet();
        assertFalse(bulkItemResponses.buildFailureMessage(), bulkItemResponses.hasFailures());

        assertHitCount(
            1,
            prepareSearch("test").setQuery(new MatchQueryBuilder("obj.one", 1)),
            prepareSearch("test").setQuery(new MatchQueryBuilder("anything", "anything")),
            prepareSearch("test").setQuery(new MatchQueryBuilder("obj.runtime.one", "one")),
            prepareSearch("test").setQuery(new MatchQueryBuilder("obj.runtime.one.two", "1"))
        );

        Exception exception = expectThrows(DocumentParsingException.class, prepareIndex("test").setSource("obj.runtime", "value"));
        assertThat(
            exception.getMessage(),
            containsString("object mapping for [obj.runtime] tried to parse field [runtime] as object, but found a concrete value")
        );

        assertAcked(indicesAdmin().preparePutMapping("test").setSource("""
            {
              "_doc": {
                "properties": {
                  "obj": {
                    "properties": {
                      "runtime": {
                        "properties": {
                          "dynamic": {
                            "type": "object",
                            "dynamic": true
                          }
                        }
                      }
                    }
                  }
                }
              }
            }"""));

        // the parent object has been mapped dynamic:true, hence the field gets indexed
        // we use a fixed doc id here to make sure this document and the one we sent later with a conflicting type
        // target the same shard where we are sure the mapping update has been applied
        assertEquals(
            RestStatus.CREATED,
            prepareIndex("test").setSource("obj.runtime.dynamic.number", 1)
                .setId("id")
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get()
                .status()
        );

        assertHitCount(prepareSearch("test").setQuery(new MatchQueryBuilder("obj.runtime.dynamic.number", 1)), 1);

        // a doc with the same field but a different type causes a conflict
        Exception e = expectThrows(
            DocumentParsingException.class,
            prepareIndex("test").setId("id").setSource("obj.runtime.dynamic.number", "string")
        );
        assertThat(
            e.getMessage(),
            containsString(
                "failed to parse field [obj.runtime.dynamic.number] of type [long] in document with id 'id'. "
                    + "Preview of field's value: 'string'"
            )
        );
    }

    public void testSubobjectsFalseAtRoot() throws Exception {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {
              "_doc": {
                "subobjects" : false,
                "properties": {
                  "host.name": {
                    "type": "keyword"
                  }
                }
              }
            }""").get());

        IndexRequest request = new IndexRequest("test").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .source("host.name", "localhost", "host.id", 111, "time", 100, "time.max", 1000);
        DocWriteResponse indexResponse = client().index(request).actionGet();
        assertEquals(RestStatus.CREATED, indexResponse.status());

        assertBusy(() -> {
            Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test")
                .get()
                .mappings()
                .get("test")
                .sourceAsMap();
            @SuppressWarnings("unchecked")
            Map<String, Object> properties = (Map<String, Object>) mappings.get("properties");
            assertEquals(4, properties.size());
            assertNotNull(properties.get("host.name"));
            assertNotNull(properties.get("host.id"));
            assertNotNull(properties.get("time"));
            assertNotNull(properties.get("time.max"));
        });

    }

    @SuppressWarnings("unchecked")
    public void testSubobjectsFalse() throws Exception {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {
              "_doc": {
                "properties": {
                  "foo.metrics" : {
                    "subobjects" : false,
                    "properties" : {
                      "host.name": {
                        "type": "keyword"
                      }
                    }
                  }
                }
              }
            }""").get());

        IndexRequest request = new IndexRequest("test").setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .source(
                "foo.metrics.host.name",
                "localhost",
                "foo.metrics.host.id",
                111,
                "foo.metrics.time",
                100,
                "foo.metrics.time.max",
                1000
            );
        DocWriteResponse indexResponse = client().index(request).actionGet();
        assertEquals(RestStatus.CREATED, indexResponse.status());

        assertBusy(() -> {
            Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test")
                .get()
                .mappings()
                .get("test")
                .sourceAsMap();
            Map<String, Object> properties = (Map<String, Object>) mappings.get("properties");
            Map<String, Object> foo = (Map<String, Object>) properties.get("foo");
            properties = (Map<String, Object>) foo.get("properties");
            Map<String, Object> metrics = (Map<String, Object>) properties.get("metrics");
            properties = (Map<String, Object>) metrics.get("properties");
            assertEquals(4, properties.size());
            assertNotNull(properties.get("host.name"));
            assertNotNull(properties.get("host.id"));
            assertNotNull(properties.get("time"));
            assertNotNull(properties.get("time.max"));
        });
    }

    public void testKnnSubObject() throws Exception {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {
              "properties": {
                "obj": {
                  "type": "object",
                  "dynamic": "true"
                },
                "mapped_obj": {
                  "type": "object",
                  "dynamic": "true",
                  "properties": {
                    "vector": {
                      "type": "dense_vector"
                    }
                  }
                }
              }
            }""").get());

        client().index(new IndexRequest("test").source("mapped_obj.vector", Randomness.get().doubles(3, 0.0, 5.0).toArray())).get();

        client().index(
            new IndexRequest("test").source("obj.vector", Randomness.get().doubles(MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING, 0.0, 5.0).toArray())
        ).get();
    }

    public void testDenseVectorDynamicMapping() throws Exception {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {
                "dynamic": "true"
            }
            """).get());

        client().index(
            new IndexRequest("test").source("vector_int8", Randomness.get().doubles(BBQ_DIMS_DEFAULT_THRESHOLD - 1, 0.0, 5.0).toArray())
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
        ).get();
        client().index(
            new IndexRequest("test").source("vector_bbq", Randomness.get().doubles(BBQ_DIMS_DEFAULT_THRESHOLD, 0.0, 5.0).toArray())
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
        ).get();

        assertBusy(() -> {
            Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test")
                .get()
                .mappings()
                .get("test")
                .sourceAsMap();

            assertTrue(new WriteField("properties.vector_int8", () -> mappings).exists());
            assertTrue(
                new WriteField("properties.vector_int8.index_options.type", () -> mappings).get(null).toString().equals("int8_hnsw")
            );
            assertTrue(new WriteField("properties.vector_bbq", () -> mappings).exists());
            assertTrue(new WriteField("properties.vector_bbq.index_options.type", () -> mappings).get(null).toString().equals("bbq_hnsw"));
        });
    }

    public void testBBQDynamicMappingWhenFirstIngestingDoc() throws Exception {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {
                "properties": {
                    "vector": {
                        "type": "dense_vector"
                    }
                }
            }
            """).get());

        Map<String, Object> mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test")
            .get()
            .mappings()
            .get("test")
            .sourceAsMap();
        assertTrue(new WriteField("properties.vector", () -> mappings).exists());
        assertFalse(new WriteField("properties.vector.index_options.type", () -> mappings).exists());

        client().index(
            new IndexRequest("test").source("vector", Randomness.get().doubles(BBQ_DIMS_DEFAULT_THRESHOLD, 0.0, 5.0).toArray())
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
        ).get();

        assertBusy(() -> {
            Map<String, Object> updatedMappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, "test")
                .get()
                .mappings()
                .get("test")
                .sourceAsMap();
            assertTrue(new WriteField("properties.vector", () -> updatedMappings).exists());
            assertTrue(new WriteField("properties.vector.index_options.type", () -> updatedMappings).get("").toString().equals("bbq_hnsw"));
        });
    }

    /// (regression test) In the past we had rejected combined mapping updates retrying from the management thread pool, but in the
    /// management thread pool is used to handle the responses from the update mappings, so this led to deadlocks.
    public void testRejectedCombinedMappingUpdateDoesNotBlockManagementThread() throws Exception {
        String dataNode = internalCluster().startDataOnlyNode(
            Settings.builder()
                .put("thread_pool.management.core", 1)
                .put("thread_pool.management.max", 1)
                .put(MappingUpdatedAction.INDICES_MAX_IN_FLIGHT_UPDATES_SETTING.getKey(), 1)
                .build()
        );
        Settings indexSettings = indexSettings(1, 0).put(IndexMetadata.INDEX_ROUTING_REQUIRE_GROUP_SETTING.getKey() + "_name", dataNode)
            .build();
        createIndex(
            "combined",
            Settings.builder().put(indexSettings).put(MapperService.INDEX_MAPPING_COMBINE_DYNAMIC_UPDATES_SETTING.getKey(), true).build()
        );
        createIndex("other", indexSettings);
        ensureGreen("combined", "other");

        AtomicInteger combinedIndexUpdates = new AtomicInteger();
        PlainActionFuture<TransportChannel> combinedUpdate = new PlainActionFuture<>();
        MockTransportService masterTransportService = MockTransportService.getInstance(internalCluster().getMasterName());
        masterTransportService.<PutMappingRequest>addRequestHandlingBehavior(
            TransportAutoPutMappingAction.TYPE.name(),
            (handler, request, channel, task) -> {
                if (request.getConcreteIndex().getName().equals("combined") && combinedIndexUpdates.incrementAndGet() == 2) {
                    // The master holds the second mapping update of the combined index (i.e., the combined update of `field_1`
                    // and `field_2`). Note that the first update of a bulk, `field_0` is sent on its own
                    // (see `shouldLookAheadForMappingUpdates`).
                    // Holding the second update keeps the only permit taken until the other bulk waits for it, so that rejecting it
                    // hands the permit to the other bulk just as the management thread retries the update of `field_1` on its own.
                    combinedUpdate.onResponse(channel);
                } else {
                    handler.messageReceived(request, channel, task);
                }
            }
        );

        try {
            // the combined bulk sends the update of its first operation, then the combined update, which holds the only permit
            ActionFuture<BulkResponse> combinedBulk = client().prepareBulk()
                .add(prepareIndex("combined").setSource(Map.of("field_0", 0)))
                .add(prepareIndex("combined").setSource(Map.of("field_1", 1)))
                .add(prepareIndex("combined").setSource(Map.of("field_2", 2)))
                .execute();
            TransportChannel combinedUpdateChannel = safeGet(combinedUpdate);

            // a write thread of the other bulk waits for the permit because there's only one permit
            ActionFuture<BulkResponse> otherBulk = client().prepareBulk()
                .add(prepareIndex("other").setSource(Map.of("other", 1)))
                .execute();
            assertBusy(() -> assertThat(threadsWaitingForMappingUpdatePermit(dataNode, ThreadPool.Names.WRITE), equalTo(1L)));

            // the master rejects the combined update and the management thread releases the permit, which goes to the other bulk
            combinedUpdateChannel.sendResponse(new IllegalArgumentException("combined update rejected"));

            // The management thread must be free to handle the response to the other bulk's update, and the combined bulk sends the
            // updates of its remaining operations on their own. Otherwise, we would have a deadlock.
            assertNoFailures(safeGet(otherBulk));
            assertNoFailures(safeGet(combinedBulk));

            // 4 = (1 for `field_0`) + (1 for both `field_1` and `field_2`) + (1 for the `field_1` retry) + (1 for `field_2` alone)
            assertThat(combinedIndexUpdates.get(), equalTo(4));
        } finally {
            masterTransportService.clearAllRules();
        }
    }

    private static long threadsWaitingForMappingUpdatePermit(String nodeName, String threadPool) {
        return Thread.getAllStackTraces()
            .entrySet()
            .stream()
            .filter(e -> e.getKey().getName().contains("[" + nodeName + "][" + threadPool + "]"))
            .filter(e -> e.getKey().getState() == Thread.State.WAITING)
            .filter(
                e -> Arrays.stream(e.getValue())
                    .anyMatch(
                        frame -> frame.getClassName().equals(MappingUpdatedAction.class.getName())
                            && frame.getMethodName().equals("updateMappingOnMaster")
                    )
            )
            .count();
    }
}
