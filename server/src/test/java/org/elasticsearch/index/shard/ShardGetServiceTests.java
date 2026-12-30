/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.shard;

import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.InternalEngine;
import org.elasticsearch.index.engine.LiveVersionMapTestUtils;
import org.elasticsearch.index.engine.TranslogOperationAsserter;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.get.GetStats;
import org.elasticsearch.index.get.ShardGetService;
import org.elasticsearch.index.mapper.IgnoredFieldMapper;
import org.elasticsearch.index.mapper.InferenceMetadataFieldsMapper;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Arrays;
import java.util.function.LongSupplier;

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_PRIMARY_TERM;
import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;

public class ShardGetServiceTests extends IndexShardTestCase {

    private GetResult getForUpdate(IndexShard indexShard, String id, long ifSeqNo, long ifPrimaryTerm) throws IOException {
        return indexShard.getService()
            .getForUpdate(id, null, ifSeqNo, ifPrimaryTerm, FetchSourceContext.FETCH_ALL_SOURCE, SplitShardCountSummary.IRRELEVANT);
    }

    public void testGetForUpdate() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            { "properties": { "foo":  { "type": "text"}}}""").settings(settings).primaryTerm(0, 1).build();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);
        LongSupplier translogInMemorySegmentCount = ((InternalEngine) primary.getEngine()).translogInMemorySegmentsCount::get;
        long translogInMemorySegmentCountExpected = 0;
        Engine.IndexResult test = indexDoc(primary, "test", "0", "{\"foo\" : \"bar\"}");
        assertTrue(primary.getEngine().refreshNeeded());
        GetResult testGet = getForUpdate(primary, "0", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
        assertFalse(testGet.getFields().containsKey(RoutingFieldMapper.NAME));
        assertEquals(testGet.sourceRef().utf8ToString(), "{\"foo\" : \"bar\"}");
        assertEquals(translogInMemorySegmentCountExpected, translogInMemorySegmentCount.getAsLong());
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 1); // we refreshed
        }

        Engine.IndexResult test1 = indexDoc(primary, "1", "{\"foo\" : \"baz\"}", XContentType.JSON, "foobar");
        assertTrue(primary.getEngine().refreshNeeded());
        GetResult testGet1 = getForUpdate(primary, "1", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
        assertEquals(testGet1.sourceRef().utf8ToString(), "{\"foo\" : \"baz\"}");
        assertTrue(testGet1.getFields().containsKey(RoutingFieldMapper.NAME));
        assertEquals("foobar", testGet1.getFields().get(RoutingFieldMapper.NAME).getValue());
        assertEquals(translogInMemorySegmentCountExpected, translogInMemorySegmentCount.getAsLong());
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 1); // we read from the translog
        }
        primary.getEngine().refresh("test");
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 2);
        }

        // now again from the reader
        Engine.IndexResult test2 = indexDoc(primary, "1", "{\"foo\" : \"baz\"}", XContentType.JSON, "foobar");
        assertTrue(primary.getEngine().refreshNeeded());
        testGet1 = getForUpdate(primary, "1", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
        assertEquals(testGet1.sourceRef().utf8ToString(), "{\"foo\" : \"baz\"}");
        assertTrue(testGet1.getFields().containsKey(RoutingFieldMapper.NAME));
        assertEquals("foobar", testGet1.getFields().get(RoutingFieldMapper.NAME).getValue());
        assertEquals(translogInMemorySegmentCountExpected, translogInMemorySegmentCount.getAsLong());

        final long primaryTerm = primary.getOperationPrimaryTerm();
        testGet1 = getForUpdate(primary, "1", test2.getSeqNo(), primaryTerm);
        assertEquals(testGet1.sourceRef().utf8ToString(), "{\"foo\" : \"baz\"}");
        assertEquals(translogInMemorySegmentCountExpected, translogInMemorySegmentCount.getAsLong());

        expectThrows(VersionConflictEngineException.class, () -> getForUpdate(primary, "1", test2.getSeqNo() + 1, primaryTerm));
        expectThrows(VersionConflictEngineException.class, () -> getForUpdate(primary, "1", test2.getSeqNo(), primaryTerm + 1));
        closeShards(primary);
    }

    public void testPreResolveForUpdate() throws IOException {
        var splitShardCountSummary = SplitShardCountSummary.UNSET;
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            { "properties": { "foo":  { "type": "text"}}}""").settings(settings).primaryTerm(0, 1).build();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, EngineTestCase.randomReaderWrapper());
        recoverShardFromStore(primary);

        // missing document
        try (Engine.GetResult missing = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary)) {
            assertFalse(missing.exists());
        }

        // the first realtime get has no translog location to read: it refreshes internally and serves an
        // index-backed get result
        indexDoc(primary, "test", "0", "{\"foo\" : \"bar\"}");
        try (Engine.GetResult indexBacked = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary)) {
            assertTrue(indexBacked.exists());
            assertFalse(indexBacked.isFromTranslog());
        }

        // later writes record their translog location, so an un-refreshed write is served from the translog
        Engine.IndexResult indexed = indexDoc(primary, "test", "0", "{\"foo\" : \"baz\"}");
        try (Engine.GetResult translogServed = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary)) {
            assertTrue(translogServed.exists());
            assertTrue(translogServed.isFromTranslog());
        }

        primary.refresh("test");
        Engine.GetResult engineGet = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary);
        assertTrue(engineGet.exists());
        assertFalse(engineGet.isFromTranslog());

        GetResult get = primary.getService()
            .getForUpdate(
                new TestPreResolved("0", engineGet),
                UNASSIGNED_SEQ_NO,
                UNASSIGNED_PRIMARY_TERM,
                FetchSourceContext.FETCH_ALL_SOURCE,
                SplitShardCountSummary.IRRELEVANT
            );
        assertTrue(get.isExists());
        assertEquals("{\"foo\" : \"baz\"}", get.sourceRef().utf8ToString());
        assertEquals(indexed.getSeqNo(), get.getSeqNo());

        // OCC conditions are validated on consumption
        Engine.GetResult conflicted = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary);
        expectThrows(
            VersionConflictEngineException.class,
            () -> primary.getService()
                .getForUpdate(
                    new TestPreResolved("0", conflicted),
                    indexed.getSeqNo() + 1,
                    primary.getOperationPrimaryTerm(),
                    FetchSourceContext.FETCH_ALL_SOURCE,
                    SplitShardCountSummary.IRRELEVANT
                )
        );

        Engine.GetResult matching = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary);
        GetResult casGet = primary.getService()
            .getForUpdate(
                new TestPreResolved("0", matching),
                indexed.getSeqNo(),
                primary.getOperationPrimaryTerm(),
                FetchSourceContext.FETCH_ALL_SOURCE,
                SplitShardCountSummary.IRRELEVANT
            );
        assertTrue(casGet.isExists());

        {
            GetStats before = primary.getService().stats();
            try (Engine.GetResult counted = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary)) {
                assertTrue(counted.exists());
                assertEquals(before.getExistsCount() + 1, primary.getService().stats().getExistsCount());
            }
        }

        {
            GetStats before = primary.getService().stats();
            Engine.GetResult consumed = primary.getService().preResolveForUpdate("0", null, splitShardCountSummary);
            assertEquals(before.getExistsCount() + 1, primary.getService().stats().getExistsCount());
            primary.getService()
                .getForUpdate(
                    new TestPreResolved("0", consumed),
                    UNASSIGNED_SEQ_NO,
                    UNASSIGNED_PRIMARY_TERM,
                    FetchSourceContext.FETCH_ALL_SOURCE,
                    SplitShardCountSummary.IRRELEVANT
                );
            // the id resolution and the fetch are accounted separately
            assertEquals(before.getExistsCount() + 2, primary.getService().stats().getExistsCount());
            try (Engine.GetResult missingCounted = primary.getService().preResolveForUpdate("missing", null, splitShardCountSummary)) {
                assertFalse(missingCounted.exists());
            }
            assertEquals(before.getMissingCount() + 1, primary.getService().stats().getMissingCount());
        }
        closeShards(primary);
    }

    private record TestPreResolved(String id, Engine.GetResult getResult) implements ShardGetService.PreResolved {
        @Override
        public String routing() {
            return null;
        }

        @Override
        public Engine.GetResult takeGetResult() {
            return getResult;
        }
    }

    public void testGetFromTranslogWithStringSourceMappingOptionsAndStoredFields() throws IOException {
        String docToIndex = """
            {"foo" : "foo", "bar" : "bar"}
            """;
        boolean noSource = randomBoolean();
        String sourceOptions = noSource ? "\"enabled\": false" : randomBoolean() ? "\"excludes\": [\"fo*\"]" : "\"includes\": [\"ba*\"]";
        runGetFromTranslogWithOptions(docToIndex, sourceOptions, null, noSource ? "" : "{\"bar\":\"bar\"}", "\"text\"", "foo", false);
    }

    public void testGetFromTranslogWithLongSourceMappingOptionsAndStoredFields() throws IOException {
        String docToIndex = """
            {"foo" : 7, "bar" : 42}
            """;
        boolean noSource = randomBoolean();
        String sourceOptions = noSource ? "\"enabled\": false" : randomBoolean() ? "\"excludes\": [\"fo*\"]" : "\"includes\": [\"ba*\"]";
        runGetFromTranslogWithOptions(docToIndex, sourceOptions, null, noSource ? "" : "{\"bar\":42}", "\"long\"", 7L, false);
    }

    public void testGetFromTranslogWithSyntheticSource() throws IOException {
        String docToIndex = """
            {"foo":7,"bar":42}
            """;
        String expectedFetchedSource = """
            {"bar":42,"foo":7}""";
        var settings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        runGetFromTranslogWithOptions(docToIndex, "", settings, expectedFetchedSource, "\"long\"", 7L, true);
    }

    public void testGetFromTranslogWithDenseVector() throws IOException {
        float[] vector = new float[2048];
        for (int i = 0; i < vector.length; i++) {
            vector[i] = randomFloat();
        }
        String docToIndex = Strings.format("""
            {
                "bar": %s,
                "foo": "foo"
            }
            """, Arrays.toString(vector));
        runGetFromTranslogWithOptions(
            docToIndex,
            "\"enabled\": true",
            Settings.builder().put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), false).build(),
            docToIndex,
            "\"text\"",
            "foo",
            "\"dense_vector\"",
            false
        );
    }

    public void testGetFromTranslogWithSyntheticVector() throws IOException {
        float[] vector = new float[2048];
        for (int i = 0; i < vector.length; i++) {
            vector[i] = randomByte();
        }
        String docToIndex = Strings.format("""
            {
                "bar": %s,
                "foo": "foo"
            }
            """, Arrays.toString(vector));
        runGetFromTranslogWithOptions(
            docToIndex,
            "\"enabled\": true",
            Settings.builder().put(IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.getKey(), true).build(),
            docToIndex,
            "\"text\"",
            "foo",
            "\"dense_vector\"",
            true
        );
    }

    private void runGetFromTranslogWithOptions(
        String docToIndex,
        String sourceOptions,
        Settings settings,
        String expectedResult,
        String fieldType,
        Object expectedFooVal,
        boolean sourceOnlyFetchCreatesInMemoryReader
    ) throws IOException {
        runGetFromTranslogWithOptions(
            docToIndex,
            sourceOptions,
            settings,
            expectedResult,
            fieldType,
            expectedFooVal,
            fieldType,
            sourceOnlyFetchCreatesInMemoryReader
        );
    }

    private void runGetFromTranslogWithOptions(
        String docToIndex,
        String sourceOptions,
        Settings additionalSettings,
        String expectedResult,
        String fieldTypeFoo,
        Object expectedFooVal,
        String fieldTypeBar,
        boolean sourceOnlyFetchCreatesInMemoryReader
    ) throws IOException {
        var indexSettingsBuilder = indexSettings(IndexVersion.current(), 1, 1);
        if (additionalSettings != null) {
            indexSettingsBuilder.put(additionalSettings);
        }
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping(Strings.format("""
            {
              "properties": {
                "foo": {
                  "type": %s,
                  "store": true
                },
                "bar": { "type": %s }
              },
              "_source": { %s }
              }
            }""", fieldTypeFoo, fieldTypeBar, sourceOptions)).settings(indexSettingsBuilder).primaryTerm(0, 1).build();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, EngineTestCase.randomReaderWrapper());
        recoverShardFromStore(primary);
        LongSupplier translogInMemorySegmentCount = ((InternalEngine) primary.getEngine()).translogInMemorySegmentsCount::get;
        long translogInMemorySegmentCountExpected = 0;
        Engine.IndexResult res = indexDoc(primary, "test", "0", docToIndex);
        assertTrue(res.isCreated());
        assertTrue(primary.getEngine().refreshNeeded());
        GetResult testGet = getForUpdate(primary, "0", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
        assertFalse(testGet.getFields().containsKey(RoutingFieldMapper.NAME));
        assertFalse(testGet.getFields().containsKey("foo"));
        assertFalse(testGet.getFields().containsKey("bar"));
        var asserter = TranslogOperationAsserter.withEngineConfig(primary.getEngine().getEngineConfig());
        if (testGet.sourceRef() == null) {
            assertThat("", equalTo(expectedResult));
        } else {
            asserter.assertSameIndexOperation(toIndexOp(testGet.sourceRef().utf8ToString()), toIndexOp(expectedResult));
        }
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 1); // we refreshed
        }

        indexDoc(primary, "1", docToIndex, XContentType.JSON, "foobar");
        assertTrue(primary.getEngine().refreshNeeded());
        GetResult testGet1 = getForUpdate(primary, "1", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
        if (testGet1.sourceRef() == null) {
            assertThat("", equalTo(expectedResult));
        } else {
            asserter.assertSameIndexOperation(toIndexOp(testGet1.sourceRef().utf8ToString()), toIndexOp(expectedResult));
        }
        assertTrue(testGet1.getFields().containsKey(RoutingFieldMapper.NAME));
        assertFalse(testGet.getFields().containsKey("foo"));
        assertFalse(testGet.getFields().containsKey("bar"));
        assertEquals("foobar", testGet1.getFields().get(RoutingFieldMapper.NAME).getValue());
        if (sourceOnlyFetchCreatesInMemoryReader) {
            translogInMemorySegmentCountExpected++;
        }
        assertEquals(translogInMemorySegmentCountExpected, translogInMemorySegmentCount.getAsLong());
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 1); // we read from the translog
        }
        primary.getEngine().refresh("test");
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 2);
        }

        Engine.IndexResult test2 = indexDoc(primary, "2", docToIndex, XContentType.JSON, "foobar");
        assertTrue(primary.getEngine().refreshNeeded());
        GetResult testGet2 = primary.getService()
            .get(
                "2",
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        if (testGet2.sourceRef() == null) {
            assertThat("", equalTo(expectedResult));
        } else {
            asserter.assertSameIndexOperation(toIndexOp(testGet2.sourceRef().utf8ToString()), toIndexOp(expectedResult));
        }
        assertTrue(testGet2.getFields().containsKey(RoutingFieldMapper.NAME));
        assertTrue(testGet2.getFields().containsKey("foo"));
        assertEquals(expectedFooVal, testGet2.getFields().get("foo").getValue());
        assertEquals(++translogInMemorySegmentCountExpected, translogInMemorySegmentCount.getAsLong());
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 2); // we read from the translog
        }
        primary.getEngine().refresh("test");
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(searcher.getIndexReader().maxDoc(), 3);
        }

        testGet2 = primary.getService()
            .get(
                "2",
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        if (testGet2.sourceRef() == null) {
            assertThat("", equalTo(expectedResult));
        } else {
            asserter.assertSameIndexOperation(toIndexOp(testGet2.sourceRef().utf8ToString()), toIndexOp(expectedResult));
        }
        assertTrue(testGet2.getFields().containsKey(RoutingFieldMapper.NAME));
        assertTrue(testGet2.getFields().containsKey("foo"));
        assertEquals(expectedFooVal, testGet2.getFields().get("foo").getValue());
        assertEquals(translogInMemorySegmentCountExpected, translogInMemorySegmentCount.getAsLong());

        closeShards(primary);
    }

    public void testGetFromTranslogWithColumnarStoredSourceAndNestedField() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString())
            .build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            {
              "properties": {
                "id": { "type": "keyword" },
                "comments": {
                  "type": "nested",
                  "properties": {
                    "author": { "type": "keyword" },
                    "votes": { "type": "long" }
                  }
                }
              }
            }""").settings(settings).primaryTerm(0, 1).build();
        // An identity wrapper (null gets randomized) keeps the leaf a SequentialStoredFieldsLeafReader, which the nested loader requires
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, reader -> reader);
        recoverShardFromStore(primary);
        LongSupplier translogInMemorySegmentCount = ((InternalEngine) primary.getEngine()).translogInMemorySegmentsCount::get;

        // the first realtime get refreshes and starts to track translog locations
        indexDoc(primary, "test", "0", """
            {"id":"post-0"}""");
        assertTrue(getForUpdate(primary, "0", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM).isExists());
        assertEquals(0, translogInMemorySegmentCount.getAsLong());

        String[] ids = { "1", "2", "3" };
        indexDoc(primary, "test", "1", """
            {"id":"post-1","comments":[{"author":"alice","votes":3},{"author":"bob","votes":1}]}""");
        indexDoc(primary, "test", "2", """
            {"id":"post-2","comments":[{"author":"carol","votes":5}]}""");
        indexDoc(primary, "test", "3", """
            {"id":"post-3"}""");
        assertTrue(primary.getEngine().refreshNeeded());

        String[] fromTranslog = new String[ids.length];
        for (int i = 0; i < ids.length; i++) {
            GetResult get = getForUpdate(primary, ids[i], UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
            assertTrue(get.isExists());
            fromTranslog[i] = get.sourceRef().utf8ToString();
        }
        assertEquals(ids.length, translogInMemorySegmentCount.getAsLong());
        try (
            Engine.Searcher searcher = primary.getEngine()
                .acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)
        ) {
            assertEquals(1, searcher.getIndexReader().numDocs()); // we read from the translog
        }
        assertEquals("""
            {"comments":[{"author":"alice","votes":3},{"author":"bob","votes":1}],"id":"post-1"}""", fromTranslog[0]);
        assertEquals("""
            {"comments":{"author":"carol","votes":5},"id":"post-2"}""", fromTranslog[1]);
        assertEquals("""
            {"id":"post-3"}""", fromTranslog[2]);

        primary.getEngine().refresh("test");
        for (int i = 0; i < ids.length; i++) {
            GetResult get = getForUpdate(primary, ids[i], UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
            assertEquals(fromTranslog[i], get.sourceRef().utf8ToString());
        }
        assertEquals(ids.length, translogInMemorySegmentCount.getAsLong());

        closeShards(primary);
    }

    public void testTypelessGetForUpdate() throws IOException {
        IndexMetadata metadata = IndexMetadata.builder("index")
            .putMapping("""
                { "properties": { "foo":  { "type": "text"}}}""")
            .settings(indexSettings(IndexVersion.current(), 1, 1))
            .primaryTerm(0, 1)
            .build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(shard);
        Engine.IndexResult indexResult = indexDoc(shard, "some_type", "0", "{\"foo\" : \"bar\"}");
        assertTrue(indexResult.isCreated());

        GetResult getResult = getForUpdate(shard, "0", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
        assertTrue(getResult.isExists());

        closeShards(shard);
    }

    public void testGetFromTranslog() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            { "properties": { "foo":  { "type": "text"}}}""").settings(settings).primaryTerm(0, 1).build();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(primary);
        InternalEngine engine = (InternalEngine) primary.getEngineOrNull();

        // Initially there hasn't been any switches from unsafe to safe maps in the live version map
        assertEquals(engine.getLastUnsafeSegmentGenerationForGets(), engine.getLastCommittedSegmentInfos().getGeneration());
        var map = engine.getLiveVersionMap();
        assertFalse(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafe(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafeForGets(map));

        // Make the map unsafe by indexing a doc that will be indexed in the append-only mode
        var indexResult = indexDoc(primary, null, "{\"foo\" : \"baz\"}", XContentType.JSON, "foobar");
        assertFalse(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertTrue(LiveVersionMapTestUtils.isUnsafe(map));
        assertTrue(LiveVersionMapTestUtils.isUnsafeForGets(map));

        // Issue a get that would enforce safe access mode and switches the maps from unsafe to safe
        var getResult = primary.getService()
            .getFromTranslog(
                "2",
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        assertNull(getResult);
        var lastUnsafeGeneration = engine.getLastUnsafeSegmentGenerationForGets();
        // last unsafe generation is set to last committed gen after the refresh triggered by realtime get
        assertThat(lastUnsafeGeneration, equalTo(engine.getLastCommittedSegmentInfos().getGeneration()));
        assertTrue(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafe(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafeForGets(map));

        // A flush shouldn't change the recorded last unsafe generation for gets
        PlainActionFuture<Engine.FlushResult> flushFuture = new PlainActionFuture<>();
        engine.flush(true, true, flushFuture);
        var flushResult = flushFuture.actionGet();
        assertFalse(flushResult.skippedDueToCollision());
        assertThat(flushResult.generation(), equalTo(lastUnsafeGeneration + 1));
        assertThat(engine.getLastUnsafeSegmentGenerationForGets(), equalTo(lastUnsafeGeneration));
        // No longer in translog
        getResult = primary.getService()
            .getFromTranslog(
                indexResult.getId(),
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        assertNull(getResult);
        // But normal get would still work!
        getResult = primary.getService()
            .get(
                indexResult.getId(),
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        assertNotNull(getResult);
        assertTrue(getResult.isExists());
        assertEquals(engine.getLastUnsafeSegmentGenerationForGets(), lastUnsafeGeneration);

        // As long as in safe mode, last unsafe generation stays the same
        assertTrue(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafe(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafeForGets(map));
        indexDoc(primary, "1", "{\"foo\" : \"baz\"}", XContentType.JSON, "foobar");
        // The first get in safe mode, would trigger a refresh, since we need to start tracking translog locations in the live version map
        getResult = primary.getService()
            .getFromTranslog(
                "1",
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        assertTrue(getResult.isExists());
        assertEquals(engine.getLastUnsafeSegmentGenerationForGets(), lastUnsafeGeneration);
        getResult = primary.getService()
            .getFromTranslog(
                "2",
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        assertNull(getResult);
        assertEquals(engine.getLastUnsafeSegmentGenerationForGets(), lastUnsafeGeneration);

        // After two refreshes (one for tracking translog locations, i.e., source="realtime_get") and the following)
        // with no safe access needed, it should switch to append-only. (see https://github.com/elastic/elasticsearch/pull/27752)
        assertTrue(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafe(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafeForGets(map));
        indexDoc(primary, null, "{\"foo\" : \"baz\"}", XContentType.JSON, "foobar");
        engine.refresh("test");
        assertFalse(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafe(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafeForGets(map));

        // Redo the same: make the map unsafe and see that the recorded last unsafe generation gets updated, upon a get.
        indexDoc(primary, null, "{\"foo\" : \"baz\"}", XContentType.JSON, "foobar");
        assertFalse(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertTrue(LiveVersionMapTestUtils.isUnsafe(map));
        assertTrue(LiveVersionMapTestUtils.isUnsafeForGets(map));
        getResult = primary.getService()
            .getFromTranslog(
                "2",
                null,
                new String[] { "foo" },
                true,
                1,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
        assertNull(getResult);
        var lastUnsafeGeneration2 = engine.getLastUnsafeSegmentGenerationForGets();
        assertTrue(lastUnsafeGeneration2 > lastUnsafeGeneration);
        assertTrue(LiveVersionMapTestUtils.isSafeAccessRequired(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafe(map));
        assertFalse(LiveVersionMapTestUtils.isUnsafeForGets(map));

        closeShards(primary);
    }

    /**
     * A GET returns the {@code _ignored} metadata field by default when the document has ignored fields, whether the realtime get
     * refreshes the shard, is served from the translog or reads a refreshed segment, also when other stored fields are requested.
     * Get-for-update does not load it.
     */
    public void testGetReturnsIgnoredMetadataFieldByDefault() throws IOException {
        runGetReturnsIgnoredMetadataFieldByDefault(IndexVersion.current());
    }

    /**
     * Same as {@link #testGetReturnsIgnoredMetadataFieldByDefault()} on an index with a created version older than
     * {@link IndexVersions#DOC_VALUES_FOR_IGNORED_META_FIELD}, which keeps {@code _ignored} as a stored field.
     */
    public void testGetReturnsStoredIgnoredMetadataFieldByDefault() throws IOException {
        runGetReturnsIgnoredMetadataFieldByDefault(
            IndexVersionUtils.randomVersionBetween(
                IndexVersions.MINIMUM_COMPATIBLE,
                IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_FOR_IGNORED_META_FIELD)
            )
        );
    }

    private void runGetReturnsIgnoredMetadataFieldByDefault(IndexVersion indexVersion) throws IOException {
        Settings settings = indexSettings(indexVersion, 1, 1).build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            {
              "properties": {
                "foo": { "type": "keyword", "store": true },
                "kw": { "type": "keyword", "ignore_above": 3 },
                "num": { "type": "long", "ignore_malformed": true }
              }
            }""").settings(settings).primaryTerm(0, 1).build();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        try {
            recoverShardFromStore(primary);
            final String ignoredDoc = """
                { "foo": "bar", "kw": "too long", "num": "not a number" }""";

            // the first realtime get on a fresh shard refreshes it and makes the engine track translog locations for later gets
            indexDoc(primary, "test", "0", ignoredDoc);
            assertTrue(primary.getEngine().refreshNeeded());
            GetResult firstGet = get(primary, "0", null);
            try (Engine.Searcher searcher = primary.getEngine().acquireSearcher("test", Engine.SearcherScope.INTERNAL)) {
                assertEquals(1, searcher.getIndexReader().maxDoc()); // read from the refreshed segment
            }
            assertIgnoredFields(firstGet);

            indexDoc(primary, "test", "2", """
                { "foo": "bar", "kw": "ok", "num": 1 }""");
            GetResult notIgnored = get(primary, "2", null);
            assertTrue(notIgnored.isExists());
            assertFalse(notIgnored.getMetadataFields().containsKey(IgnoredFieldMapper.NAME));

            indexDoc(primary, "test", "1", ignoredDoc);
            assertTrue(primary.getEngine().refreshNeeded());
            GetResult fromTranslog = get(primary, "1", null);
            try (Engine.Searcher searcher = primary.getEngine().acquireSearcher("test", Engine.SearcherScope.INTERNAL)) {
                assertEquals(1, searcher.getIndexReader().maxDoc()); // read from the translog
            }
            assertIgnoredFields(fromTranslog);
            assertIgnoredFields(get(primary, "1", new String[] { IgnoredFieldMapper.NAME }));

            GetResult fromTranslogOnly = primary.getService()
                .getFromTranslog(
                    "1",
                    null,
                    null,
                    true,
                    Versions.MATCH_ANY,
                    VersionType.INTERNAL,
                    FetchSourceContext.FETCH_SOURCE,
                    false,
                    SplitShardCountSummary.UNSET,
                    false
                );
            assertNotNull(fromTranslogOnly);
            assertIgnoredFields(fromTranslogOnly);

            GetResult forUpdate = getForUpdate(primary, "1", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
            assertFalse(forUpdate.getMetadataFields().containsKey(IgnoredFieldMapper.NAME));

            primary.getEngine().refresh("test");
            GetResult fromSegment = get(primary, "1", null);
            assertIgnoredFields(fromSegment);
            assertFalse(fromSegment.getDocumentFields().containsKey("foo"));

            GetResult withStoredField = get(primary, "1", new String[] { "foo" });
            assertIgnoredFields(withStoredField);
            assertEquals("bar", withStoredField.getDocumentFields().get("foo").getValue());

            GetResult withIgnoredStoredField = get(primary, "1", new String[] { IgnoredFieldMapper.NAME });
            assertIgnoredFields(withIgnoredStoredField);

            GetResult withoutSource = primary.getService()
                .get(
                    "1",
                    null,
                    null,
                    true,
                    Versions.MATCH_ANY,
                    VersionType.INTERNAL,
                    FetchSourceContext.DO_NOT_FETCH_SOURCE,
                    false,
                    SplitShardCountSummary.UNSET,
                    false
                );
            assertNull(withoutSource.sourceRef());
            assertIgnoredFields(withoutSource);
        } finally {
            closeShards(primary);
        }
    }

    /**
     * On a synthetic source index a realtime get served from the translog indexes the operation into an in-memory segment to
     * build the source, so it returns the {@code _ignored} metadata field by default before the document is refreshed.
     */
    public void testGetFromTranslogReturnsIgnoredMetadataFieldWithSyntheticSource() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 1).put("index.mapping.source.mode", "synthetic").build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            {
              "properties": {
                "kw": { "type": "keyword", "ignore_above": 3 },
                "num": { "type": "long", "ignore_malformed": true }
              }
            }""").settings(settings).primaryTerm(0, 1).build();
        IndexShard primary = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        try {
            recoverShardFromStore(primary);
            final String ignoredDoc = """
                { "kw": "too long", "num": "not a number" }""";
            // the first realtime get on a fresh shard refreshes it and makes the engine track translog locations for later gets
            indexDoc(primary, "test", "0", ignoredDoc);
            assertIgnoredFields(get(primary, "0", null));

            indexDoc(primary, "test", "2", """
                { "kw": "ok", "num": 1 }""");
            GetResult notIgnored = get(primary, "2", null);
            assertTrue(notIgnored.isExists());
            assertFalse(notIgnored.getMetadataFields().containsKey(IgnoredFieldMapper.NAME));

            indexDoc(primary, "test", "1", ignoredDoc);
            assertTrue(primary.getEngine().refreshNeeded());
            GetResult fromTranslog = get(primary, "1", null);
            try (Engine.Searcher searcher = primary.getEngine().acquireSearcher("test", Engine.SearcherScope.INTERNAL)) {
                assertEquals(1, searcher.getIndexReader().maxDoc()); // read from the translog
            }
            assertIgnoredFields(fromTranslog);

            GetResult fromTranslogOnly = primary.getService()
                .getFromTranslog(
                    "1",
                    null,
                    null,
                    true,
                    Versions.MATCH_ANY,
                    VersionType.INTERNAL,
                    FetchSourceContext.FETCH_SOURCE,
                    false,
                    SplitShardCountSummary.UNSET,
                    false
                );
            assertNotNull(fromTranslogOnly);
            assertIgnoredFields(fromTranslogOnly);

            GetResult forUpdate = getForUpdate(primary, "1", UNASSIGNED_SEQ_NO, UNASSIGNED_PRIMARY_TERM);
            assertFalse(forUpdate.getMetadataFields().containsKey(IgnoredFieldMapper.NAME));
        } finally {
            closeShards(primary);
        }
    }

    private static void assertIgnoredFields(GetResult getResult) {
        DocumentField ignored = getResult.getMetadataFields().get(IgnoredFieldMapper.NAME);
        assertNotNull(ignored);
        assertThat(ignored.getValues(), containsInAnyOrder("kw", "num"));
    }

    private static GetResult get(IndexShard shard, String id, String[] storedFields) throws IOException {
        return shard.getService()
            .get(
                id,
                null,
                storedFields,
                true,
                Versions.MATCH_ANY,
                VersionType.INTERNAL,
                FetchSourceContext.FETCH_SOURCE,
                false,
                SplitShardCountSummary.UNSET,
                false
            );
    }

    public void testShouldExcludeInferenceFieldsFromSource() {
        for (int i = 0; i < 100; i++) {
            ExcludeInferenceFieldsTestScenario scenario = new ExcludeInferenceFieldsTestScenario();
            assertThat(
                ShardGetService.shouldExcludeInferenceFieldsFromSource(scenario.fetchSourceContext),
                equalTo(scenario.shouldExcludeInferenceFields())
            );
        }
    }

    Translog.Index toIndexOp(String source) throws IOException {
        XContentParser parser = createParser(XContentType.JSON.xContent(), source);
        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.copyCurrentStructure(parser);
        return new Translog.Index(
            "1",
            0,
            1,
            1,
            new BytesArray(org.elasticsearch.common.Strings.toString(builder)),
            null,
            IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP
        );
    }

    private static class ExcludeInferenceFieldsTestScenario {
        private final FetchSourceContext fetchSourceContext;

        private ExcludeInferenceFieldsTestScenario() {
            this.fetchSourceContext = generateRandomFetchSourceContext();
        }

        private boolean shouldExcludeInferenceFields() {
            if (fetchSourceContext != null) {
                if (fetchSourceContext.fetchSource() == false) {
                    return true;
                }

                SourceFilter filter = fetchSourceContext.filter();
                if (filter != null) {
                    if (Arrays.asList(filter.getExcludes()).contains(InferenceMetadataFieldsMapper.NAME)) {
                        return true;
                    } else if (filter.getIncludes().length > 0) {
                        return Arrays.asList(filter.getIncludes()).contains(InferenceMetadataFieldsMapper.NAME) == false;
                    }
                }

                Boolean excludeInferenceFieldsExplicit = fetchSourceContext.excludeInferenceFields();
                if (excludeInferenceFieldsExplicit != null) {
                    return excludeInferenceFieldsExplicit;
                }
            }

            return true;
        }

        private static FetchSourceContext generateRandomFetchSourceContext() {
            FetchSourceContext fetchSourceContext = switch (randomIntBetween(0, 4)) {
                case 0 -> FetchSourceContext.FETCH_SOURCE;
                case 1 -> FetchSourceContext.FETCH_ALL_SOURCE;
                case 2 -> FetchSourceContext.FETCH_ALL_SOURCE_EXCLUDE_INFERENCE_FIELDS;
                case 3 -> FetchSourceContext.DO_NOT_FETCH_SOURCE;
                case 4 -> null;
                default -> throw new IllegalStateException("Unhandled randomized case");
            };

            if (fetchSourceContext != null && fetchSourceContext.fetchSource()) {
                String[] includes = null;
                String[] excludes = null;
                if (randomBoolean()) {
                    // Randomly include a non-existent field to test explicit inclusion handling
                    String field = randomBoolean() ? InferenceMetadataFieldsMapper.NAME : randomIdentifier();
                    includes = new String[] { field };
                }
                if (randomBoolean()) {
                    // Randomly exclude a non-existent field to test implicit inclusion handling
                    String field = randomBoolean() ? InferenceMetadataFieldsMapper.NAME : randomIdentifier();
                    excludes = new String[] { field };
                }

                if (includes != null || excludes != null) {
                    fetchSourceContext = FetchSourceContext.of(
                        fetchSourceContext.fetchSource(),
                        fetchSourceContext.excludeVectors(),
                        fetchSourceContext.excludeInferenceFields(),
                        includes,
                        excludes
                    );
                }
            }

            return fetchSourceContext;
        }
    }
}
