/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockLoaderStoredFieldsFromLeafLoader;
import org.elasticsearch.index.mapper.DummyBlockLoaderContext;
import org.elasticsearch.index.mapper.InferenceMetadataFieldsMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldContent;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper.SemanticTextFieldType;
import org.elasticsearch.xpack.inference.queries.FullyQualifiedInferenceId;
import org.elasticsearch.xpack.inference.queries.InterceptedInferenceMatchQueryBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/** Checks that the semantic chunks block loader returns the chunks the DSL {@code semantic} highlighter picks. */
public class SemanticChunksBlockLoaderTests extends ChunkScoringTestCase {
    private static final String FIELD = "chunked";
    private static final String TEXT = "one two three four";
    private static final int NUM_DOCS = 2;

    public void testDenseFloat() throws IOException {
        var mapperService = createDefaultMapperService(false);
        assertMatchesDsl(mapperService, ownTextSampleDoc(SEMANTIC_FIELD_E5), SEMANTIC_FIELD_E5, denseFixtureResults(), 66);
    }

    public void testSparse() throws IOException {
        var mapperService = createDefaultMapperService(false);
        assertMatchesDsl(mapperService, ownTextSampleDoc(SEMANTIC_FIELD_ELSER), SEMANTIC_FIELD_ELSER, sparseFixtureResults(), 66);
    }

    public void testDenseByte() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("byte", null)));
        BytesReference doc = smallDoc("byte", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [-3, 4, -1, 2] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [0, 0, 5, 5] }""");

        assertMatchesDsl(mapperService, doc, FIELD, denseResults(1, 1, 2, 3), 4);
    }

    /** Chunks with equal scores come back in the order they have in the text, whichever {@code order} asks for. */
    public void testChunksWithEqualScoresKeepTheirPosition() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference doc = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [1, 0, 0, 0] }""");
        var results = denseResults(1, 0.1, 0, 0);

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            assertThat(load(mapperService, indexed, results, 2, true), equalTo(List.of(List.of("one", "three"))));
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(List.of(List.of("one", "three", "four"))));
            assertThat(load(mapperService, indexed, results, 4, true), equalTo(List.of(List.of("one", "three", "four", "two"))));
            assertThat(load(mapperService, indexed, results, 4, false), equalTo(List.of(List.of("one", "two", "three", "four"))));
        });
        assertMatchesDsl(mapperService, doc, FIELD, results, 4);
    }

    public void testDocumentWithoutTheFieldIsNull() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference withChunks = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] }""");
        BytesReference without = new BytesArray("{ \"other\": \"nothing to score\" }");

        withSegments(mapperService, List.of(List.of(without, withChunks, without)), indexed -> {
            var rows = load(mapperService, indexed, denseResults(1, 0, 0, 0), 3, true);
            assertThat(rows.get(0), nullValue());
            assertThat(rows.get(1), equalTo(List.of("one", "two")));
            assertThat(rows.get(2), nullValue());
        });
    }

    /** Where the DSL has no scoring query it returns no snippets, so the row is null instead of holding unscored chunks. */
    public void testNoScoringQueryGivesNull() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("byte", "flat")));
        BytesReference doc = smallDoc("byte", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] }""");
        var results = denseResults(1, 1, 2, 3);

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertThat(dslLeafQueries(indexed.context(), semanticFieldType(mapperService, FIELD), results), empty());
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(Collections.nCopies(NUM_DOCS, null)));
        });
    }

    /** Rows of several segments, read last to first with one reader per segment. */
    public void testSeveralSegmentsAndRowsReadOutOfOrder() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference first = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [0, 0, 1, 0] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [0, 0, 0, 1] }""");
        BytesReference second = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [0, 0, 0, 1] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [0, 0, 1, 0] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [1, 0, 0, 0] }""");
        var results = denseResults(1, 0.5, 0.25, 0);

        withSegments(mapperService, List.of(List.of(first, second), List.of(first), List.of(second, first)), indexed -> {
            List<List<String>> inOrder = load(mapperService, indexed, results, 2, true);
            List<ParentDoc> reversed = new ArrayList<>(indexed.parents());
            Collections.reverse(reversed);
            List<List<String>> outOfOrder = new ArrayList<>(load(mapperService, indexed, FIELD, results, 2, true, reversed));
            Collections.reverse(outOfOrder);

            assertThat(outOfOrder, equalTo(inOrder));
            assertThat(inOrder, equalTo(dslRows(mapperService, indexed, FIELD, results, 2, true)));
            assertThat(inOrder.get(0), equalTo(List.of("one", "two")));
            assertThat(inOrder.get(1), equalTo(List.of("four", "three")));
        });
    }

    /**
     * Ingest keys the chunks of a {@code semantic_text} multi-field by its parent's path in {@code _source}, not by the multi-field's own
     * name. They are still its own chunks. A multi-field cannot declare {@code copy_to} itself; its parent can be a {@code copy_to}
     * target, but is not one here.
     */
    public void testMultiFieldKeepsItsOwnChunks() throws IOException {
        String multiField = "article.semantic";
        var mapperService = createMapperService(
            false,
            toJson(
                Map.of(
                    "_doc",
                    Map.of("properties", Map.of("article", Map.of("type", "text", "fields", Map.of("semantic", denseField("float", null)))))
                )
            )
        );
        BytesReference doc = doc("article", multiField, "float-endpoint", denseModelSettings("float"), chunksWithBest(0));
        var results = denseResults(1, 0.5, 0.25, 0);
        assertThat(
            chunksLoader(mapperService, multiField, results, 2, true).rowStrideStoredFieldSpec()
                .merge(StoredFieldsSpec.withSourcePaths(mapperService.getIndexSettings().getIgnoredSourceFormat(), Set.of("other")))
                .sourcePaths(),
            equalTo(Set.of("article", "other"))
        );

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertThat(
                load(mapperService, indexed, multiField, results, 2, true, indexed.parents()),
                equalTo(rows(NUM_DOCS, "one", "two"))
            );
        });
        assertMatchesDsl(mapperService, doc, multiField, results, 4);
    }

    /**
     * The loader only returns the field's own chunks, so binary original values need no source even when the mapping also has
     * {@code copy_to} sources.
     */
    public void testOriginalValuesFromDocValuesNeedNoSource() throws IOException {
        Settings synthetic = Settings.builder()
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC)
            .build();
        var results = denseResults(1, 0.5, 0.25, 0);
        for (boolean copyTo : new boolean[] { false, true }) {
            Map<String, Object> properties = new LinkedHashMap<>();
            properties.put(FIELD, denseField("float", null));
            if (copyTo) {
                properties.put("copied", Map.of("type", "text", "copy_to", FIELD));
            }
            var mapperService = createMapperService(synthetic, toJson(Map.of("_doc", Map.of("properties", properties))));
            withIndexedDocs(mapperService, smallDoc("float", chunksWithBest(0)), NUM_DOCS, indexed -> {
                assertThat(
                    chunksLoader(mapperService, FIELD, results, 2, true).rowStrideStoredFieldSpec(),
                    equalTo(StoredFieldsSpec.NO_REQUIREMENTS)
                );
                assertThat(
                    load(mapperService, indexed, FIELD, results, 2, true, indexed.parents(), false),
                    equalTo(rows(NUM_DOCS, "one", "two"))
                );
                assertThat(dslRows(mapperService, indexed, FIELD, results, 2, true), equalTo(rows(NUM_DOCS, "one", "two")));
            });
        }
    }

    /**
     * Copied chunks are skipped, and do not take a slot from the field's own chunks even when they score best. With synthetic source
     * the loader reads no {@code _source} at all, which is only safe because copied chunks are skipped.
     */
    public void testCopiedChunksAreSkipped() throws IOException {
        String mapping = toJson(
            Map.of(
                "_doc",
                Map.of("properties", Map.of("title", Map.of("type", "text", "copy_to", FIELD), FIELD, denseField("float", null)))
            )
        );
        BytesReference doc = new BytesArray(Strings.format("""
            {
              "title": "red green blue black",
              "%s": "%s",
              "_inference_fields": { "%s": { "inference": {
                "inference_id": "float-endpoint",
                "model_settings": %s,
                "chunks": {
                  "%s": [
                    { "start_offset": 0, "end_offset": 3, "embeddings": [0, 1, 0, 0] },
                    { "start_offset": 4, "end_offset": 7, "embeddings": [0.5, 0.5, 0, 0] }
                  ],
                  "title": [ { "start_offset": 10, "end_offset": 14, "embeddings": [1, 0, 0, 0] } ]
                }
              } } }
            }""", FIELD, TEXT, FIELD, denseModelSettings("float"), FIELD));
        Settings synthetic = Settings.builder()
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC)
            .build();
        for (boolean syntheticSource : new boolean[] { false, true }) {
            var mapperService = syntheticSource ? createMapperService(synthetic, mapping) : createMapperService(false, mapping);
            withIndexedDocs(mapperService, doc, 1, indexed -> {
                List<List<String>> rows = load(
                    mapperService,
                    indexed,
                    FIELD,
                    denseResults(1, 0, 0, 0),
                    2,
                    true,
                    indexed.parents(),
                    syntheticSource == false
                );
                assertThat("synthetic source=" + syntheticSource, rows, equalTo(rows(1, "two", "one")));
            });
        }
    }

    /**
     * Sparse token pruning compares a token with the whole shard. In the second segment's parent the two chunks differ only in a token
     * that the shard keeps and that segment alone would prune, so the top chunk shows which statistics the loader used.
     */
    public void testSparsePruningUsesTheStatisticsOfTheWholeShard() throws IOException {
        Map<String, Object> sparse = new LinkedHashMap<>();
        sparse.put("type", "semantic_text");
        sparse.put("inference_id", ".elser-2-elasticsearch");
        sparse.put("model_settings", Map.of("task_type", "sparse_embedding"));
        sparse.put(
            "index_options",
            Map.of(
                "sparse_vector",
                Map.of("prune", true, "pruning_config", Map.of("tokens_freq_ratio_threshold", 1, "tokens_weight_threshold", 0.5))
            )
        );
        var mapperService = createMapperService(false, mapping(sparse));
        String settings = """
            { "task_type": "sparse_embedding" }""";
        // In this segment "two" scores higher only through the token "target"
        BytesReference withTarget = doc(FIELD, FIELD, ".elser-2-elasticsearch", settings, """
            { "start_offset": 0, "end_offset": 3, "embeddings": { "anchor": 1.0, "target": 0.2 } },
            { "start_offset": 4, "end_offset": 7, "embeddings": { "anchor": 0.9, "target": 1.0 } }""");
        BytesReference withoutTarget = doc(FIELD, FIELD, ".elser-2-elasticsearch", settings, """
            { "start_offset": 0, "end_offset": 3, "embeddings": { "anchor": 1.0 } },
            { "start_offset": 4, "end_offset": 7, "embeddings": { "anchor": 1.0 } }""");
        var results = new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken("anchor", 1f), new WeightedToken("target", 0.4f)),
            false
        );

        withSegments(mapperService, List.of(List.of(withTarget), List.of(withoutTarget)), indexed -> {
            List<List<String>> expected = List.of(List.of("two"), List.of("one"));
            assertThat(dslRows(mapperService, indexed, FIELD, results, 1, true), equalTo(expected));
            assertThat(load(mapperService, indexed, results, 1, true), equalTo(expected));
        });
    }

    /**
     * Sparse token pruning reads the term statistics of every segment of the shard, and ES|QL builds a reader for every segment, so the
     * loader builds its scoring query once and the readers of the other segments reuse it. Counts the lookups of the embeddings' terms
     * while the readers are built: the first build reads every segment, the others read nothing.
     */
    public void testScoringQueryIsBuiltOncePerShard() throws IOException {
        // Without index_options a sparse field prunes tokens
        var mapperService = createMapperService(
            false,
            mapping(
                Map.of(
                    "type",
                    "semantic_text",
                    "inference_id",
                    ".elser-2-elasticsearch",
                    "model_settings",
                    Map.of("task_type", "sparse_embedding")
                )
            )
        );
        String settings = """
            { "task_type": "sparse_embedding" }""";
        BytesReference doc = doc(FIELD, FIELD, ".elser-2-elasticsearch", settings, """
            { "start_offset": 0, "end_offset": 3, "embeddings": { "anchor": 1.0, "target": 0.2 } },
            { "start_offset": 4, "end_offset": 7, "embeddings": { "anchor": 0.9, "target": 1.0 } }""");
        var results = new TextExpansionResults(
            DEFAULT_RESULTS_FIELD,
            List.of(new WeightedToken("anchor", 1f), new WeightedToken("target", 0.4f)),
            false
        );
        String embeddings = semanticFieldType(mapperService, FIELD).getEmbeddingsField().fullPath();
        int numSegments = between(5, 20);
        List<List<String>> expected = rows(numSegments, "two", "one");

        withSegments(mapperService, Collections.nCopies(numSegments, List.of(doc)), indexed -> {
            AtomicLong lookups = new AtomicLong();
            // Not closed: that would close the index's reader, which withSegments closes
            var counting = new TermsLookupCountingReader((DirectoryReader) indexed.searcher().getIndexReader(), embeddings, lookups);
            BlockLoader loader = chunksLoader(mapperService, FIELD, results, 2, true);
            long firstBuild = -1;
            for (LeafReaderContext leaf : counting.leaves()) {
                try (var reader = loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), leaf)) {
                    assertThat("every segment has chunks to score", reader, not(sameInstance(ConstantNull.ROW_READER)));
                }
                if (firstBuild == -1) {
                    firstBuild = lookups.get();
                }
            }
            assertThat("pruning reads the statistics of every segment", firstBuild, greaterThanOrEqualTo((long) numSegments));
            assertThat("the other segments reuse the query", lookups.get(), equalTo(firstBuild));

            // Another top-level reader over the same index shares the first one's cache key, as the security wrappers do, but may have
            // other statistics, so it gets a query of its own
            var other = new TermsLookupCountingReader((DirectoryReader) indexed.searcher().getIndexReader(), embeddings, lookups);
            assertThat(other.getReaderCacheHelper().getKey(), sameInstance(counting.getReaderCacheHelper().getKey()));
            try (var reader = loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), other.leaves().getFirst())) {
                assertThat(reader, not(sameInstance(ConstantNull.ROW_READER)));
            }
            assertThat("another top-level reader rebuilds the query", lookups.get(), equalTo(2 * firstBuild));

            assertThat(load(mapperService, indexed, results, 2, true), equalTo(expected));
            assertThat(dslRows(mapperService, indexed, FIELD, results, 2, true), equalTo(expected));
        });
        // The same documents in a single segment have the same statistics, so the same chunks
        withIndexedDocs(mapperService, doc, numSegments, indexed -> {
            assertThat(load(mapperService, indexed, results, 2, true), equalTo(expected));
        });
    }

    /** Counts the lookups of one field's terms, through which Lucene reads every term statistic of the field. */
    private static class TermsLookupCountingReader extends FilterDirectoryReader {
        private final String field;
        private final AtomicLong lookups;

        TermsLookupCountingReader(DirectoryReader reader, String field, AtomicLong lookups) throws IOException {
            super(reader, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader leaf) {
                    return new FilterLeafReader(leaf) {
                        @Override
                        public Terms terms(String name) throws IOException {
                            if (name.equals(field)) {
                                lookups.incrementAndGet();
                            }
                            return super.terms(name);
                        }

                        @Override
                        public CacheHelper getCoreCacheHelper() {
                            // The bit set cache finds a segment's parents by this key
                            return in.getCoreCacheHelper();
                        }

                        @Override
                        public CacheHelper getReaderCacheHelper() {
                            return in.getReaderCacheHelper();
                        }
                    };
                }
            });
            this.field = field;
            this.lookups = lookups;
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new TermsLookupCountingReader(in, field, lookups);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }

    /** A deleted parent, with its chunks, between two live ones: the live parents must not see its chunks. */
    public void testDeletedParentBetweenLiveParents() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference first = smallDoc("float", chunksWithBest(0));
        BytesReference deleted = smallDoc("float", chunksWithBest(3));
        BytesReference last = smallDoc("float", chunksWithBest(2));
        var results = denseResults(1, 0, 0, 0);

        withSegments(mapperService, List.of(List.of(first, deleted, last)), Set.of(1), indexed -> {
            assertThat(indexed.parents(), hasSize(2));
            List<List<String>> expected = List.of(List.of("one"), List.of("three"));
            assertThat(dslRows(mapperService, indexed, FIELD, results, 1, true), equalTo(expected));
            assertThat(load(mapperService, indexed, results, 1, true), equalTo(expected));
            assertThat(load(mapperService, indexed, results, 100, false).get(1), equalTo(List.of("one", "two", "three", "four")));
        });
    }

    public void testLegacyFormatIsNullWithAWarning() throws IOException {
        var mapperService = createMapperService(true, mapping(denseField("float", null)));
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(FIELD);
        assertTrue(fieldType.useLegacyFormat());
        List<String> warnings = new ArrayList<>();
        var config = chunksConfig(3, true, null);

        assertSame(
            ConstantNull.INSTANCE,
            fieldType.blockLoader(blockLoaderContext(mapperService, config, (type, message) -> warnings.add(message)))
        );
        assertThat(
            warnings,
            equalTo(
                List.of(
                    "Chunk loading returns null for index ["
                        + mapperService.index().getName()
                        + "]: it uses the legacy semantic_text format. Reindex it to get stored chunks."
                )
            )
        );
        assertSame(ConstantNull.INSTANCE, fieldType.blockLoader(blockLoaderContext(mapperService, config, null)));
    }

    /**
     * With {@code _source} disabled the field's text is kept nowhere, unless synthetic source also keeps it in doc values. There is no
     * text to cut the chunks out of, so every row is null with a warning, as for the legacy format, instead of the query failing.
     */
    public void testSourceDisabledIsNullWithAWarning() throws IOException {
        String mapping = toJson(
            Map.of("_doc", Map.of("_source", Map.of("enabled", false), "properties", Map.of(FIELD, denseField("float", null))))
        );
        var mapperService = createMapperService(Settings.EMPTY, mapping);
        assertFalse(mapperService.mappingLookup().isSourceEnabled());
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(FIELD);
        List<String> warnings = new ArrayList<>();
        BlockLoader loader = fieldType.blockLoader(
            blockLoaderContext(mapperService, chunksConfig(2, true, null), (type, message) -> warnings.add(message))
        );

        assertSame(ConstantNull.INSTANCE, loader);
        assertThat(
            warnings,
            equalTo(
                List.of(
                    "Chunk loading returns null for ["
                        + FIELD
                        + "] in index ["
                        + mapperService.index().getName()
                        + "]: the index has _source disabled, so it does not keep the field's text. "
                        + "Index the documents with _source enabled to get chunks."
                )
            )
        );
        withIndexedDocs(mapperService, smallDoc("float", chunksWithBest(0)), NUM_DOCS, indexed -> {
            for (ParentDoc parent : indexed.parents()) {
                try (var reader = loader.columnAtATimeReader(parent.leaf()).apply(newLimitedBreaker(ByteSizeValue.ofMb(1)))) {
                    var block = (TestBlock) reader.read(TestBlock.factory(), TestBlock.docs(parent.localDocId()), 0, false);
                    assertThat(block.get(0), nullValue());
                }
            }
        });

        // Synthetic source keeps the text in doc values too, so there the chunks load even with _source disabled
        Settings synthetic = Settings.builder()
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC)
            .build();
        var syntheticMapperService = createMapperService(synthetic, mapping);
        assertFalse(syntheticMapperService.mappingLookup().isSourceEnabled());
        withIndexedDocs(syntheticMapperService, smallDoc("float", chunksWithBest(0)), NUM_DOCS, indexed -> {
            assertThat(
                load(syntheticMapperService, indexed, FIELD, denseResults(1, 0, 0, 0), 2, true, indexed.parents(), false),
                equalTo(rows(NUM_DOCS, "one", "two"))
            );
        });
    }

    /** Indexed chunks can survive filtering the original text out of stored source. */
    public void testSourceExcludesFieldIsNullWithAWarning() throws IOException {
        assertSourceExcludesIsNullWithAWarning(FIELD, FIELD, Map.of(FIELD, denseField("float", null)));
    }

    /** A multi-field reads its parent's source path, so excluding the parent also removes its original text. */
    public void testSourceExcludesMultiFieldParentIsNullWithAWarning() throws IOException {
        assertSourceExcludesIsNullWithAWarning(
            "article",
            "article.semantic",
            Map.of("article", Map.of("type", "text", "fields", Map.of("semantic", denseField("float", null))))
        );
    }

    private void assertSourceExcludesIsNullWithAWarning(String sourceField, String fieldName, Map<String, Object> properties)
        throws IOException {
        BytesReference document = doc(sourceField, fieldName, "float-endpoint", denseModelSettings("float"), chunksWithBest(0));
        var results = denseResults(1, 0.5, 0.25, 0);
        var ordinary = createMapperService(false, toJson(Map.of("_doc", Map.of("properties", properties))));
        withIndexedDocs(ordinary, document, NUM_DOCS, indexed -> {
            assertThat(load(ordinary, indexed, fieldName, results, 2, true, indexed.parents()), equalTo(rows(NUM_DOCS, "one", "two")));
        });

        var excluded = createMapperService(
            Settings.EMPTY,
            XContentFactory.jsonBuilder()
                .map(Map.of("_doc", Map.of("_source", Map.of("excludes", List.of(sourceField)), "properties", properties)))
        );
        assertTrue(excluded.mappingLookup().isSourceEnabled());
        List<String> warnings = new ArrayList<>();
        BlockLoader loader = chunksLoader(excluded, fieldName, results, 2, true, (type, message) -> warnings.add(message));
        withIndexedDocs(excluded, document, NUM_DOCS, indexed -> {
            assertThat(load(excluded, loader, indexed.parents(), true), equalTo(Collections.nCopies(NUM_DOCS, null)));
            assertThat(
                load(excluded, indexed, fieldName, results, 2, true, indexed.parents()),
                equalTo(Collections.nCopies(NUM_DOCS, null))
            );
        });
        assertThat(
            warnings,
            equalTo(Collections.nCopies(NUM_DOCS, "Chunk loading returns null for [" + fieldName + "]: its original text is missing"))
        );
    }

    /** Missing original text is recoverable, but an invalid offset into present text still signals inconsistent indexed data. */
    public void testInvalidOffsetsStillFail() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference document = smallDoc("float", """
            { "start_offset": 0, "end_offset": 19, "embeddings": [1, 0, 0, 0] }""");
        withIndexedDocs(mapperService, document, 1, indexed -> {
            var error = expectThrows(IllegalStateException.class, () -> load(mapperService, indexed, denseResults(1, 0, 0, 0), 1, true));
            assertThat(error.getMessage(), containsString("cannot resolve the text of chunk [0, 19]"));
            assertTrue(error.getCause() instanceof IndexOutOfBoundsException);
        });
    }

    /**
     * On an index created before {@link IndexVersions#SEMANTIC_FIELD_TYPE}, an empty value indexed before
     * https://github.com/elastic/elasticsearch/pull/123763 has a zero-length chunk at {@code [0, 0]}, whose text can't be resolved. It
     * scores best but takes no slot, so the row is null without a warning, as for an empty value indexed later, which gets no chunk.
     */
    public void testEmptyChunkOfAnEmptyValueIsSkipped() throws IOException {
        assertEmptyChunksAreSkipped("\"\"", """
            { "start_offset": 0, "end_offset": 0, "embeddings": [1, 0, 0, 0] }""", null);
    }

    /**
     * Same as {@link #testEmptyChunkOfAnEmptyValueIsSkipped}, for an empty value after another one, whose chunk is at {@code [10, 10]}. It
     * scores best, and the next best chunk takes its slot.
     */
    public void testEmptyChunkAfterAnotherValueIsSkipped() throws IOException {
        assertEmptyChunksAreSkipped("[ \"some text\", \"\" ]", """
            { "start_offset": 0, "end_offset": 9, "embeddings": [0, 1, 0, 0] },
            { "start_offset": 10, "end_offset": 10, "embeddings": [1, 0, 0, 0] }""", List.of("some text"));
    }

    /**
     * Indices created on or after {@link IndexVersions#SEMANTIC_FIELD_TYPE} read {@code [0, 0]} as an input index, not as offsets, so the
     * chunk isn't skipped. A {@code semantic_text} value never has an input index, so it still fails as inconsistent data.
     */
    public void testZeroLengthChunkOfACurrentIndexStillFails() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference document = smallDoc("float", """
            { "start_offset": 0, "end_offset": 0, "embeddings": [1, 0, 0, 0] }""");
        withIndexedDocs(mapperService, document, 1, indexed -> {
            var error = expectThrows(IllegalStateException.class, () -> load(mapperService, indexed, denseResults(1, 0, 0, 0), 1, true));
            assertThat(error.getMessage(), containsString("cannot resolve the text of chunk [-1, -1]"));
            assertThat(error.getCause(), instanceOf(IllegalArgumentException.class));
        });
    }

    /**
     * Loads documents whose field holds {@code value} (JSON) with the given {@code chunks} (JSON objects), from an index created before
     * {@link IndexVersions#SEMANTIC_FIELD_TYPE}, with stored and synthetic {@code _source}, one and three chunks, and both orders. The DSL
     * highlighter fails when it returns such a chunk, so there is nothing to compare with.
     */
    private void assertEmptyChunksAreSkipped(String value, String chunks, List<String> expected) throws IOException {
        BytesReference doc = new BytesArray(Strings.format("""
            {
              "%s": %s,
              "_inference_fields": { "%s": { "inference": {
                "inference_id": "float-endpoint",
                "model_settings": %s,
                "chunks": { "%s": [ %s ] }
              } } }
            }""", FIELD, value, FIELD, denseModelSettings("float"), FIELD, chunks));
        var results = denseResults(1, 0, 0, 0);
        for (boolean syntheticSource : new boolean[] { false, true }) {
            var mapperService = createPreSemanticFieldTypeMapperService(syntheticSource, mapping(denseField("float", null)));
            withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
                for (int numChunks : new int[] { 1, 3 }) {
                    for (boolean scoreOrder : new boolean[] { true, false }) {
                        String description = "synthetic source=" + syntheticSource + " num_chunks=" + numChunks + " score=" + scoreOrder;
                        List<String> warnings = new ArrayList<>();
                        BlockLoader loader = chunksLoader(
                            mapperService,
                            FIELD,
                            results,
                            numChunks,
                            scoreOrder,
                            (type, message) -> warnings.add(message)
                        );
                        assertThat(
                            description,
                            load(mapperService, loader, indexed.parents(), true),
                            equalTo(Collections.nCopies(NUM_DOCS, expected))
                        );
                        assertThat(description, warnings, empty());
                    }
                }
            });
        }
    }

    /**
     * A new-format index created on a 9.x or 8.x version before {@link IndexVersions#SEMANTIC_FIELD_TYPE}, which reads a chunk's
     * {@code [0, 0]} offsets as they are instead of as the marker of an input index.
     */
    private MapperService createPreSemanticFieldTypeMapperService(boolean syntheticSource, String mappings) throws IOException {
        IndexVersion version = randomBoolean()
            ? IndexVersionUtils.randomVersionBetween(
                IndexVersions.INFERENCE_METADATA_FIELDS,
                IndexVersionUtils.getPreviousVersion(IndexVersions.SEMANTIC_FIELD_TYPE)
            )
            : IndexVersionUtils.randomVersionBetween(
                IndexVersions.INFERENCE_METADATA_FIELDS_BACKPORT,
                IndexVersionUtils.getPreviousVersion(IndexVersions.UPGRADE_TO_LUCENE_10_0_0)
            );
        Settings.Builder settings = Settings.builder()
            .put(IndexMetadata.SETTING_INDEX_VERSION_CREATED.getKey(), version)
            .put(InferenceMetadataFieldsMapper.USE_LEGACY_SEMANTIC_TEXT_FORMAT.getKey(), false);
        if (syntheticSource) {
            settings.put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC);
        }
        MapperService mapperService = createMapperService(version, settings.build(), mapping(b -> {}));
        merge(mapperService, mappings);
        assertFalse(((SemanticTextFieldType) mapperService.mappingLookup().getFieldType(FIELD)).useLegacyFormat());
        return mapperService;
    }

    public void testReaderIsNotReusedOnAnotherThread() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference doc = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] }""");

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 1, true);
            try (var reader = loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), indexed.parents().getFirst().leaf())) {
                assertTrue(reader.canReuse(0));
                AtomicBoolean reusableElsewhere = new AtomicBoolean(true);
                Thread other = new Thread(() -> reusableElsewhere.set(reader.canReuse(0)));
                other.start();
                safeJoin(other);
                assertFalse(reusableElsewhere.get());
            }
        });
    }

    public void testLoaderDescription() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        var results = denseResults(1, 0, 0, 0);

        BlockLoader byScore = chunksLoader(mapperService, FIELD, results, 3, true);
        assertThat(byScore.toString(), equalTo("SemanticChunksBlockLoader[" + FIELD + ", 3, score]"));
        assertThat(
            chunksLoader(mapperService, FIELD, results, 5, false).toString(),
            equalTo("SemanticChunksBlockLoader[" + FIELD + ", 5, none]")
        );
        assertNull(byScore.columnAtATimeReader(null));
        assertThat(
            "only the field's original values are needed from _source",
            byScore.rowStrideStoredFieldSpec(),
            equalTo(StoredFieldsSpec.withSourcePaths(mapperService.getIndexSettings().getIgnoredSourceFormat(), Set.of(FIELD)))
        );
    }

    public void testLoaderNeedsAResolvedQuery() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference doc = smallDoc("float", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 0, 0, 0] }""");
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(FIELD);
        BlockLoader unresolved = fieldType.blockLoader(blockLoaderContext(mapperService, chunksConfig(3, true, null), null));

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            var e = expectThrows(
                IllegalStateException.class,
                () -> unresolved.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), indexed.parents().getFirst().leaf())
            );
            assertThat(e.getMessage(), containsString("no resolved query"));
        });
    }

    public void testOnlyTheChunksConfigIsSupported() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        var fieldType = mapperService.mappingLookup().getFieldType(FIELD);
        var preference = MappedFieldType.FieldExtractPreference.NONE;
        var otherConfig = new BlockLoaderFunctionConfig.JustFunction(BlockLoaderFunctionConfig.Function.LENGTH);

        assertTrue(fieldType.supportsBlockLoaderConfig(chunksConfig(3, true, null), preference));
        assertFalse(fieldType.supportsBlockLoaderConfig(otherConfig, preference));
    }

    /** Compares the loader with the DSL for several {@code num_chunks} and both orders; {@code chunksPerDoc} guards against empty rows. */
    private void assertMatchesDsl(
        MapperService mapperService,
        BytesReference doc,
        String fieldName,
        InferenceResults results,
        int chunksPerDoc
    ) throws IOException {
        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            for (int numChunks : new int[] { 1, 3, 100 }) {
                for (boolean scoreOrder : new boolean[] { true, false }) {
                    List<List<String>> expected = dslRows(mapperService, indexed, fieldName, results, numChunks, scoreOrder);
                    List<List<String>> actual = load(mapperService, indexed, fieldName, results, numChunks, scoreOrder, indexed.parents());
                    String description = "[" + fieldName + "] num_chunks=" + numChunks + " score order=" + scoreOrder;
                    assertThat(description, expected.getFirst(), hasSize(Math.min(numChunks, chunksPerDoc)));
                    assertThat(description, actual, equalTo(expected));
                }
            }
        });
    }

    private List<List<String>> load(MapperService mapperService, IndexedDocs indexed, InferenceResults results, int k, boolean score)
        throws IOException {
        return load(mapperService, indexed, FIELD, results, k, score, indexed.parents());
    }

    private List<List<String>> load(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean scoreOrder,
        List<ParentDoc> parents
    ) throws IOException {
        return load(mapperService, indexed, fieldName, results, numChunks, scoreOrder, parents, true);
    }

    /**
     * Reads the parents in the given order, one reader per segment; each entry is a row's chunk texts or {@code null}. Without
     * {@code sourceAllowed} reading the {@code _source} fails the test.
     */
    private List<List<String>> load(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean scoreOrder,
        List<ParentDoc> parents,
        boolean sourceAllowed
    ) throws IOException {
        BlockLoader loader = chunksLoader(mapperService, fieldName, results, numChunks, scoreOrder);
        return load(mapperService, loader, parents, sourceAllowed);
    }

    private List<List<String>> load(MapperService mapperService, BlockLoader loader, List<ParentDoc> parents, boolean sourceAllowed)
        throws IOException {
        Map<LeafReaderContext, BlockLoader.RowStrideReader> readers = new IdentityHashMap<>();
        Map<LeafReaderContext, BlockLoaderStoredFieldsFromLeafLoader> storedFields = new IdentityHashMap<>();
        List<List<String>> rows = new ArrayList<>();
        try {
            for (ParentDoc parent : parents) {
                LeafReaderContext leaf = parent.leaf();
                if (readers.containsKey(leaf) == false) {
                    readers.put(leaf, loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(100)), leaf));
                    storedFields.put(leaf, storedFields(mapperService, leaf, sourceAllowed));
                }
                BlockLoaderStoredFieldsFromLeafLoader fields = storedFields.get(leaf);
                fields.advanceTo(parent.localDocId());
                BlockLoader.Builder builder = loader.builder(TestBlock.factory(), 1);
                readers.get(leaf).read(parent.localDocId(), fields, builder);
                rows.add(texts(((TestBlock) builder.build()).get(0)));
            }
        } finally {
            readers.values().forEach(BlockLoader.RowStrideReader::close);
        }
        return rows;
    }

    /** The highlighter's steps, as {@code SemanticTextHighlighter} runs them. */
    private List<List<String>> dslRows(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean scoreOrder
    ) throws IOException {
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        List<Query> queries = dslLeafQueries(indexed.context(), fieldType, results);
        List<List<String>> rows = new ArrayList<>();
        for (ParentDoc parent : indexed.parents()) {
            List<OffsetAndScore> chunks = queries.isEmpty()
                ? List.of()
                : SemanticTextChunkUtils.extractOffsetAndScores(
                    indexed.context(),
                    parent.leaf().reader(),
                    fieldType,
                    parent.localDocId(),
                    queries
                );
            if (chunks.isEmpty()) {
                rows.add(null);
                continue;
            }
            chunks.sort(Comparator.comparingDouble(OffsetAndScore::score).reversed());
            int size = Math.min(chunks.size(), numChunks);
            if (scoreOrder == false) {
                chunks = chunks.subList(0, size);
                chunks.sort(Comparator.comparingInt(OffsetAndScore::index));
            }
            BlockLoaderStoredFieldsFromLeafLoader fields = storedFields(mapperService, parent.leaf(), true);
            fields.advanceTo(parent.localDocId());
            var content = SemanticFieldContent.load(fieldType, indexed.context(), parent.leaf(), fields.source(), parent.localDocId());
            List<String> texts = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                texts.add((String) content.resolve(chunks.get(i).offset()));
            }
            rows.add(texts);
        }
        return rows;
    }

    private static BlockLoaderStoredFieldsFromLeafLoader storedFields(
        MapperService mapperService,
        LeafReaderContext leaf,
        boolean sourceAllowed
    ) throws IOException {
        SourceLoader sourceLoader = mapperService.mappingLookup().newSourceLoader(null, SourceFieldMetrics.NOOP, null);
        StoredFieldsSpec spec = new StoredFieldsSpec(true, false, sourceLoader.requiredStoredFields());
        var storedFieldLoader = StoredFieldLoader.fromSpec(spec).getLoader(leaf, null);
        var leafSourceLoader = sourceLoader.leaf(leaf, null);
        if (sourceAllowed) {
            return new BlockLoaderStoredFieldsFromLeafLoader(storedFieldLoader, leafSourceLoader);
        }
        return new BlockLoaderStoredFieldsFromLeafLoader(storedFieldLoader, leafSourceLoader) {
            @Override
            public Source source() {
                throw new AssertionError("the loader must not read _source");
            }
        };
    }

    private static List<String> texts(Object block) {
        if (block == null) {
            return null;
        }
        if (block instanceof BytesRef single) {
            return List.of(single.utf8ToString());
        }
        return ((List<?>) block).stream().map(value -> ((BytesRef) value).utf8ToString()).toList();
    }

    private BlockLoader chunksLoader(
        MapperService mapperService,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean score
    ) {
        return chunksLoader(mapperService, fieldName, results, numChunks, score, null);
    }

    private BlockLoader chunksLoader(
        MapperService mapperService,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean score,
        Warnings warnings
    ) {
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(fieldName);
        QueryBuilder rewritten = new InterceptedInferenceMatchQueryBuilder(
            new MatchQueryBuilder(fieldName, "query"),
            Map.of(new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, fieldType.getSearchInferenceId()), results)
        );
        return fieldType.blockLoader(blockLoaderContext(mapperService, chunksConfig(numChunks, score, rewritten), warnings));
    }

    private static SemanticChunks chunksConfig(int numChunks, boolean scoreOrder, QueryBuilder rewritten) {
        return new SemanticChunks(numChunks, scoreOrder, null, "query", rewritten, null);
    }

    private static BlockLoaderContext blockLoaderContext(MapperService mapperService, SemanticChunks config, Warnings warnings) {
        return new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService) {
            @Override
            public BlockLoaderFunctionConfig blockLoaderFunctionConfig() {
                return config;
            }

            @Override
            public Warnings warnings() {
                return warnings;
            }
        };
    }

    private static MlDenseEmbeddingResults denseResults(double... values) {
        return new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, values, false);
    }

    /** A {@code text_embedding} field of 4 dimensions whose endpoint is named after the element type. */
    private static Map<String, Object> denseField(String elementType, String indexOptionsType) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("type", "semantic_text");
        field.put("inference_id", elementType + "-endpoint");
        field.put(
            "model_settings",
            Map.of("task_type", "text_embedding", "dimensions", 4, "similarity", "cosine", "element_type", elementType)
        );
        if (indexOptionsType != null) {
            field.put("index_options", Map.of("dense_vector", Map.of("type", indexOptionsType)));
        }
        return field;
    }

    private static String mapping(Map<String, Object> field) throws IOException {
        return toJson(Map.of("_doc", Map.of("properties", Map.of("other", Map.of("type", "text"), FIELD, field))));
    }

    /** A document whose {@link #FIELD} holds {@link #TEXT}, split into the given chunks, a list of JSON objects. */
    private static BytesReference smallDoc(String elementType, String chunks) {
        return doc(FIELD, FIELD, elementType + "-endpoint", denseModelSettings(elementType), chunks);
    }

    private static String denseModelSettings(String elementType) {
        return Strings.format("""
            { "task_type": "text_embedding", "dimensions": 4, "similarity": "cosine", "element_type": "%s" }""", elementType);
    }

    /** The four chunks of {@link #TEXT}, in which only the one at {@code best} points the way {@code [1, 0, 0, 0]} does. */
    private static String chunksWithBest(int best) {
        int[][] bounds = { { 0, 3 }, { 4, 7 }, { 8, 13 }, { 14, 18 } };
        List<String> chunks = new ArrayList<>();
        for (int i = 0; i < bounds.length; i++) {
            chunks.add(
                Strings.format(
                    """
                        { "start_offset": %d, "end_offset": %d, "embeddings": %s }""",
                    bounds[i][0],
                    bounds[i][1],
                    i == best ? "[1, 0, 0, 0]" : "[0, 1, 0, 0]"
                )
            );
        }
        return String.join(",\n", chunks);
    }

    private static List<List<String>> rows(int numRows, String... texts) {
        return Collections.nCopies(numRows, List.of(texts));
    }

    /**
     * A document whose {@code sourceField} holds {@link #TEXT}, with {@code chunks} (a list of JSON objects) for the semantic field
     * {@code fieldName} keyed by {@code sourceField}, as ingest keys them.
     */
    private static BytesReference doc(String sourceField, String fieldName, String inferenceId, String modelSettings, String chunks) {
        return new BytesArray(Strings.format("""
            {
              "%s": "%s",
              "_inference_fields": {
                "%s": {
                  "inference": {
                    "inference_id": "%s",
                    "model_settings": %s,
                    "chunks": { "%s": [ %s ] }
                  }
                }
              }
            }""", sourceField, TEXT, fieldName, inferenceId, modelSettings, sourceField, chunks));
    }

    /**
     * The sample document with the article held by the semantic field itself, instead of by a {@code body} field copied into it, so
     * that the chunks' offsets refer to the field's own values.
     */
    @SuppressWarnings("unchecked")
    private static BytesReference ownTextSampleDoc(String fieldName) throws IOException {
        Map<String, Object> sample = XContentHelper.convertToMap(readSampleDoc(false), false, XContentType.JSON).v2();
        var inferenceFields = (Map<String, Map<String, Map<String, Object>>>) sample.get("_inference_fields");
        Map<String, Object> inference = new LinkedHashMap<>(inferenceFields.get(fieldName).get("inference"));
        var chunks = (Map<String, Object>) inference.get("chunks");
        inference.put("chunks", Map.of(fieldName, chunks.get("body")));
        return new BytesArray(
            toJson(Map.of(fieldName, sample.get("body"), "_inference_fields", Map.of(fieldName, Map.of("inference", inference))))
        );
    }

    private static String toJson(Map<String, ?> map) throws IOException {
        return Strings.toString(XContentFactory.jsonBuilder().map(map));
    }
}
