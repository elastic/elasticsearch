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
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.ColumnarPayloadSortableBinaryDocValues;
import org.elasticsearch.index.fielddata.MultiValuedSortableBinaryDocValues;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockLoaderStoredFieldsFromLeafLoader;
import org.elasticsearch.index.mapper.DummyBlockLoaderContext;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper.IgnoredSourceFormat;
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
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks.HighlightTags;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.search.fetch.FetchContext;
import org.elasticsearch.search.fetch.FetchSubPhase;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.fetch.subphase.highlight.FieldHighlightContext;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightBuilder;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.FieldSubsetReader;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsDefinition;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.highlight.SemanticTextHighlighter;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldContent;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;
import org.elasticsearch.xpack.inference.mapper.SemanticTextField;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper.SemanticTextFieldType;
import org.elasticsearch.xpack.inference.queries.FullyQualifiedInferenceId;
import org.elasticsearch.xpack.inference.queries.InterceptedInferenceMatchQueryBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toSet;
import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Checks that the semantic chunks block loader returns the chunks the DSL {@code semantic} highlighter picks. */
public class SemanticChunksBlockLoaderTests extends ChunkScoringTestCase {
    private static final String FIELD = "chunked";
    private static final String TEXT = "one two three four";
    private static final int NUM_DOCS = 2;

    public void testReaderIsClosedWhenSecurityWrappingFails() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        List<DirectoryReader> openedReaders = new ArrayList<>();
        IOException failure = new IOException("failed to wrap reader");
        assertSame(
            failure,
            expectThrows(
                IOException.class,
                () -> withSegments(mapperService, List.of(List.of(smallDoc("float", chunksWithBest(0)))), Set.of(), reader -> {
                    openedReaders.add(reader);
                    throw failure;
                }, indexed -> fail("the wrapper failed"))
            )
        );
        assertThat(openedReaders, hasSize(1));
        assertThat(openedReaders.getFirst().getRefCount(), equalTo(0));
    }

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

    public void testFlatDenseByte() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("byte", "flat")));
        BytesReference doc = smallDoc("byte", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [1, 2, 3, 4] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [4, 3, 2, 1] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [-3, 4, -1, 2] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [0, 0, 5, 5] }""");

        assertMatchesDsl(mapperService, doc, FIELD, denseResults(1, 1, 2, 3), 4);
    }

    /**
     * The chunks are 0, 1, 3 and 13 bits from the query {@code [1, 3]}, for chunks 3, 1, 0 and 2. The fixtures index with the codec
     * of the mappings, which scores a {@code bit} field by Hamming distance as a shard does, so this is the order the chunks load in.
     */
    public void testFlatDenseBit() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("bit", "flat")));
        BytesReference doc = smallDoc("bit", """
            { "start_offset": 0, "end_offset": 3, "embeddings": [0, 0] },
            { "start_offset": 4, "end_offset": 7, "embeddings": [1, 2] },
            { "start_offset": 8, "end_offset": 13, "embeddings": [-1, -1] },
            { "start_offset": 14, "end_offset": 18, "embeddings": [1, 3] }""");
        var results = denseResults(1, 3);

        assertMatchesDsl(mapperService, doc, FIELD, results, 4);
        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            var expected = List.of("four", "two", "one", "three");
            assertThat(load(mapperService, indexed, results, 4, true), equalTo(List.of(expected, expected)));
        });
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

    /**
     * Where the DSL has no scoring query it returns no snippets, so the row is null instead of holding unscored chunks. Here pruning is
     * on and the shard has no sparse tokens.
     */
    public void testNoScoringQueryGivesNull() throws IOException {
        Map<String, Object> sparse = new LinkedHashMap<>(sparseField());
        sparse.put(
            "index_options",
            Map.of(
                "sparse_vector",
                Map.of("prune", true, "pruning_config", Map.of("tokens_freq_ratio_threshold", 1, "tokens_weight_threshold", 0.5))
            )
        );
        var mapperService = createMapperService(false, mapping(sparse));
        BytesReference doc = doc(FIELD, FIELD, ".elser-2-elasticsearch", "{ \"task_type\": \"sparse_embedding\" }", """
            { "start_offset": 0, "end_offset": 3, "embeddings": {} },
            { "start_offset": 4, "end_offset": 7, "embeddings": {} }""");
        var results = new TextExpansionResults(DEFAULT_RESULTS_FIELD, List.of(new WeightedToken("anchor", 1f)), false);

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
     * A page can hold a document more than once, and a later page can start before the last document read. The reader serves a
     * repeated document itself, and for an earlier one ES|QL builds a new reader, as {@link #readRows} does. Every row equals the DSL's,
     * with the original values in {@code _source}, in doc values with a separate count and in TSDB binary doc values; neighbouring rows
     * differ, so a row that took its neighbour's chunks shows.
     */
    public void testBackwardAndRepeatedReadsMatchTheDsl() throws IOException {
        BytesReference first = copyToDoc();
        BytesReference second = docWithSources(
            Map.of("title", TITLE, FIELD, TEXT),
            List.of(
                Map.entry(FIELD, chunksWithBest(1)),
                Map.entry(
                    "title",
                    String.join(",", chunk(0, 5, "[0, 1, 0, 0]"), chunk(6, 10, "[0, 0, 1, 0]"), chunk(11, 22, "[0.9, 0.1, 0, 0]"))
                )
            )
        );
        for (Settings settings : List.of(Settings.EMPTY, syntheticSource(), syntheticSourceWithDocValuesProvenance())) {
            boolean storedSource = settings.isEmpty();
            var mapperService = createMapperService(settings, copyToMapping(storedSource ? "text" : "keyword"));
            assertBackwardAndRepeatedReadsMatchTheDsl(mapperService, storedSource, first, second);
        }
    }

    /**
     * {@link #testBackwardAndRepeatedReadsMatchTheDsl} in a ColumNAR index, which has no {@code copy_to}. The original values are a
     * column the kept doc values read slot by slot, and a repeated document positions them on it again. The second document holds two
     * values, so a slot left over from the read before shows.
     */
    public void testBackwardAndRepeatedReadsMatchTheDslWithColumnarOriginalValues() throws IOException {
        var mapperService = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            mapping(denseField("float", null))
        );
        BytesReference first = docWithSources(Map.of(FIELD, TEXT), List.of(Map.entry(FIELD, chunksWithBest(0))));
        BytesReference second = docWithSources(
            Map.of(FIELD, List.of("alpha beta", "gamma delta")),
            List.of(
                Map.entry(
                    FIELD,
                    String.join(",", chunk(0, 5, "[0, 1, 0, 0]"), chunk(6, 10, "[0, 0, 1, 0]"), chunk(11, 22, "[0.9, 0.1, 0, 0]"))
                )
            )
        );
        assertBackwardAndRepeatedReadsMatchTheDsl(mapperService, false, first, second);
    }

    /**
     * Reads three segments of {@code first} and {@code second}, one parent deleted, with repeats and backward steps, through
     * {@link #readRows}, and checks every row against the DSL's.
     */
    private void assertBackwardAndRepeatedReadsMatchTheDsl(
        MapperService mapperService,
        boolean storedSource,
        BytesReference first,
        BytesReference second
    ) throws IOException {
        var results = denseResults(1, 0, 0, 0);
        boolean columnar = mapperService.getIndexSettings().getMode() == IndexMode.COLUMNAR;
        // The fifth parent is deleted, so the first segment has five live parents
        List<List<BytesReference>> segments = List.of(
            List.of(first, second, first, second, second, first),
            List.of(second, first),
            List.of(second, first, second)
        );
        withSegments(mapperService, segments, Set.of(4), indexed -> {
            List<ParentDoc> parents = indexed.parents();
            LeafReader firstSegment = parents.getFirst().leaf().reader();
            String originalValues = SemanticTextField.getOriginalValuesFieldName(FIELD);
            assertThat(
                "original values in doc values",
                firstSegment.getFieldInfos().fieldInfo(originalValues) != null,
                equalTo(storedSource == false)
            );
            if (columnar) {
                assertNotNull(
                    "the original values are read slot by slot from the column",
                    ColumnarPayloadSortableBinaryDocValues.from(firstSegment, originalValues).columnSource()
                );
            }
            List<List<String>> dsl = dslRows(mapperService, indexed, FIELD, results, 3, true);
            for (int p = 1; p < parents.size(); p++) {
                assertThat("neighbouring rows differ", dsl.get(p), not(equalTo(dsl.get(p - 1))));
            }
            List<ParentDoc> sequence = new ArrayList<>();
            // Within the first segment: repeats, backward steps and a return to an earlier document
            for (int p : new int[] { 0, 0, 2, 2, 2, 1, 3, 0, 3, 3 }) {
                sequence.add(parents.get(p));
            }
            sequence.addAll(shuffledWithRepeats(parents));
            List<String> warnings = new ArrayList<>();
            BlockLoader loader = chunksLoader(mapperService, FIELD, results, 3, true, (t, m) -> warnings.add(m));

            List<List<String>> rows = readRows(loader, mapperService, sequence, true);

            for (int i = 0; i < sequence.size(); i++) {
                assertThat(
                    mapperService.getIndexSettings().getSettings() + " row " + i,
                    rows.get(i),
                    equalTo(dsl.get(parents.indexOf(sequence.get(i))))
                );
            }
            assertThat(warnings, empty());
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
     * Binary original values need no source when nothing is copied in; copied chunks require their original source paths.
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
                    equalTo(
                        copyTo
                            ? StoredFieldsSpec.withSourcePaths(
                                mapperService.getIndexSettings().getIgnoredSourceFormat(),
                                Set.of(FIELD, "copied")
                            )
                            : StoredFieldsSpec.NO_REQUIREMENTS
                    )
                );
                assertThat(
                    load(mapperService, indexed, FIELD, results, 2, true, indexed.parents(), copyTo),
                    equalTo(rows(NUM_DOCS, "one", "two"))
                );
                assertThat(dslRows(mapperService, indexed, FIELD, results, 2, true), equalTo(rows(NUM_DOCS, "one", "two")));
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

    /** The chunks of a {@code copy_to} source are read from that source, and rank against the chunks of the field's own value. */
    public void testCopyToSourceChunks() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        var results = denseResults(1, 0, 0, 0);
        List<String> warnings = new ArrayList<>();

        withIndexedDocs(mapperService, copyToDoc(), NUM_DOCS, indexed -> {
            for (int numChunks : new int[] { 1, 3, 100 }) {
                for (boolean scoreOrder : new boolean[] { true, false }) {
                    BlockLoader loader = chunksLoader(mapperService, FIELD, results, numChunks, scoreOrder, (t, m) -> warnings.add(m));
                    List<List<String>> actual = readRows(loader, mapperService, indexed.parents(), true);
                    assertThat(actual, equalTo(dslRows(mapperService, indexed, FIELD, results, numChunks, scoreOrder)));
                }
            }
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
            assertThat(
                load(mapperService, indexed, results, 100, false),
                equalTo(rows(NUM_DOCS, "one", "two three", "four", "alpha beta", "gamma", "delta"))
            );
        });
        assertThat(warnings, empty());
    }

    /**
     * The binary store of the original values never holds {@code copy_to} values, so with one the loader must still ask for
     * {@code _source}, read the copied chunks from it and the field's own chunks from the store.
     */
    public void testCopyToSourceWithOriginalValuesFromDocValues() throws IOException {
        var mapperService = createMapperService(syntheticSource(), copyToMapping("keyword"));
        var results = denseResults(1, 0, 0, 0);

        withIndexedDocs(mapperService, copyToDoc(), NUM_DOCS, indexed -> {
            var fieldInfos = indexed.parents().getFirst().leaf().reader().getFieldInfos();
            assertNotNull("the original values are in doc values", fieldInfos.fieldInfo(FIELD + ".input"));
            assertThat(
                chunksLoader(mapperService, FIELD, results, 3, true).rowStrideStoredFieldSpec(),
                equalTo(StoredFieldsSpec.withSourcePaths(mapperService.getIndexSettings().getIgnoredSourceFormat(), Set.of(FIELD, "title")))
            );
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
        });
    }

    /**
     * Chunks whose offsets name the field, its {@code copy_to} source or both are scored by a {@link LeafChunkScorer} kept across the
     * parents of a segment exactly as by the static helper, in every order. A parent with chunks of both reads the offsets of two terms.
     */
    public void testLeafScorerMatchesStaticWithCopyToSources() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        SemanticFieldType fieldType = semanticFieldType(mapperService, FIELD);
        BytesReference ownOnly = docWithSources(Map.of(FIELD, TEXT), List.of(Map.entry(FIELD, copyToChunks())));
        BytesReference titleOnly = docWithSources(Map.of("title", TITLE), List.of(Map.entry("title", titleChunks())));
        BytesReference multiValued = docWithSources(
            Map.of(FIELD, List.of("one two", "three four")),
            List.of(
                Map.entry(
                    FIELD,
                    String.join(
                        ",",
                        chunk(0, 3, "[0, 1, 0, 0]"),
                        chunk(4, 7, "[1, 0, 0, 0]"),
                        chunk(8, 13, "[0, 0, 1, 0]"),
                        chunk(14, 18, "[0.5, 0.5, 0, 0]")
                    )
                )
            )
        );
        // The second parent, with chunks of both fields, is deleted
        List<List<BytesReference>> segments = List.of(
            List.of(ownOnly, copyToDoc(), titleOnly, multiValued),
            List.of(multiValued, copyToDoc(), titleOnly, ownOnly)
        );

        withSegments(mapperService, segments, Set.of(1), indexed -> {
            List<Query> leafQueries = dslLeafQueries(indexed.context(), fieldType, denseResults(1, 0, 0, 0));
            assertLeafScorerMatchesStaticInEveryOrder(indexed, fieldType, leafQueries, indexed.parents());

            Set<Set<String>> sources = new HashSet<>();
            for (ParentDoc parent : indexed.parents()) {
                LeafChunkScorer scorer = newLeafChunkScorer(indexed, fieldType, leafQueries, parent.leaf());
                sources.add(scorer.scores(parent.localDocId()).stream().map(chunk -> chunk.offset().field()).collect(toSet()));
            }
            assertThat(sources, equalTo(Set.of(Set.of(FIELD), Set.of("title"), Set.of(FIELD, "title"))));
        });
    }

    /** Offsets count across all the values of a field, with one character between them, for the field and for its sources alike. */
    public void testMultivaluedFieldAndCopyToSource() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        var results = denseResults(1, 0, 0, 0);
        BytesReference doc = docWithSources(
            Map.of("title", List.of("alpha beta", "gamma delta"), FIELD, List.of("one two", "three four")),
            // No chunk spans two values, as ingest never makes one
            List.of(
                Map.entry(
                    FIELD,
                    String.join(
                        ",",
                        chunk(0, 3, "[0, 1, 0, 0]"),
                        chunk(4, 7, "[0.5, 0.5, 0, 0]"),
                        chunk(8, 13, "[0, 0, 1, 0]"),
                        chunk(14, 18, "[0, 0, 0, 1]")
                    )
                ),
                Map.entry(
                    "title",
                    String.join(
                        ",",
                        chunk(0, 5, "[1, 0, 0, 0]"),
                        chunk(6, 10, "[0.8, 0.2, 0, 0]"),
                        chunk(11, 16, "[0, 0, 1, 0]"),
                        chunk(17, 22, "[0, 0, 0, 1]")
                    )
                )
            )
        );

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertThat(
                load(mapperService, indexed, results, 100, false),
                equalTo(rows(NUM_DOCS, "one", "two", "three", "four", "alpha", "beta", "gamma", "delta"))
            );
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(rows(NUM_DOCS, "alpha", "beta", "two")));
            assertThat(load(mapperService, indexed, results, 3, true), equalTo(dslRows(mapperService, indexed, FIELD, results, 3, true)));
        });
    }

    /** Documents indexed before and after chunking settings changed have different chunks; each row has its own. */
    public void testDocumentsChunkedDifferently() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        BytesReference coarse = smallDoc("float", """
            { "start_offset": 0, "end_offset": 7, "embeddings": [1, 0, 0, 0] },
            { "start_offset": 8, "end_offset": 18, "embeddings": [0, 1, 0, 0] }""");
        BytesReference fine = smallDoc("float", chunksWithBest(2));
        var results = denseResults(1, 0, 0, 0);

        withSegments(mapperService, List.of(List.of(coarse), List.of(fine, coarse)), indexed -> {
            List<List<String>> expected = List.of(
                List.of("one two", "three four"),
                List.of("one", "two", "three", "four"),
                List.of("one two", "three four")
            );
            assertThat(load(mapperService, indexed, results, 100, false), equalTo(expected));
            assertThat(dslRows(mapperService, indexed, FIELD, results, 100, false), equalTo(expected));
            assertThat(
                load(mapperService, indexed, results, 1, true),
                equalTo(List.of(List.of("one two"), List.of("three"), List.of("one two")))
            );
        });
    }

    /**
     * {@code highlight} wraps each whole chunk of a row in the tags once the chunks are picked. Whitespace at either end stays outside
     * the tags as {@link String#strip} finds it: an em space stays outside and a no-break space goes inside. The {@code html} encoder
     * escapes the text but never the tags, and a chunk of only whitespace is returned as it is, without an empty pair of tags. A
     * zero-length chunk is never loaded, so it gets no tags either.
     */
    public void testHighlightWrapsEachWholeChunk() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        // Offsets count across the values with one character between them; the zero-length chunk at the start of the third value
        // takes no slot
        BytesReference doc = docWithSources(
            Map.of(FIELD, List.of("  fire & <smoke>\n", "   ", "'dragons' / \"wyrms\"", " \u2003caf\u00e9\u00a0 ")),
            List.of(
                Map.entry(
                    FIELD,
                    String.join(
                        ",",
                        chunk(0, 17, "[1, 0, 0, 0]"),
                        chunk(18, 21, "[0, 1, 0, 0]"),
                        chunk(22, 22, "[0, 0, 1, 0]"),
                        chunk(22, 41, "[0, 0, 0, 1]"),
                        chunk(42, 50, "[0.5, 0.5, 0, 0]")
                    )
                )
            )
        );
        var results = denseResults(1, 0, 0, 0);
        Map<HighlightTags, String[]> expected = new LinkedHashMap<>();
        expected.put(
            new HighlightTags("<em>", "</em>", false),
            new String[] { "  <em>fire & <smoke></em>\n", "   ", "<em>'dragons' / \"wyrms\"</em>", " \u2003<em>caf\u00e9\u00a0</em> " }
        );
        // the tags come from the config, not from the defaults
        expected.put(
            new HighlightTags("<mark>", "</mark>", false),
            new String[] {
                "  <mark>fire & <smoke></mark>\n",
                "   ",
                "<mark>'dragons' / \"wyrms\"</mark>",
                " \u2003<mark>caf\u00e9\u00a0</mark> " }
        );
        expected.put(
            new HighlightTags("<em>", "</em>", true),
            new String[] {
                "  <em>fire &amp; &lt;smoke&gt;</em>\n",
                "   ",
                "<em>&#x27;dragons&#x27; &#x2F; &quot;wyrms&quot;</em>",
                " \u2003<em>caf\u00e9\u00a0</em> " }
        );

        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertThat(
                "without tags the chunks are unchanged",
                load(mapperService, indexed, results, 100, false),
                equalTo(rows(NUM_DOCS, "  fire & <smoke>\n", "   ", "'dragons' / \"wyrms\"", " \u2003caf\u00e9\u00a0 "))
            );
            for (var entry : expected.entrySet()) {
                BlockLoader loader = chunksLoader(mapperService, FIELD, results, 100, false, entry.getKey(), null);
                assertThat(
                    entry.getKey().toString(),
                    readRows(loader, mapperService, indexed.parents(), true),
                    equalTo(rows(NUM_DOCS, entry.getValue()))
                );
            }
            BlockLoader best = chunksLoader(mapperService, FIELD, results, 1, true, new HighlightTags("<em>", "</em>", true), null);
            assertThat(
                "the tags do not change which chunks are picked",
                readRows(best, mapperService, indexed.parents(), true),
                equalTo(rows(NUM_DOCS, "  <em>fire &amp; &lt;smoke&gt;</em>\n"))
            );
        });
    }

    /** The original value, not just the chunk cut from it, is charged: a huge value trips the breaker although the chunk is tiny. */
    public void testBreakerTripsOnAHugeOriginalValueWithASmallChunk() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        String huge = "word ".repeat(1_000_000);
        BytesReference doc = docWithSources(Map.of(FIELD, huge), List.of(Map.entry(FIELD, chunk(0, 4, "[1, 0, 0, 0]"))));

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            expectThrows(
                CircuitBreakingException.class,
                () -> readFirstRow(chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 1, true), mapperService, indexed, breaker)
            );
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /** Values loaded before the one that trips the breaker are released too. */
    public void testBreakerTripsOnASecondSourceAndReleasesTheFirst() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        String huge = "word ".repeat(1_000_000);
        BytesReference doc = docWithSources(
            Map.of("title", huge, FIELD, TEXT),
            List.of(Map.entry(FIELD, chunk(0, 3, "[1, 0, 0, 0]")), Map.entry("title", chunk(0, 4, "[0, 1, 0, 0]")))
        );

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            expectThrows(
                CircuitBreakingException.class,
                () -> readFirstRow(chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 2, true), mapperService, indexed, breaker)
            );
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /**
     * Under field-level security, choosing the chunks loads each candidate's source to see whether security filtered its value out. A
     * value charged then is released when a later one trips the breaker, before any text is cut.
     */
    public void testBreakerTripsWhileChoosingChunksUnderFieldLevelSecurityAndReleasesTheFirst() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        // About 600kb each, as a String is counted at two bytes a char: each value fits the breaker on its own, both together don't
        String large = "word ".repeat(60_000);
        BytesReference doc = docWithSources(
            Map.of("title", large, FIELD, large),
            List.of(Map.entry(FIELD, chunk(0, 4, "[1, 0, 0, 0]")), Map.entry("title", chunk(0, 4, "[0, 1, 0, 0]")))
        );
        // Hides no field of the document, but makes security wrap the segments
        var permissions = new FieldPermissionsDefinition(new String[] { "*" }, new String[] { "unrelated" });

        withSegments(mapperService, List.of(List.of(doc)), Set.of(), secure(mapperService, permissions), indexed -> {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            expectThrows(
                CircuitBreakingException.class,
                () -> readFirstRow(chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 2, true), mapperService, indexed, breaker)
            );
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /** Rows that fit leave nothing reserved. */
    public void testBreakerIsReleasedAfterRowsThatFit() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));

        withIndexedDocs(mapperService, copyToDoc(), NUM_DOCS, indexed -> {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 3, true);
            assertThat(readFirstRow(loader, mapperService, indexed, breaker), equalTo(List.of("alpha beta", "gamma", "two three")));
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /**
     * A value that is one chunk of several megabytes trips the breaker, already when the value is loaded (the value is charged before
     * the chunk is appended), and the failure is not turned into another one.
     */
    public void testBreakerTripsOnAHugeChunkAndEverythingIsReleased() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));
        String huge = "word ".repeat(1_000_000);
        BytesReference doc = docWithSources(Map.of(FIELD, huge), List.of(Map.entry(FIELD, chunk(0, huge.length(), "[1, 0, 0, 0]"))));
        var results = denseResults(1, 0, 0, 0);

        withIndexedDocs(mapperService, doc, 1, indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, results, 1, true);
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
            LeafReaderContext leaf = indexed.parents().getFirst().leaf();
            try (
                var reader = loader.rowStrideReader(breaker, leaf);
                var builder = new ChargingBuilder(loader.builder(TestBlock.factory(), 1), breaker)
            ) {
                var fields = storedFields(mapperService, leaf, true);
                fields.advanceTo(indexed.parents().getFirst().localDocId());
                expectThrows(CircuitBreakingException.class, () -> reader.read(indexed.parents().getFirst().localDocId(), fields, builder));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /**
     * The doc values that keep a field's original values are opened once per reader, on the first row that reads them, and the
     * buffer they decode into is charged then, once, and given back when the reader closes. With the TSDB binary format that buffer
     * is the segment's longest value, so it can be smaller than the default estimate. Nothing is charged when the values come from
     * {@code _source}, nor when security hides the doc values, as their check comes before they are opened.
     */
    public void testDocValuesAreChargedOncePerReader() throws IOException {
        for (Settings settings : List.of(syntheticSource(), syntheticSourceWithDocValuesProvenance())) {
            var mapperService = createMapperService(settings, mapping(denseField("float", null)));
            withIndexedDocs(mapperService, smallDoc("float", chunksWithBest(0)), CHARGED_ROWS, indexed -> {
                var values = MultiValuedSortableBinaryDocValues.fromMultiValued(
                    indexed.parents().getFirst().leaf().reader(),
                    SemanticTextField.getOriginalValuesFieldName(FIELD)
                );
                assertNotNull("the original values are in doc values", values);
                long decodeBuffer = values.bytesToCharge();
                assertThat(decodeBuffer, greaterThan(0L));
                if (IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.get(settings) == false) {
                    assertThat(decodeBuffer, greaterThanOrEqualTo(TrackingBinaryDocValues.ESTIMATED_SIZE));
                }
                List<String> warnings = new ArrayList<>();
                assertThat(
                    readRowsCheckingTheCharge(mapperService, indexed, FIELD, warnings, decodeBuffer),
                    equalTo(rows(CHARGED_ROWS, "one"))
                );
                assertThat(warnings, empty());
            });
        }

        var storedSource = createMapperService(false, mapping(denseField("float", null)));
        withIndexedDocs(storedSource, smallDoc("float", chunksWithBest(0)), CHARGED_ROWS, indexed -> {
            List<String> warnings = new ArrayList<>();
            assertThat(readRowsCheckingTheCharge(storedSource, indexed, FIELD, warnings, 0), equalTo(rows(CHARGED_ROWS, "one")));
            assertThat(warnings, empty());
        });

        // A multi-field reads its input from doc values row by row, after the check that security lets the user read them
        String multiField = "article.semantic";
        withKeywordMultiField(syntheticSource(), grantAllBut(multiField + ".input"), (mapperService, indexed) -> {
            List<String> warnings = new ArrayList<>();
            assertThat(
                readRowsCheckingTheCharge(mapperService, indexed, multiField, warnings, 0),
                equalTo(Collections.nCopies(NUM_DOCS, null))
            );
            assertThat(
                warnings,
                equalTo(
                    Collections.nCopies(
                        NUM_DOCS,
                        "Chunk loading returns null for ["
                            + multiField
                            + "]: the user is not allowed to read its chunks; reading them needs access to ["
                            + multiField
                            + ".*]"
                    )
                )
            );
        });
    }

    private static final int CHARGED_ROWS = 3;

    /**
     * Reads every parent of the only segment with one reader, the first chunk of each against {@code [1, 0, 0, 0]}, as ES|QL reads a
     * page. The breaker holds nothing once the reader is built, exactly {@code charged} after each row, and nothing after the close.
     */
    private List<List<String>> readRowsCheckingTheCharge(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        List<String> warnings,
        long charged
    ) throws IOException {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(1));
        BlockLoader loader = chunksLoader(mapperService, fieldName, denseResults(1, 0, 0, 0), 1, true, (t, m) -> warnings.add(m));
        LeafReaderContext leaf = indexed.parents().getFirst().leaf();
        List<List<String>> rows = new ArrayList<>();
        try (var reader = loader.rowStrideReader(breaker, leaf)) {
            assertThat("building the reader charges nothing", breaker.getUsed(), equalTo(0L));
            for (ParentDoc parent : indexed.parents()) {
                assertThat(parent.leaf(), sameInstance(leaf));
                rows.add(readRow(loader, reader, mapperService, parent));
                assertThat("the reader's charge after row " + rows.size(), breaker.getUsed(), equalTo(charged));
            }
        }
        assertThat("released when the reader closes", breaker.getUsed(), equalTo(0L));
        return rows;
    }

    /** A breaker too small for the decode buffer trips when the doc values are opened, and nothing stays charged. */
    public void testBreakerTripsOpeningDocValuesAndHoldsNothing() throws IOException {
        var mapperService = createMapperService(syntheticSource(), mapping(denseField("float", null)));
        withIndexedDocs(mapperService, smallDoc("float", chunksWithBest(0)), 1, indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 1, true);
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofKb(1));
            ParentDoc parent = indexed.parents().getFirst();
            try (var reader = loader.rowStrideReader(breaker, parent.leaf())) {
                assertThat(breaker.getUsed(), equalTo(0L));
                expectThrows(CircuitBreakingException.class, () -> readRow(loader, reader, mapperService, parent));
                assertThat(breaker.getUsed(), equalTo(0L));
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    /** Only the vectors' field is granted besides the field itself, so the chunks are hidden and so are the rows. */
    public void testHiddenChunksGiveNullAndOneWarning() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        List<String> warnings = new ArrayList<>();

        var rows = loadGranted(mapperService, copyToDoc(), 3, true, warnings, FIELD, "title");

        assertThat(rows, equalTo(Collections.nCopies(NUM_DOCS, null)));
        assertThat(Set.copyOf(warnings), equalTo(Set.of(NULL_WARNING)));
        assertThat(warnings, hasSize(NUM_DOCS));
    }

    /** The chunks of a source that is not granted are skipped, the next best fill the row, and the loss is reported once. */
    public void testChunksOfAHiddenCopyToSourceAreSkipped() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        assertHiddenTitleIsSkipped(mapperService, copyToDoc(), grantOnly(FIELD, FIELD + ".*"));
    }

    /** A {@code text} source that is not indexed writes no field, so only its missing value shows that it is hidden. */
    public void testChunksOfAHiddenTextSourceThatIsNotIndexedAreSkipped() throws IOException {
        assertChunksOfAHiddenSourceWithoutAFieldAreSkipped(Settings.EMPTY, Map.of("type", "text", "index", false), copyToDoc());
    }

    public void testChunksOfAHiddenKeywordSourceWithoutIndexOrDocValuesAreSkipped() throws IOException {
        assertChunksOfAHiddenSourceWithoutAFieldAreSkipped(
            Settings.EMPTY,
            Map.of("type", "keyword", "index", false, "doc_values", false),
            copyToDoc()
        );
    }

    /** A {@code keyword} source writes no field for a value over {@code ignore_above}, so a segment of only such values has none. */
    public void testChunksOfAHiddenKeywordSourceAboveIgnoreAboveAreSkipped() throws IOException {
        assertChunksOfAHiddenSourceWithoutAFieldAreSkipped(Settings.EMPTY, Map.of("type", "keyword", "ignore_above", 5), copyToDoc());
    }

    /** A {@code semantic_text} source only writes its own chunks, so its value is read from the filtered {@code _source}. */
    public void testChunksOfAHiddenSemanticTextSourceAreSkipped() throws IOException {
        assertChunksOfAHiddenSourceWithoutAFieldAreSkipped(Settings.EMPTY, denseField("float", null), copyToDocWithSemanticTitle());
    }

    /** With synthetic source too, as the value of a hidden {@code semantic_text} source is read from the filtered {@code _source}. */
    public void testChunksOfAHiddenSemanticTextSourceWithSyntheticSourceAreSkipped() throws IOException {
        assertChunksOfAHiddenSourceWithoutAFieldAreSkipped(syntheticSource(), denseField("float", null), copyToDocWithSemanticTitle());
    }

    /** A role that excludes only a {@code semantic_text} source hides its value in {@code _source}, and with it its chunks. */
    public void testChunksOfASemanticTextSourceExcludedByARoleAreSkipped() throws IOException {
        var mapperService = createMapperService(Settings.EMPTY, copyToMapping(denseField("float", null)));
        assertHiddenTitleIsSkipped(mapperService, copyToDocWithSemanticTitle(), grantAllBut("title"));
    }

    /**
     * With synthetic source the role leaves visible {@code title.input}, the doc values that keep the value of the {@code semantic_text}
     * source, since security filters them by their own name. The value is read from the filtered {@code _source} instead, so the
     * chunks are skipped all the same.
     */
    public void testChunksOfASemanticTextSourceExcludedByARoleWithSyntheticSourceAreSkipped() throws IOException {
        var mapperService = createMapperService(syntheticSource(), copyToMapping(denseField("float", null)));
        BytesReference doc = copyToDocWithSemanticTitle();
        withSegments(mapperService, List.of(List.of(doc)), Set.of(), secure(mapperService, grantAllBut("title")), indexed -> {
            LeafReader reader = indexed.parents().getFirst().leaf().reader();
            assertNotNull(reader.getBinaryDocValues(SemanticTextField.getOriginalValuesFieldName("title")));
        });

        assertHiddenTitleIsSkipped(mapperService, doc, grantAllBut("title"));
    }

    /**
     * A role that excludes another field still filters the reader, so the {@code semantic_text} source is read from {@code _source},
     * which keeps its value: its chunks are loaded and nothing is reported.
     */
    public void testChunksOfASemanticTextSourceGrantedByARoleAreLoaded() throws IOException {
        for (Settings settings : List.of(Settings.EMPTY, syntheticSource())) {
            var mapperService = createMapperService(settings, copyToMapping(denseField("float", null)));
            BytesReference doc = copyToDocWithSemanticTitle();
            withSegments(mapperService, List.of(List.of(doc)), Set.of(), secure(mapperService, grantAllBut("unrelated")), indexed -> {
                assertTrue(isFilteredBySecurity(indexed.parents().getFirst().leaf().reader()));
            });
            List<String> warnings = new ArrayList<>();

            var rows = loadGrantedAllBut(mapperService, doc, 3, warnings, "unrelated");

            assertThat(rows, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
            assertThat(warnings, empty());
        }
    }

    /** A granted copy source is read from its visible source value even if its separately named input store is hidden. */
    public void testGrantedSemanticCopySourceWithHiddenInputIsLoaded() throws IOException {
        var mapperService = createMapperService(syntheticSource(), copyToMapping(denseField("float", null)));
        List<String> warnings = new ArrayList<>();
        var rows = loadGranted(mapperService, copyToDocWithSemanticTitle(), 3, true, warnings, FIELD, FIELD + ".*", "title");
        assertThat(rows, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
        assertThat(warnings, empty());
    }

    /** A foreign semantic source needs logical-path permission even when its separate input column remains visible. */
    public void testDslForeignSemanticSourceRequiresLogicalAccess() throws IOException {
        for (String hidden : List.of("title", "unrelated")) {
            var mapperService = createMapperService(syntheticSource(), copyToMapping(denseField("float", null)));
            withSegments(
                mapperService,
                List.of(Collections.nCopies(NUM_DOCS, copyToDocWithSemanticTitle())),
                Set.of(),
                secure(mapperService, grantAllBut(hidden)),
                indexed -> {
                    ParentDoc parent = indexed.parents().getFirst();
                    assertTrue(isFilteredBySecurity(parent.leaf().reader()));
                    assertNotNull(parent.leaf().reader().getBinaryDocValues(SemanticTextField.getOriginalValuesFieldName("title")));
                    var fields = storedFields(mapperService, parent.leaf(), true);
                    fields.advanceTo(parent.localDocId());

                    List<String> warnings = new ArrayList<>();
                    var loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 3, true, (t, m) -> warnings.add(m));
                    var actual = readRows(loader, mapperService, indexed.parents(), true);
                    if (hidden.equals("title")) {
                        assertNull(fields.source().extractValue("title", null));
                        assertThat(actual, equalTo(rows(NUM_DOCS, "two three", "one", "four")));
                        assertThat(warnings, equalTo(Collections.nCopies(NUM_DOCS, HIDDEN_WARNING)));
                        var error = expectThrows(IllegalStateException.class, () -> highlight(mapperService, indexed, FIELD, 1));
                        assertThat(error.getCause().getMessage(), equalTo("Field [title] is not accessible"));
                    } else {
                        assertThat(fields.source().extractValue("title", null), equalTo(TITLE));
                        assertThat(actual, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
                        assertThat(warnings, empty());
                        assertThat(highlight(mapperService, indexed, FIELD, 1), equalTo(List.of("alpha beta")));
                    }
                }
            );
        }
    }

    /**
     * A role can hide the field's own value but not its chunks, as {@code except: [chunked]} leaves {@code chunked.inference.*}
     * visible. The field's own chunks are then skipped as those of a hidden source are: a visible source fills the row, and without
     * one the row is null.
     */
    public void testChunksOfAHiddenOwnValueAreSkipped() throws IOException {
        var withSource = createMapperService(false, copyToMapping("text"));
        List<String> warnings = new ArrayList<>();

        var rows = loadGrantedAllBut(withSource, copyToDoc(), 3, warnings, FIELD);

        assertThat(rows, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "delta")));
        assertThat(Set.copyOf(warnings), equalTo(Set.of(HIDDEN_WARNING)));
        assertThat(warnings, hasSize(NUM_DOCS));

        var withoutSource = createMapperService(false, mapping(denseField("float", null)));
        warnings.clear();

        rows = loadGrantedAllBut(withoutSource, smallDoc("float", chunksWithBest(0)), 3, warnings, FIELD);

        assertThat(rows, equalTo(Collections.nCopies(NUM_DOCS, null)));
        assertThat(Set.copyOf(warnings), equalTo(Set.of(HIDDEN_WARNING)));
        assertThat(warnings, hasSize(NUM_DOCS));
    }

    /** Asking for every chunk of a field whose own value is hidden gives all those of its visible source and no hidden text. */
    public void testNoTextOfAHiddenOwnValueIsReturned() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        List<String> warnings = new ArrayList<>();

        var rows = loadGrantedAllBut(mapperService, copyToDoc(), 100, warnings, FIELD);

        assertThat(rows, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "delta")));
        assertNoWordOf(TEXT, rows);
        assertThat(Set.copyOf(warnings), equalTo(Set.of(HIDDEN_WARNING)));
        assertThat(warnings, hasSize(NUM_DOCS));
    }

    /**
     * Without field-level security, a source with chunks but no value was not hidden by security, so it is not reported as hidden: here
     * {@code _source} excludes it, so the row is null with a missing-text warning.
     */
    public void testSourceWithoutAValueIsNotReportedAsHiddenWithoutFieldLevelSecurity() throws IOException {
        assertSourceWithoutAValueIsNotReportedAsHidden(false);
    }

    /** An authorized path excluded from stored source is missing, even when security filters a different field. */
    public void testAuthorizedSourceWithoutAValueIsNotReportedAsHiddenUnderFieldLevelSecurity() throws IOException {
        assertSourceWithoutAValueIsNotReportedAsHidden(true);
    }

    private void assertSourceWithoutAValueIsNotReportedAsHidden(boolean fieldLevelSecurity) throws IOException {
        Map<String, Object> title = Map.of("type", "text", "copy_to", FIELD);
        Map<String, Object> properties = Map.of("title", title, FIELD, denseField("float", null));
        // Built from the mapping rather than merged into an empty one, which can't take source excludes
        var mapperService = createMapperService(
            Settings.EMPTY,
            XContentFactory.jsonBuilder()
                .map(Map.of("_doc", Map.of("_source", Map.of("excludes", List.of("title")), "properties", properties)))
        );
        List<String> warnings = new ArrayList<>();

        withSegments(
            mapperService,
            List.of(Collections.nCopies(NUM_DOCS, copyToDoc())),
            Set.of(),
            fieldLevelSecurity ? secure(mapperService, grantAllBut("unrelated")) : reader -> reader,
            indexed -> {
                BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 3, true, (t, m) -> warnings.add(m));
                assertThat(readRows(loader, mapperService, indexed.parents(), true), equalTo(Collections.nCopies(NUM_DOCS, null)));
            }
        );
        assertThat(
            warnings,
            equalTo(Collections.nCopies(NUM_DOCS, "Chunk loading returns null for [" + FIELD + "]: its original text is missing"))
        );
    }

    /** Keyword synthetic source sorts and deduplicates values, but chunk offsets still refer to the original order and duplicates. */
    public void testKeywordMultiFieldPreservesOriginalValueOrderAndDuplicates() throws IOException {
        withKeywordMultiField((mapperService, indexed) -> {
            ParentDoc parent = indexed.parents().getFirst();
            var fields = storedFields(mapperService, parent.leaf(), true);
            fields.advanceTo(parent.localDocId());
            assertThat(fields.source().source().get("article"), equalTo(List.of("apple", "zebra")));
            var fieldType = semanticFieldType(mapperService, "article.semantic");
            List<OffsetAndScore> offsets = SemanticTextChunkUtils.extractOffsetAndScores(
                indexed.context(),
                parent.leaf().reader(),
                fieldType,
                parent.localDocId(),
                dslLeafQueries(indexed.context(), fieldType, denseResults(1, 0, 0, 0))
            );
            offsets.sort(Comparator.comparingInt(OffsetAndScore::index));
            // The semantic input column preserves the values that the indexed offsets reference, without reconstructing source.
            var originalContent = SemanticFieldContent.load(
                fieldType,
                blockLoaderContext(mapperService, chunksConfig(3, false, null), null),
                parent.leaf(),
                Source.empty(null),
                parent.localDocId()
            );
            assertThat(
                offsets.stream().map(chunk -> (String) originalContent.resolve(chunk.offset())).toList(),
                equalTo(List.of("zebra", "apple", "zebra"))
            );
            assertThat(
                load(mapperService, indexed, "article.semantic", denseResults(1, 0, 0, 0), 100, false, indexed.parents()),
                equalTo(rows(NUM_DOCS, "zebra", "apple", "zebra"))
            );
        });
    }

    /** Exercises the production DSL content extractor against reconstructed source rather than the original indexed JSON. */
    public void testKeywordMultiFieldDslPreservesOriginalValueOrderAndDuplicates() throws IOException {
        withKeywordMultiField((mapperService, indexed) -> {
            assertThat(highlight(mapperService, indexed, "article.semantic", 1), equalTo(List.of("zebra")));
            assertThat(highlight(mapperService, indexed, "article.semantic", 3), equalTo(List.of("zebra", "apple", "zebra")));
        });
    }

    /** Selecting a separate input column still requires both the logical parent and that column to be visible. */
    public void testKeywordMultiFieldOriginalInputRequiresAccess() throws IOException {
        for (String hidden : List.of("unrelated", "article", "article.semantic.input")) {
            withKeywordMultiField(grantAllBut(hidden), (mapperService, indexed) -> {
                List<String> warnings = new ArrayList<>();
                var loader = chunksLoader(mapperService, "article.semantic", denseResults(1, 0, 0, 0), 3, false, (t, m) -> warnings.add(m));
                var actual = readRows(loader, mapperService, indexed.parents(), true);
                if (hidden.equals("unrelated")) {
                    assertThat(actual, equalTo(rows(NUM_DOCS, "zebra", "apple", "zebra")));
                    assertThat(highlight(mapperService, indexed, "article.semantic", 3), equalTo(actual.getFirst()));
                    assertThat(warnings, empty());
                } else {
                    assertThat(actual, equalTo(Collections.nCopies(NUM_DOCS, null)));
                    assertThat(warnings, hasSize(NUM_DOCS));
                    assertThat(warnings.getFirst(), containsString("not allowed to read"));
                    expectThrows(IllegalStateException.class, () -> highlight(mapperService, indexed, "article.semantic", 3));
                }
            });
        }
    }

    /** Blank copies create no foreign chunk offsets, but still enter a semantic multi-field's input column. */
    public void testKeywordMultiFieldBlankCopyUsesPreservedParent() throws IOException {
        assertKeywordMultiFieldPreservedSource(false, false, false, false);
    }

    /** Persisted provenance remains authoritative after the parent stops being a copy destination. */
    public void testKeywordMultiFieldHistoricalParentCopyUsesPreservedSource() throws IOException {
        assertKeywordMultiFieldPreservedSource(true, false, false, false);
    }

    /** A captured ancestor carries the parent's original order for both object and array source shapes. */
    public void testKeywordMultiFieldPreservedAncestor() throws IOException {
        for (boolean array : List.of(false, true)) {
            assertKeywordMultiFieldPreservedSource(true, true, array, false);
        }
    }

    /** Security filters an ancestor's siblings while keeping the parent text, without granting the input column. */
    public void testKeywordMultiFieldPreservedSourceDoesNotRequireInputAccess() throws IOException {
        assertKeywordMultiFieldPreservedSource(false, false, false, true);
        for (boolean array : List.of(false, true)) {
            assertKeywordMultiFieldPreservedSource(true, true, array, true);
        }
    }

    /** A semantic parent must actually use preserved source instead of silently switching to its own hidden input column. */
    public void testSemanticParentMultiFieldUsesPreservedSource() throws IOException {
        assertKeywordMultiFieldPreservedSource(false, false, false, true, true);
    }

    public void testKeywordMultiFieldDocValuesProvenanceWithNativeInput() throws IOException {
        for (String hidden : List.of("unrelated", "article.semantic.input")) {
            withKeywordMultiField(syntheticSourceWithDocValuesProvenance(), grantAllBut(hidden), (mapperService, indexed) -> {
                assertThat(
                    mapperService.getIndexSettings().getIgnoredSourceFormat(),
                    equalTo(IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE)
                );
                List<String> warnings = new ArrayList<>();
                var loader = chunksLoader(mapperService, "article.semantic", denseResults(1, 0, 0, 0), 3, false, (t, m) -> warnings.add(m));
                List<ParentDoc> parents = new ArrayList<>(indexed.parents());
                Collections.reverse(parents);
                var actual = readRows(loader, mapperService, parents, true);
                if (hidden.equals("unrelated")) {
                    assertThat(actual, equalTo(rows(NUM_DOCS, "zebra", "apple", "zebra")));
                    assertThat(highlight(mapperService, indexed, "article.semantic", 3), equalTo(actual.getFirst()));
                    assertThat(warnings, empty());
                } else {
                    assertThat(actual, equalTo(Collections.nCopies(NUM_DOCS, null)));
                    assertThat(warnings, hasSize(NUM_DOCS));
                    expectThrows(IllegalStateException.class, () -> highlight(mapperService, indexed, "article.semantic", 3));
                }
            });
        }
    }

    public void testKeywordMultiFieldDocValuesProvenanceWithPreservedParent() throws IOException {
        assertKeywordMultiFieldPreservedSource(syntheticSourceWithDocValuesProvenance(), true, true, true, true, false);
    }

    private void assertKeywordMultiFieldPreservedSource(boolean removeCopy, boolean ancestor, boolean array, boolean hideInput)
        throws IOException {
        assertKeywordMultiFieldPreservedSource(removeCopy, ancestor, array, hideInput, false);
    }

    private void assertKeywordMultiFieldPreservedSource(
        boolean removeCopy,
        boolean ancestor,
        boolean array,
        boolean hideInput,
        boolean semanticParent
    ) throws IOException {
        assertKeywordMultiFieldPreservedSource(syntheticSource(), removeCopy, ancestor, array, hideInput, semanticParent);
    }

    private void assertKeywordMultiFieldPreservedSource(
        Settings settings,
        boolean removeCopy,
        boolean ancestor,
        boolean array,
        boolean hideInput,
        boolean semanticParent
    ) throws IOException {
        String parentField = ancestor ? "object.article" : "article";
        String multiField = parentField + ".semantic";
        Map<String, Object> parentMapping = new LinkedHashMap<>(semanticParent ? denseField("float", null) : Map.of("type", "keyword"));
        parentMapping.put("fields", Map.of("semantic", denseField("float", null)));
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("title", Map.of("type", "keyword", "copy_to", parentField));
        if (ancestor) {
            properties.put(
                "object",
                Map.of(
                    "type",
                    "object",
                    "synthetic_source_keep",
                    "all",
                    "properties",
                    Map.of("article", parentMapping, "secret", Map.of("type", "keyword"))
                )
            );
        } else {
            properties.put("article", parentMapping);
        }
        var mapperService = createMapperService(settings, toJson(Map.of("_doc", Map.of("properties", properties))));
        assertThat(
            mapperService.getIndexSettings().getIgnoredSourceFormat(),
            equalTo(
                IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.get(settings)
                    ? IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE
                    : IgnoredSourceFormat.COALESCED_SINGLE_IGNORED_SOURCE
            )
        );
        Map<String, Object> values = new LinkedHashMap<>();
        // Ingest emits no chunks for this value. Its lack of offsets does not mean the target's input column is clean.
        values.put("title", " ");
        if (ancestor) {
            Object object = array
                ? List.of(Map.of("article", "zebra", "secret", "hidden"), Map.of("article", "apple"), Map.of("article", "zebra"))
                : Map.of("article", List.of("zebra", "apple", "zebra"), "secret", "hidden");
            values.put("object", object);
        } else {
            values.put("article", List.of("zebra", "apple", "zebra"));
        }
        BytesReference document = docWithSources(multiField, values, List.of(Map.entry(parentField, keywordChunks())));
        var permissions = new FieldPermissionsDefinition(
            new String[] { parentField, multiField + ".*" },
            new String[] { multiField + ".input" }
        );
        withSegments(
            mapperService,
            List.of(Collections.nCopies(NUM_DOCS, document)),
            Set.of(),
            hideInput ? secure(mapperService, permissions) : reader -> reader,
            indexed -> {
                if (removeCopy) {
                    merge(
                        mapperService,
                        toJson(Map.of("_doc", Map.of("properties", Map.of("title", Map.of("type", "keyword", "copy_to", List.of())))))
                    );
                }
                List<String> warnings = new ArrayList<>();
                var loader = chunksLoader(mapperService, multiField, denseResults(1, 0, 0, 0), 3, false, (t, m) -> warnings.add(m));
                List<ParentDoc> parents = new ArrayList<>(indexed.parents());
                Collections.reverse(parents);
                assertThat(readRows(loader, mapperService, parents, true), equalTo(rows(NUM_DOCS, "zebra", "apple", "zebra")));
                assertThat(highlight(mapperService, indexed, multiField, 3), equalTo(List.of("zebra", "apple", "zebra")));
                assertThat(warnings, empty());
            }
        );
    }

    private List<String> highlight(MapperService mapperService, IndexedDocs indexed, String fieldName, int numFragments)
        throws IOException {
        ParentDoc parent = indexed.parents().getFirst();
        var fields = storedFields(mapperService, parent.leaf(), true);
        fields.advanceTo(parent.localDocId());
        var executionContext = indexed.context();
        var fieldType = semanticFieldType(mapperService, fieldName);
        Query query = executionContext.toQuery(fieldType.semanticQuery(denseResults(1, 0, 0, 0), null, 1f, null)).query();
        // Only fetch-phase plumbing is mocked; the highlighter uses the real index, field type, query and reconstructed source.
        FetchContext fetchContext = mock(FetchContext.class);
        when(fetchContext.getSearchExecutionContext()).thenReturn(executionContext);
        var hitContext = new FetchSubPhase.HitContext(null, parent.leaf(), parent.localDocId(), Map.of(), fields.source(), null);
        var options = new HighlightBuilder().field(fieldName, 0, numFragments)
            .order(HighlightBuilder.Order.NONE)
            .build(executionContext)
            .fields()
            .iterator()
            .next();
        var context = new FieldHighlightContext(fieldName, options, fieldType, fetchContext, hitContext, query, new HashMap<>());
        return Arrays.stream(new SemanticTextHighlighter().highlight(context).fragments()).map(text -> text.string()).toList();
    }

    private void withKeywordMultiField(CheckedBiConsumer<MapperService, IndexedDocs, IOException> test) throws IOException {
        withKeywordMultiField(null, test);
    }

    private void withKeywordMultiField(
        FieldPermissionsDefinition permissions,
        CheckedBiConsumer<MapperService, IndexedDocs, IOException> test
    ) throws IOException {
        withKeywordMultiField(syntheticSource(), permissions, test);
    }

    private void withKeywordMultiField(
        Settings settings,
        FieldPermissionsDefinition permissions,
        CheckedBiConsumer<MapperService, IndexedDocs, IOException> test
    ) throws IOException {
        String multiField = "article.semantic";
        var mapperService = createMapperService(settings, toJson(Map.of("_doc", Map.of("properties", keywordMultiFieldProperties()))));
        BytesReference document = docWithSources(
            multiField,
            Map.of("article", List.of("zebra", "apple", "zebra")),
            List.of(Map.entry("article", keywordChunks()))
        );
        withSegments(
            mapperService,
            List.of(Collections.nCopies(NUM_DOCS, document)),
            Set.of(),
            permissions == null ? reader -> reader : secure(mapperService, permissions),
            indexed -> test.accept(mapperService, indexed)
        );
    }

    /** {@code article} is a keyword with the dense semantic multi-field {@code article.semantic}. */
    private static Map<String, Object> keywordMultiFieldProperties() {
        return Map.of("article", Map.of("type", "keyword", "fields", Map.of("semantic", denseField("float", null))));
    }

    private static String keywordChunks() {
        return String.join(",", chunk(0, 5, "[1, 0, 0, 0]"), chunk(6, 11, "[0, 1, 0, 0]"), chunk(12, 17, "[0, 0, 1, 0]"));
    }

    /** A semantic multi-field's chunks use the parent's direct text, even when a different value was copied into it first. */
    public void testMultiFieldParentCopyToUsesDirectText() throws IOException {
        assertMultiFieldParentCopyToUsesDirectText(false);
    }

    /** Hiding the copy source must also prevent its text from being returned through a multi-field's own chunks. */
    public void testMultiFieldParentCopyToCannotExposeHiddenText() throws IOException {
        assertMultiFieldParentCopyToUsesDirectText(true);
    }

    private void assertMultiFieldParentCopyToUsesDirectText(boolean hideTitle) throws IOException {
        String multiField = "article.semantic";
        var mapperService = createMapperService(
            syntheticSource(),
            toJson(
                Map.of(
                    "_doc",
                    Map.of(
                        "properties",
                        Map.of(
                            "article",
                            Map.of("type", "text", "fields", Map.of("semantic", denseField("float", null))),
                            "title",
                            Map.of("type", "text", "copy_to", "article")
                        )
                    )
                )
            )
        );
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("title", TITLE);
        values.put("article", TEXT);
        BytesReference document = docWithSources(
            multiField,
            values,
            List.of(Map.entry("article", chunksWithBest(0)), Map.entry("title", titleChunks()))
        );
        List<String> warnings = new ArrayList<>();
        withSegments(
            mapperService,
            List.of(Collections.nCopies(NUM_DOCS, document)),
            Set.of(),
            hideTitle ? secure(mapperService, grantAllBut("title")) : reader -> reader,
            indexed -> {
                BlockLoader loader = chunksLoader(
                    mapperService,
                    multiField,
                    denseResults(1, 0, 0, 0),
                    100,
                    false,
                    (t, m) -> warnings.add(m)
                );
                var rows = readRows(loader, mapperService, indexed.parents(), true);
                assertThat(
                    rows,
                    equalTo(
                        hideTitle
                            ? rows(NUM_DOCS, "one", "two", "three", "four")
                            : rows(NUM_DOCS, "one", "two", "three", "four", "alpha beta", "gamma", "delta")
                    )
                );
                if (hideTitle) {
                    assertNoWordOf(TITLE, rows);
                }
            }
        );
        assertThat(
            warnings,
            equalTo(
                hideTitle
                    ? Collections.nCopies(
                        NUM_DOCS,
                        "Chunk loading skipped chunks of [" + multiField + "] that the user is not allowed to read"
                    )
                    : List.of()
            )
        );
    }

    /** Exact-path exclusions must hide the original value even when its separate input column remains visible. */
    public void testSyntheticOwnValueExcludedByARoleIsNotLoaded() throws IOException {
        assertOwnValueExcludedByARoleIsNotLoaded(syntheticSource());
    }

    /** Columnar source also stores original text in a separately named input column. */
    public void testColumnarOwnValueExcludedByARoleIsNotLoaded() throws IOException {
        assertOwnValueExcludedByARoleIsNotLoaded(Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build());
    }

    private void assertOwnValueExcludedByARoleIsNotLoaded(Settings settings) throws IOException {
        var mapperService = createMapperService(settings, mapping(denseField("float", null)));
        List<String> warnings = new ArrayList<>();
        var rows = loadGrantedAllBut(mapperService, smallDoc("float", chunksWithBest(0)), 3, warnings, FIELD);
        assertThat(rows, equalTo(Collections.nCopies(NUM_DOCS, null)));
        assertThat(warnings, equalTo(Collections.nCopies(NUM_DOCS, HIDDEN_WARNING)));
        warnings.clear();
        rows = loadGranted(mapperService, smallDoc("float", chunksWithBest(0)), 2, false, warnings, FIELD, FIELD + ".*");
        assertThat(rows, equalTo(rows(NUM_DOCS, "one", "two")));
        assertThat(warnings, empty());
    }

    /** Before the original-value store existed, an input multi-field was ordinary user data and is not required to load chunks. */
    public void testHiddenUserInputMultiFieldDoesNotHideChunks() throws IOException {
        Map<String, Object> field = new LinkedHashMap<>(denseField("float", null));
        field.put("fields", Map.of("input", Map.of("type", "keyword")));
        var mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.SEMANTIC_TEXT_ORIGINAL_VALUES_DOC_VALUES),
            Settings.EMPTY,
            XContentFactory.jsonBuilder().map(Map.of("_doc", Map.of("properties", Map.of(FIELD, field))))
        );
        List<String> warnings = new ArrayList<>();
        var rows = loadGrantedAllBut(mapperService, smallDoc("float", chunksWithBest(0)), 2, warnings, FIELD + ".input");
        assertThat(rows, equalTo(rows(NUM_DOCS, "one", "two")));
        assertThat(warnings, empty());
    }

    /** Removing copy_to from the mapping does not rewrite the source names of chunks that were already indexed. */
    public void testHistoricalCopyToSourceAfterMappingUpdate() throws IOException {
        var mapperService = createMapperService(syntheticSource(), copyToMapping("keyword"));
        withIndexedDocs(mapperService, copyToDoc(), NUM_DOCS, indexed -> {
            assertThat(
                load(mapperService, indexed, denseResults(1, 0, 0, 0), 3, true),
                equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three"))
            );
            merge(
                mapperService,
                toJson(Map.of("_doc", Map.of("properties", Map.of("title", Map.of("type", "keyword", "copy_to", List.of())))))
            );
            assertThat(mapperService.mappingLookup().sourcePaths(FIELD), equalTo(Set.of(FIELD)));
            assertThat(
                load(mapperService, indexed, denseResults(1, 0, 0, 0), 3, true),
                equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three"))
            );
            List<ParentDoc> reversed = new ArrayList<>(indexed.parents());
            Collections.reverse(reversed);
            assertThat(
                load(mapperService, indexed, FIELD, denseResults(1, 0, 0, 0), 3, true, reversed),
                equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three"))
            );
        });
    }

    /** Historical copy sources remain subject to their source-path permission after disappearing from today's sourcePaths set. */
    public void testHistoricalCopyToSourceKeepsFieldPermissions() throws IOException {
        var mapperService = createMapperService(syntheticSource(), copyToMapping("keyword"));
        List<String> warnings = new ArrayList<>();
        withSegments(
            mapperService,
            List.of(Collections.nCopies(NUM_DOCS, copyToDoc())),
            Set.of(),
            secure(mapperService, grantAllBut("title")),
            indexed -> {
                merge(
                    mapperService,
                    toJson(Map.of("_doc", Map.of("properties", Map.of("title", Map.of("type", "keyword", "copy_to", List.of())))))
                );
                BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 3, true, (t, m) -> warnings.add(m));
                var rows = readRows(loader, mapperService, indexed.parents(), true);
                assertThat(rows, equalTo(rows(NUM_DOCS, "two three", "one", "four")));
                assertNoWordOf(TITLE, rows);
            }
        );
        assertThat(warnings, equalTo(Collections.nCopies(NUM_DOCS, HIDDEN_WARNING)));
    }

    /**
     * {@code title}, mapped as given, is a source of the semantic field without a field of its own name in the segment. Checks that
     * its chunks win when it is granted, then hides it and expects D1 (see {@link #assertHiddenTitleIsSkipped}).
     */
    private void assertChunksOfAHiddenSourceWithoutAFieldAreSkipped(Settings settings, Map<String, Object> title, BytesReference doc)
        throws IOException {
        var mapperService = createMapperService(settings, copyToMapping(title));
        assertThat(mapperService.mappingLookup().sourcePaths(FIELD), equalTo(Set.of(FIELD, "title")));
        withIndexedDocs(mapperService, doc, NUM_DOCS, indexed -> {
            assertNull(indexed.parents().getFirst().leaf().reader().getFieldInfos().fieldInfo("title"));
            var rows = load(mapperService, indexed, denseResults(1, 0, 0, 0), 3, true);
            assertThat(rows, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
        });

        assertHiddenTitleIsSkipped(mapperService, doc, grantOnly(FIELD, FIELD + ".*"));
    }

    /**
     * Reads {@code doc} through a role that hides {@code title} and expects D1: its chunks are skipped, the field's own chunks fill
     * the row of the three best and are all there is when every chunk is asked for, no word of {@code title} is returned, and the loss
     * is reported once per row.
     */
    private void assertHiddenTitleIsSkipped(MapperService mapperService, BytesReference doc, FieldPermissionsDefinition role)
        throws IOException {
        for (int numChunks : new int[] { 3, 100 }) {
            List<String> warnings = new ArrayList<>();

            var rows = loadSecured(mapperService, doc, numChunks, true, warnings, role);

            assertThat(rows, equalTo(rows(NUM_DOCS, "two three", "one", "four")));
            assertNoWordOf(TITLE, rows);
            assertThat(Set.copyOf(warnings), equalTo(Set.of(HIDDEN_WARNING)));
            assertThat(warnings, hasSize(NUM_DOCS));
        }
    }

    private static void assertNoWordOf(String hidden, List<List<String>> rows) {
        for (List<String> row : rows) {
            for (String text : row) {
                for (String word : hidden.split(" ")) {
                    assertThat(text, not(containsString(word)));
                }
            }
        }
    }

    /** With every source granted nothing is skipped and nothing is reported. */
    public void testGrantedFieldsAreLoadedWithoutAWarning() throws IOException {
        var mapperService = createMapperService(false, copyToMapping("text"));
        List<String> warnings = new ArrayList<>();

        var rows = loadGranted(mapperService, copyToDoc(), 3, true, warnings, FIELD, FIELD + ".*", "title");

        assertThat(rows, equalTo(rows(NUM_DOCS, "alpha beta", "gamma", "two three")));
        assertThat(warnings, empty());
    }

    /** The binary store of the original values is a field of its own that security can hide while the chunks stay visible. */
    public void testHiddenOriginalValuesGiveNullAndOneWarning() throws IOException {
        var mapperService = createMapperService(
            syntheticSource(),
            toJson(Map.of("_doc", Map.of("properties", Map.of(FIELD, denseField("float", null)))))
        );
        BytesReference doc = smallDoc("float", chunksWithBest(0));
        List<String> warnings = new ArrayList<>();

        var hidden = loadGranted(mapperService, doc, 2, false, warnings, FIELD, FIELD + ".inference.*");

        assertThat(hidden, equalTo(Collections.nCopies(NUM_DOCS, null)));
        assertThat(Set.copyOf(warnings), equalTo(Set.of(NULL_WARNING)));

        warnings.clear();
        var granted = loadGranted(mapperService, doc, 2, false, warnings, FIELD, FIELD + ".*");

        assertThat(granted, equalTo(rows(NUM_DOCS, "one", "two")));
        assertThat(warnings, empty());
    }

    /**
     * Reads {@code NUM_DOCS} copies of {@code doc} through a reader that security wraps to grant only the given fields, against
     * {@code [1, 0, 0, 0]}, collecting the loader's warnings.
     */
    private List<List<String>> loadGranted(
        MapperService mapperService,
        BytesReference doc,
        int numChunks,
        boolean sourceAllowed,
        List<String> warnings,
        String... granted
    ) throws IOException {
        return loadSecured(mapperService, doc, numChunks, sourceAllowed, warnings, grantOnly(granted));
    }

    /** Same as {@link #loadGranted}, for a role that grants every field but the given ones. */
    private List<List<String>> loadGrantedAllBut(
        MapperService mapperService,
        BytesReference doc,
        int numChunks,
        List<String> warnings,
        String... denied
    ) throws IOException {
        return loadSecured(mapperService, doc, numChunks, true, warnings, grantAllBut(denied));
    }

    /** A role that grants only the given fields. */
    private static FieldPermissionsDefinition grantOnly(String... granted) {
        return new FieldPermissionsDefinition(granted, null);
    }

    /** A role that grants every field but the given ones. */
    private static FieldPermissionsDefinition grantAllBut(String... denied) {
        return new FieldPermissionsDefinition(new String[] { "*" }, denied);
    }

    /** Whether security filters the fields of the segment, as {@link #secure} does for a role that doesn't grant every field. */
    private static boolean isFilteredBySecurity(LeafReader reader) {
        LeafReader current = reader;
        while (current instanceof FilterLeafReader filter) {
            if (filter instanceof FieldSubsetReader) {
                return true;
            }
            current = filter.getDelegate();
        }
        return false;
    }

    private List<List<String>> loadSecured(
        MapperService mapperService,
        BytesReference doc,
        int numChunks,
        boolean sourceAllowed,
        List<String> warnings,
        FieldPermissionsDefinition permissions
    ) throws IOException {
        List<List<String>> rows = new ArrayList<>();
        withSegments(mapperService, List.of(Collections.nCopies(NUM_DOCS, doc)), Set.of(), secure(mapperService, permissions), indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), numChunks, true, (t, m) -> warnings.add(m));
            rows.addAll(readRows(loader, mapperService, indexed.parents(), sourceAllowed));
        });
        return rows;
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
            assertThat(readRows(loader, excluded, indexed.parents(), true), equalTo(Collections.nCopies(NUM_DOCS, null)));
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
                            readRows(loader, mapperService, indexed.parents(), true),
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

    /**
     * The scorer, the offsets and the doc values a reader keeps only move forward, so the reader can go on from the last document it
     * read, which a page may start on again, or from any later one, but not from an earlier one.
     */
    public void testReaderIsReusedOnlyForward() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));

        withIndexedDocs(mapperService, smallDoc("float", chunksWithBest(0)), 3, indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 1, true);
            ParentDoc previous = indexed.parents().get(0);
            ParentDoc parent = indexed.parents().get(1);
            int doc = parent.localDocId();
            try (var reader = loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), parent.leaf())) {
                assertTrue("a fresh reader starts anywhere", reader.canReuse(0));
                assertThat(readRow(loader, reader, mapperService, parent), equalTo(List.of("one")));
                assertTrue(reader.canReuse(doc));
                assertTrue(reader.canReuse(doc + 1));
                assertFalse(reader.canReuse(doc - 1));
                assertFalse(reader.canReuse(previous.localDocId()));
            }
        });
    }

    /** A reader asked for an earlier document, instead of being built again, fails rather than return a wrong row. */
    public void testReadingBackwardWithoutANewReaderFails() throws IOException {
        var mapperService = createMapperService(false, mapping(denseField("float", null)));

        withIndexedDocs(mapperService, smallDoc("float", chunksWithBest(0)), 2, indexed -> {
            BlockLoader loader = chunksLoader(mapperService, FIELD, denseResults(1, 0, 0, 0), 1, true);
            ParentDoc first = indexed.parents().get(0);
            ParentDoc second = indexed.parents().get(1);
            try (var reader = loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(1)), second.leaf())) {
                assertThat(readRow(loader, reader, mapperService, second), equalTo(List.of("one")));
                var error = expectThrows(IllegalStateException.class, () -> readRow(loader, reader, mapperService, first));
                assertThat(
                    error.getMessage(),
                    equalTo("[" + loader + "] cannot read document [" + first.localDocId() + "] after [" + second.localDocId() + "]")
                );
            }
        });
    }

    /** Reads one row with the given reader, through stored fields of its own. */
    private static List<String> readRow(
        BlockLoader loader,
        BlockLoader.RowStrideReader reader,
        MapperService mapperService,
        ParentDoc parent
    ) throws IOException {
        var fields = storedFields(mapperService, parent.leaf(), true);
        fields.advanceTo(parent.localDocId());
        BlockLoader.Builder builder = loader.builder(TestBlock.factory(), 1);
        reader.read(parent.localDocId(), fields, builder);
        return texts(((TestBlock) builder.build()).get(0));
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
        assertThat(
            chunksLoader(mapperService, FIELD, results, 3, true, new HighlightTags("<em>", "</em>", true), null).toString(),
            equalTo("SemanticChunksBlockLoader[" + FIELD + ", 3, score, HighlightTags[preTag=<em>, postTag=</em>, html=true]]")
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

    /**
     * Opt-in ({@code -Dtests.bench=true}): times the loader against the DSL highlighter's per-hit path over the same documents and
     * logs the mean and median nanoseconds per row of each, alternating which path runs first. The absolute loader numbers are what
     * changes to the loader are judged by; the trailing {@code dsl/loader} ratios only relate them to a path that pays its per-hit
     * setup on every row, so they cannot show a gain the two paths share. The loader includes reader setup and writes a single
     * page-sized TestBlock without decoding it. The DSL query is built before timing; query extraction, scoring, sorting, and
     * content loading run per hit, with source cursors reused per leaf. Output equality and positive scores are checked before
     * timing. TestBlock uses test lists and byte copies rather than the production compute block, so this is a wrapper-level
     * comparison, not an end-to-end ES|QL throughput measurement.
     * <p>
     * The stored-source cells have one word per chunk, so they time scoring. The synthetic-source cells read original values of
     * about {@value #LOGSDB_WORDS_PER_CHUNK} words per chunk from TSDB binary doc values, as a logsdb index stores them. The
     * multi-field cells add the per-row {@code _ignored_source} check for the parent's preserved value: one over a segment without
     * {@code _ignored_source}, as with the keyword multi-field tests' mapping, and one where every document has an entry there.
     */
    public void testSemanticChunksLoaderBenchmark() throws IOException {
        assumeTrue("loader benchmark", Booleans.parseBoolean(System.getProperty("tests.bench"), false));
        List<BenchmarkCell> cells = new ArrayList<>();
        for (int chunksPerDoc : new int[] { 1, 10, 100 }) {
            cells.add(denseCell(BenchmarkIndex.STORED, chunksPerDoc, 1, 1, 5));
        }
        for (int chunksPerDoc : new int[] { 1, 10, 100 }) {
            cells.add(sparseCell(BenchmarkIndex.STORED, 10, chunksPerDoc, 1, 1, 5));
        }
        cells.add(sparseCell(BenchmarkIndex.STORED, 50, 10, 1, 1, 5));
        cells.add(denseCell(BenchmarkIndex.SYNTHETIC_TSDB, 10, LOGSDB_WORDS_PER_CHUNK, 5));
        cells.add(sparseCell(BenchmarkIndex.SYNTHETIC_TSDB, 50, 10, LOGSDB_WORDS_PER_CHUNK, 5));
        cells.add(denseCell(BenchmarkIndex.MULTI_FIELD, 10, LOGSDB_WORDS_PER_CHUNK, 5));
        cells.add(denseCell(BenchmarkIndex.MULTI_FIELD_WITH_IGNORED_SOURCE, 10, LOGSDB_WORDS_PER_CHUNK, 5));
        List<String> table = new ArrayList<>();
        table.add(
            Strings.format(
                BENCHMARK_HEADER_FORMAT,
                "embedding",
                "source",
                "query tokens",
                "chunks/doc",
                "num_chunks",
                "loader mean",
                "loader med",
                "dsl mean",
                "dsl med",
                "dsl/loader mean",
                "dsl/loader med"
            )
        );
        for (BenchmarkCell cell : cells) {
            runBenchmarkCell(cell, table);
        }
        logger.info("Semantic chunks loader benchmark, ns per row, {} documents per cell:\n{}", BENCHMARK_DOCS, String.join("\n", table));
    }

    private static final int BENCHMARK_DOCS = 1_000;

    /** About the length of a chunk that the default chunking settings produce. */
    private static final int LOGSDB_WORDS_PER_CHUNK = 200;

    private static final String BENCHMARK_HEADER_FORMAT = "%-9s %-14s %12s %10s %10s %12s %12s %12s %12s %15s %14s";

    private static final String BENCHMARK_ROW_FORMAT = "%-9s %-14s %12s %10d %10d %12.0f %12.0f %12.0f %12.0f %15.2f %14.2f";

    /** The keyword parent of the multi-field cells and the field that a document of those cells keeps in {@code _ignored_source}. */
    private static final String BENCHMARK_PARENT = "article";

    private static final String BENCHMARK_PRESERVED = "labels";

    /** How the benchmark's index keeps the original values that chunk offsets point into. */
    private enum BenchmarkIndex {
        /** Parsed from stored {@code _source}. */
        STORED("stored", false, false),
        /** The field's own {@code .input} TSDB binary doc values under synthetic {@code _source}, as in logsdb. */
        SYNTHETIC_TSDB("synth-tsdb", false, false),
        /** {@link #SYNTHETIC_TSDB} for a multi-field of a keyword, after a per-row {@code _ignored_source} check for the parent. */
        MULTI_FIELD("synth-tsdb", true, false),
        /** {@link #MULTI_FIELD} where every document keeps another field in {@code _ignored_source}, which the check decodes. */
        MULTI_FIELD_WITH_IGNORED_SOURCE("synth-tsdb+ign", true, true);

        private final String label;
        private final boolean multiField;
        private final boolean ignoredSource;

        BenchmarkIndex(String label, boolean multiField, boolean ignoredSource) {
            this.label = label;
            this.multiField = multiField;
            this.ignoredSource = ignoredSource;
        }

        Settings settings() {
            return this == STORED ? Settings.EMPTY : syntheticSourceWithDocValuesProvenance();
        }

        String fieldName() {
            return multiField ? BENCHMARK_PARENT + ".semantic" : FIELD;
        }
    }

    /** One benchmark document layout and query, timed for each {@code num_chunks}; the multi-field layouts are dense only. */
    private record BenchmarkCell(
        BenchmarkIndex index,
        boolean dense,
        int queryTokens,
        int chunksPerDoc,
        int wordsPerChunk,
        int[] numChunks
    ) {
        BenchmarkCell {
            assert dense || index.multiField == false : "the multi-field benchmark mapping is dense";
        }
    }

    private static BenchmarkCell denseCell(BenchmarkIndex index, int chunksPerDoc, int wordsPerChunk, int... numChunks) {
        return new BenchmarkCell(index, true, 0, chunksPerDoc, wordsPerChunk, numChunks);
    }

    private static BenchmarkCell sparseCell(BenchmarkIndex index, int queryTokens, int chunksPerDoc, int wordsPerChunk, int... numChunks) {
        return new BenchmarkCell(index, false, queryTokens, chunksPerDoc, wordsPerChunk, numChunks);
    }

    /** Checks the cell against the DSL without timing, then times both paths and adds a row per {@code num_chunks} to the table. */
    private void runBenchmarkCell(BenchmarkCell cell, List<String> table) throws IOException {
        String fieldName = cell.index().fieldName();
        var mapperService = createMapperService(cell.index().settings(), benchmarkMapping(cell));
        InferenceResults results = cell.dense() ? denseResults(1, 0.5, 0.25, 0.125) : sparseQuery(cell.queryTokens());
        withIndexedDocs(mapperService, benchmarkDoc(cell), BENCHMARK_DOCS, indexed -> {
            assertThat(indexed.searcher().getIndexReader().leaves(), hasSize(1));
            ParentDoc parent = indexed.parents().getFirst();
            if (cell.index().multiField) {
                assertThat(
                    "only the cell that keeps a field in _ignored_source has it in its segment",
                    parent.leaf().reader().getFieldInfos().fieldInfo(IgnoredSourceFieldMapper.NAME) != null,
                    equalTo(cell.index().ignoredSource)
                );
            }
            var fieldType = semanticFieldType(mapperService, fieldName);
            Query query = indexed.context().toQuery(fieldType.semanticQuery(results, null, 1f, null)).query();
            var scored = SemanticTextChunkUtils.extractOffsetAndScores(
                indexed.context(),
                parent.leaf().reader(),
                fieldType,
                parent.localDocId(),
                SemanticTextChunkUtils.extractQueries(fieldType.getEmbeddingsField(), fieldType.getModelSettings().taskType(), query)
            );
            assertThat(scored, hasSize(cell.chunksPerDoc()));
            assertTrue("every benchmark chunk must match query tokens or the dense query", scored.stream().allMatch(c -> c.score() > 0));
            for (int numChunks : cell.numChunks()) {
                CheckedSupplier<TestBlock, IOException> loader = () -> loadBenchmarkPage(
                    mapperService,
                    indexed,
                    fieldName,
                    results,
                    numChunks
                );
                CheckedSupplier<List<List<String>>, IOException> dsl = () -> dslRows(
                    mapperService,
                    indexed,
                    fieldName,
                    query,
                    numChunks,
                    true
                );
                List<List<String>> expected = dsl.get();
                assertThat(expected, hasSize(BENCHMARK_DOCS));
                try (TestBlock actual = loader.get()) {
                    assertThat(actual.size(), equalTo(BENCHMARK_DOCS));
                    for (int row = 0; row < BENCHMARK_DOCS; row++) {
                        assertThat(expected.get(row), hasSize(Math.min(numChunks, cell.chunksPerDoc())));
                        assertThat(texts(actual.get(row)), equalTo(expected.get(row)));
                    }
                }
                table.add(benchmarkRow(cell, numChunks, nanosPerRow(loader, dsl)));
            }
        });
    }

    /** Absolute nanoseconds per row first: loader mean and median, then DSL mean and median, then the two {@code dsl/loader} ratios. */
    private static String benchmarkRow(BenchmarkCell cell, int numChunks, double[][] nanos) {
        return Strings.format(
            BENCHMARK_ROW_FORMAT,
            (cell.dense() ? "dense" : "sparse") + (cell.index().multiField ? "-mf" : ""),
            cell.index().label,
            cell.dense() ? "-" : Integer.toString(cell.queryTokens()),
            cell.chunksPerDoc(),
            numChunks,
            nanos[0][0],
            nanos[0][1],
            nanos[1][0],
            nanos[1][1],
            nanos[1][0] / nanos[0][0],
            nanos[1][1] / nanos[0][1]
        );
    }

    /** One page in the benchmark's single segment; bytes remain bytes until the untimed correctness check. */
    private TestBlock loadBenchmarkPage(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        InferenceResults results,
        int numChunks
    ) throws IOException {
        BlockLoader loader = chunksLoader(mapperService, fieldName, results, numChunks, true);
        LeafReaderContext leaf = indexed.parents().getFirst().leaf();
        try (
            var reader = loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(100)), leaf);
            var builder = loader.builder(TestBlock.factory(), indexed.parents().size())
        ) {
            var fields = storedFields(mapperService, leaf, true);
            for (ParentDoc parent : indexed.parents()) {
                fields.advanceTo(parent.localDocId());
                reader.read(parent.localDocId(), fields, builder);
            }
            return (TestBlock) builder.build();
        }
    }

    /** Keeps returned contents observable without visiting or decoding them inside the measured interval. */
    private static volatile Object benchmarkResult;

    /**
     * Mean and median nanoseconds per row for each path, each reading all {@link #BENCHMARK_DOCS} rows per call. Both warm-up and
     * timed iterations alternate which path runs first. Returned results escape after timing; block release is also untimed.
     */
    private static double[][] nanosPerRow(CheckedSupplier<?, IOException> first, CheckedSupplier<?, IOException> second)
        throws IOException {
        List<CheckedSupplier<?, IOException>> paths = List.of(first, second);
        int iterations = 20;
        long[][] nanos = new long[2][iterations];
        try {
            for (int i = 0; i < 5; i++) {
                for (int turn = 0; turn < 2; turn++) {
                    consumeBenchmarkResult(paths.get((i + turn) % 2).get());
                }
            }
            for (int i = 0; i < iterations; i++) {
                for (int turn = 0; turn < 2; turn++) {
                    int path = (i + turn) % 2;
                    long start = System.nanoTime();
                    Object result = paths.get(path).get();
                    nanos[path][i] = System.nanoTime() - start;
                    consumeBenchmarkResult(result);
                }
            }
        } finally {
            benchmarkResult = null;
        }
        double[][] perRow = new double[2][2];
        for (int path = 0; path < 2; path++) {
            Arrays.sort(nanos[path]);
            perRow[path][0] = (double) LongStream.of(nanos[path]).sum() / iterations / BENCHMARK_DOCS;
            perRow[path][1] = (nanos[path][iterations / 2 - 1] + nanos[path][iterations / 2]) / 2.0 / BENCHMARK_DOCS;
        }
        return perRow;
    }

    private static void consumeBenchmarkResult(Object result) {
        benchmarkResult = result;
        if (result instanceof BlockLoader.Block block) {
            block.close();
        }
    }

    private static Map<String, Object> sparseField() {
        return Map.of(
            "type",
            "semantic_text",
            "inference_id",
            ".elser-2-elasticsearch",
            "model_settings",
            Map.of("task_type", "sparse_embedding")
        );
    }

    /**
     * The first {@code tokens} of the benchmark's 50 sparse tokens, {@code t0} first, with weights falling from 1 but staying above 0.
     * Every benchmark chunk has {@code t0} and four more of them, so every chunk matches any of these queries.
     */
    private static TextExpansionResults sparseQuery(int tokens) {
        List<WeightedToken> weighted = IntStream.range(0, tokens)
            .mapToObj(i -> new WeightedToken("t" + i, 1f - i / (float) tokens))
            .toList();
        return new TextExpansionResults(DEFAULT_RESULTS_FIELD, weighted, false);
    }

    private static String benchmarkMapping(BenchmarkCell cell) throws IOException {
        if (cell.index().multiField == false) {
            return mapping(cell.dense() ? denseField("float", null) : sparseField());
        }
        Map<String, Object> properties = new LinkedHashMap<>(keywordMultiFieldProperties());
        if (cell.index().ignoredSource) {
            properties.put(BENCHMARK_PRESERVED, Map.of("type", "keyword", "synthetic_source_keep", "all"));
        }
        return toJson(Map.of("_doc", Map.of("properties", properties)));
    }

    private BytesReference benchmarkDoc(BenchmarkCell cell) throws IOException {
        String sourceField = cell.index().multiField ? BENCHMARK_PARENT : FIELD;
        var doc = benchmarkDoc(sourceField, cell.index().fieldName(), cell.dense(), cell.chunksPerDoc(), cell.wordsPerChunk());
        if (cell.index().ignoredSource == false) {
            return doc;
        }
        Map<String, Object> withPreserved = new LinkedHashMap<>(XContentHelper.convertToMap(doc, false, XContentType.JSON).v2());
        withPreserved.put(BENCHMARK_PRESERVED, "kept in _ignored_source");
        return new BytesArray(toJson(withPreserved));
    }

    /**
     * A document of {@code chunks} chunks of {@code wordsPerChunk} distinct words with random embeddings, 4 dense dimensions or 5 of
     * 50 sparse tokens, with the text in {@code sourceField} and the chunks in {@code fieldName}.
     */
    private BytesReference benchmarkDoc(String sourceField, String fieldName, boolean dense, int chunks, int wordsPerChunk) {
        StringBuilder text = new StringBuilder();
        List<String> chunkJson = new ArrayList<>();
        for (int i = 0; i < chunks; i++) {
            int start = text.length();
            for (int word = 0; word < wordsPerChunk; word++) {
                if (word > 0) {
                    text.append(' ');
                }
                text.append("word").append(i * wordsPerChunk + word);
            }
            String embeddings;
            if (dense) {
                embeddings = Strings.format("[%f, %f, %f, 1]", random().nextFloat(), random().nextFloat(), random().nextFloat());
            } else {
                Map<String, Float> tokens = new LinkedHashMap<>();
                tokens.put("t0", 1f);
                while (tokens.size() < 5) {
                    tokens.put("t" + randomIntBetween(1, 49), 0.1f + random().nextFloat());
                }
                embeddings = tokens.entrySet().stream().map(e -> "\"" + e.getKey() + "\":" + e.getValue()).collect(joining(",", "{", "}"));
            }
            chunkJson.add(chunk(start, text.length(), embeddings));
            text.append(' ');
        }
        String settings = dense ? denseModelSettings("float") : "{ \"task_type\": \"sparse_embedding\" }";
        String inferenceId = dense ? "float-endpoint" : ".elser-2-elasticsearch";
        return doc(sourceField, fieldName, inferenceId, settings, String.join(",", chunkJson), text.toString().strip());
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

    /** Reads the first parent's row, charging the chunks to {@code breaker} as ES|QL does. */
    private static List<String> readFirstRow(BlockLoader loader, MapperService mapperService, IndexedDocs indexed, CircuitBreaker breaker)
        throws IOException {
        ParentDoc parent = indexed.parents().getFirst();
        try (
            var reader = loader.rowStrideReader(breaker, parent.leaf());
            var builder = new ChargingBuilder(loader.builder(TestBlock.factory(), 1), breaker)
        ) {
            var fields = storedFields(mapperService, parent.leaf(), true);
            fields.advanceTo(parent.localDocId());
            reader.read(parent.localDocId(), fields, builder);
            return texts(((TestBlock) builder.build()).get(0));
        }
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
        return readRows(chunksLoader(mapperService, fieldName, results, numChunks, scoreOrder), mapperService, parents, sourceAllowed);
    }

    private List<List<String>> readRows(BlockLoader loader, MapperService mapperService, List<ParentDoc> parents, boolean sourceAllowed)
        throws IOException {
        Map<LeafReaderContext, BlockLoader.RowStrideReader> readers = new IdentityHashMap<>();
        Map<LeafReaderContext, BlockLoaderStoredFieldsFromLeafLoader> storedFields = new IdentityHashMap<>();
        Map<LeafReaderContext, Integer> lastDocs = new IdentityHashMap<>();
        List<List<String>> rows = new ArrayList<>();
        try {
            for (ParentDoc parent : parents) {
                LeafReaderContext leaf = parent.leaf();
                // As ValuesSourceReaderOperator does: a reader that can't go on from this document is closed and built again
                BlockLoader.RowStrideReader existing = readers.get(leaf);
                if (existing != null && existing.canReuse(parent.localDocId()) == false) {
                    readers.remove(leaf);
                    existing.close();
                }
                if (readers.containsKey(leaf) == false) {
                    readers.put(leaf, loader.rowStrideReader(newLimitedBreaker(ByteSizeValue.ofMb(100)), leaf));
                }
                // The caller supplies fresh source cursors when moving backwards; native synthetic source iterators are forward-only.
                if (storedFields.containsKey(leaf) == false || parent.localDocId() < lastDocs.get(leaf)) {
                    storedFields.put(leaf, storedFields(mapperService, leaf, sourceAllowed));
                }
                lastDocs.put(leaf, parent.localDocId());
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
        var fieldType = semanticFieldType(mapperService, fieldName);
        Query query = indexed.context().toQuery(fieldType.semanticQuery(results, null, 1f, null)).query();
        return dslRows(mapperService, indexed, fieldName, query, numChunks, scoreOrder);
    }

    /** The DSL query is already built; the highlighter extracts the chunk-scoring clauses anew for every hit. */
    private List<List<String>> dslRows(
        MapperService mapperService,
        IndexedDocs indexed,
        String fieldName,
        Query query,
        int numChunks,
        boolean scoreOrder
    ) throws IOException {
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        // The fetch phase creates its leaf loaders once per leaf and advances them for each hit
        Map<LeafReaderContext, BlockLoaderStoredFieldsFromLeafLoader> storedFieldsByLeaf = new IdentityHashMap<>();
        List<List<String>> rows = new ArrayList<>();
        for (ParentDoc parent : indexed.parents()) {
            List<Query> queries = SemanticTextChunkUtils.extractQueries(
                fieldType.getEmbeddingsField(),
                fieldType.getModelSettings().taskType(),
                query
            );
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
            BlockLoaderStoredFieldsFromLeafLoader fields = storedFieldsByLeaf.get(parent.leaf());
            if (fields == null) {
                fields = storedFields(mapperService, parent.leaf(), true);
                storedFieldsByLeaf.put(parent.leaf(), fields);
            }
            fields.advanceTo(parent.localDocId());
            Map<String, SemanticFieldContent> contents = new HashMap<>();
            List<String> texts = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                var offset = chunks.get(i).offset();
                if (contents.containsKey(offset.field()) == false) {
                    var sourceType = mapperService.mappingLookup().getFieldType(offset.field());
                    contents.put(
                        offset.field(),
                        SemanticFieldContent.chunkContentSource(
                            fieldType,
                            sourceType,
                            mapperService.mappingLookup(),
                            mapperService.getIndexSettings(),
                            parent.leaf(),
                            parent.localDocId()
                        ).load(indexed.context(), parent.leaf(), fields.source(), parent.localDocId())
                    );
                }
                texts.add((String) contents.get(offset.field()).resolve(offset));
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
        return chunksLoader(mapperService, fieldName, results, numChunks, score, null, warnings);
    }

    private BlockLoader chunksLoader(
        MapperService mapperService,
        String fieldName,
        InferenceResults results,
        int numChunks,
        boolean score,
        @Nullable HighlightTags tags,
        Warnings warnings
    ) {
        var fieldType = (SemanticTextFieldType) mapperService.mappingLookup().getFieldType(fieldName);
        QueryBuilder rewritten = new InterceptedInferenceMatchQueryBuilder(
            new MatchQueryBuilder(fieldName, "query"),
            Map.of(new FullyQualifiedInferenceId(LOCAL_CLUSTER_GROUP_KEY, fieldType.getSearchInferenceId()), results)
        );
        return fieldType.blockLoader(blockLoaderContext(mapperService, chunksConfig(numChunks, score, tags, rewritten), warnings));
    }

    private static SemanticChunks chunksConfig(int numChunks, boolean scoreOrder, QueryBuilder rewritten) {
        return chunksConfig(numChunks, scoreOrder, null, rewritten);
    }

    private static SemanticChunks chunksConfig(int numChunks, boolean scoreOrder, @Nullable HighlightTags tags, QueryBuilder rewritten) {
        return new SemanticChunks(numChunks, scoreOrder, tags, "query", rewritten, null);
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
            Map.of(
                "task_type",
                "text_embedding",
                "dimensions",
                dims(elementType),
                "similarity",
                similarity(elementType),
                "element_type",
                elementType
            )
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
        return Strings.format(
            """
                { "task_type": "text_embedding", "dimensions": %d, "similarity": "%s", "element_type": "%s" }""",
            dims(elementType),
            similarity(elementType),
            elementType
        );
    }

    /** Two bytes make 16 {@code bit} dimensions; the other element types have 4. */
    private static int dims(String elementType) {
        return elementType.equals("bit") ? 16 : 4;
    }

    /** A {@code bit} vector only supports {@code l2_norm}. */
    private static String similarity(String elementType) {
        return elementType.equals("bit") ? "l2_norm" : "cosine";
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
        return doc(sourceField, fieldName, inferenceId, modelSettings, chunks, TEXT);
    }

    private static BytesReference doc(
        String sourceField,
        String fieldName,
        String inferenceId,
        String modelSettings,
        String chunks,
        String text
    ) {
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
            }""", sourceField, text, fieldName, inferenceId, modelSettings, sourceField, chunks));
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

    /** The value of {@code title} in {@link #copyToDoc()}. */
    private static final String TITLE = "alpha beta gamma delta";

    private static final String HIDDEN_WARNING = "Chunk loading skipped chunks of [" + FIELD + "] that the user is not allowed to read";

    /** When the chunks themselves are hidden every row is null, and the warning names the access that would return them. */
    private static final String NULL_WARNING = "Chunk loading returns null for ["
        + FIELD
        + "]: the user is not allowed to read its chunks; reading them needs access to ["
        + FIELD
        + ".*]";

    /** {@code title} is a {@code copy_to} source of the semantic field. */
    private static String copyToMapping(String titleType) throws IOException {
        return copyToMapping(Map.of("type", titleType));
    }

    /** {@code title}, mapped as given but for its {@code copy_to}, is a {@code copy_to} source of the semantic field. */
    private static String copyToMapping(Map<String, Object> title) throws IOException {
        Map<String, Object> withCopyTo = new LinkedHashMap<>(title);
        withCopyTo.put("copy_to", FIELD);
        return toJson(Map.of("_doc", Map.of("properties", Map.of("title", withCopyTo, FIELD, denseField("float", null)))));
    }

    private static Settings syntheticSource() {
        return Settings.builder().put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC).build();
    }

    private static Settings syntheticSourceWithDocValuesProvenance() {
        return Settings.builder()
            .put(syntheticSource())
            .put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), true)
            .build();
    }

    /**
     * Wraps the index's reader as security does for a role with the given field permissions. Metadata fields are always granted. A
     * field counts as mapped when the mapping has it.
     */
    private static CheckedFunction<DirectoryReader, DirectoryReader, IOException> secure(
        MapperService mapperService,
        FieldPermissionsDefinition definition
    ) {
        var permissions = new FieldPermissions(definition);
        return reader -> permissions.filter(
            reader,
            mapperService.getIndexSettings(),
            name -> mapperService.mappingLookup().getFieldType(name) != null
        );
    }

    /**
     * The semantic field holds {@code "one two three four"} in three chunks and its {@code copy_to} source {@code title} holds
     * {@code "alpha beta gamma delta"} in three more. Against {@code [1, 0, 0, 0]} they rank: "alpha beta", "gamma", "two three", then
     * "one" and "delta" (tied before quantization) and "four", which points slightly away so quantization cannot rank it above "one".
     */
    private static BytesReference copyToDoc() {
        return docWithSources(
            Map.of("title", TITLE, FIELD, TEXT),
            List.of(Map.entry(FIELD, copyToChunks()), Map.entry("title", titleChunks()))
        );
    }

    /** {@link #copyToDoc()}, with the chunks that ingest also stores for {@code title} when it is a {@code semantic_text} field. */
    private static BytesReference copyToDocWithSemanticTitle() throws IOException {
        Map<String, Object> titleInference = Map.of(
            "inference_id",
            "float-endpoint",
            "model_settings",
            parseJson(denseModelSettings("float")),
            "chunks",
            Map.of("title", parseJson("{ \"chunks\": [" + titleChunks() + "] }").get("chunks"))
        );
        Map<String, Object> doc = new LinkedHashMap<>(XContentHelper.convertToMap(copyToDoc(), false, XContentType.JSON).v2());
        @SuppressWarnings("unchecked") // _inference_fields is an object
        Map<String, Object> copied = (Map<String, Object>) doc.get("_inference_fields");
        Map<String, Object> inferenceFields = new LinkedHashMap<>(copied);
        inferenceFields.put("title", Map.of("inference", titleInference));
        doc.put("_inference_fields", inferenceFields);
        return new BytesArray(toJson(doc));
    }

    private static String copyToChunks() {
        return String.join(",", chunk(0, 3, "[0, 1, 0, 0]"), chunk(4, 13, "[0.5, 0.5, 0, 0]"), chunk(14, 18, "[-0.1, 0, 1, 0]"));
    }

    private static String titleChunks() {
        return String.join(",", chunk(0, 10, "[1, 0, 0, 0]"), chunk(11, 16, "[0.8, 0.2, 0, 0]"), chunk(17, 22, "[0, 0, 0, 1]"));
    }

    private static String chunk(int start, int end, String embeddings) {
        return Strings.format("""
            { "start_offset": %d, "end_offset": %d, "embeddings": %s }""", start, end, embeddings);
    }

    /**
     * A document with the given values for its source fields and, for each, the JSON objects of the chunks of {@link #FIELD} that
     * ingest keyed by it.
     */
    private static BytesReference docWithSources(Map<String, Object> values, List<Map.Entry<String, String>> chunksBySource) {
        return docWithSources(FIELD, values, chunksBySource);
    }

    private static BytesReference docWithSources(
        String fieldName,
        Map<String, Object> values,
        List<Map.Entry<String, String>> chunksBySource
    ) {
        Map<String, Object> chunks = new LinkedHashMap<>();
        for (var entry : chunksBySource) {
            chunks.put(entry.getKey(), parseJson("{ \"chunks\": [" + entry.getValue() + "] }").get("chunks"));
        }
        Map<String, Object> inference = Map.of(
            "inference_id",
            "float-endpoint",
            "model_settings",
            parseJson(denseModelSettings("float")),
            "chunks",
            chunks
        );
        Map<String, Object> doc = new LinkedHashMap<>(values);
        doc.put("_inference_fields", Map.of(fieldName, Map.of("inference", inference)));
        try {
            return new BytesArray(toJson(doc));
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static Map<String, Object> parseJson(String json) {
        return XContentHelper.convertToMap(XContentType.JSON.xContent(), json, false);
    }

    /** Charges what is appended to a breaker, as the block builders of ES|QL do, and gives it back when closed. */
    private static class ChargingBuilder implements BlockLoader.BytesRefBuilder {
        private final BlockLoader.BytesRefBuilder delegate;
        private final CircuitBreaker breaker;
        private long reserved;

        ChargingBuilder(BlockLoader.Builder delegate, CircuitBreaker breaker) {
            this.delegate = (BlockLoader.BytesRefBuilder) delegate;
            this.breaker = breaker;
        }

        @Override
        public BlockLoader.BytesRefBuilder appendBytesRef(BytesRef value) {
            breaker.addEstimateBytesAndMaybeBreak(value.length, "test");
            reserved += value.length;
            delegate.appendBytesRef(value);
            return this;
        }

        @Override
        public BlockLoader.BytesRefBuilder appendBytesReference(BytesReference value) {
            return appendBytesRef(value.toBytesRef());
        }

        @Override
        public BlockLoader.Block build() {
            return delegate.build();
        }

        @Override
        public BlockLoader.Builder appendNull() {
            delegate.appendNull();
            return this;
        }

        @Override
        public BlockLoader.Builder beginPositionEntry() {
            delegate.beginPositionEntry();
            return this;
        }

        @Override
        public BlockLoader.Builder endPositionEntry() {
            delegate.endPositionEntry();
            return this;
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-reserved);
            reserved = 0;
            delegate.close();
        }
    }

    private static String toJson(Map<String, ?> map) throws IOException {
        return Strings.toString(XContentFactory.jsonBuilder().map(map));
    }
}
