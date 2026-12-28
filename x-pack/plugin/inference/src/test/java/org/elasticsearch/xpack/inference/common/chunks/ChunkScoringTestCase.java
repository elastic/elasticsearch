/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCache;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BitSet;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.diskbbq.TrialLicenseStateDiskBBQPlugin;
import org.elasticsearch.xpack.inference.InferencePlugin;
import org.elasticsearch.xpack.inference.Utils;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;
import org.elasticsearch.xpack.inference.mapper.SemanticInferenceMetadataFieldsMapperTests;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.zip.GZIPInputStream;

import static org.elasticsearch.xpack.core.ml.inference.trainedmodel.InferenceConfig.DEFAULT_RESULTS_FIELD;
import static org.hamcrest.Matchers.equalTo;

/**
 * Shared setup for tests that score the chunks of the sample document in {@code common/chunks/} (a Wikipedia article with 66 chunks per
 * field), the way the DSL {@code semantic} highlighter does.
 */
abstract class ChunkScoringTestCase extends MapperServiceTestCase {
    static final String SEMANTIC_FIELD_E5 = "body-e5";
    static final String SEMANTIC_FIELD_E5_DISK_BBQ = "body-e5-disk_bbq";
    static final String SEMANTIC_FIELD_ELSER = "body-elser";

    /**
     * The indexed documents: every parent, in index order, with the segment it is in and its id local to that segment, and a search
     * context that has the index's searcher.
     */
    record IndexedDocs(IndexSearcher searcher, List<ParentDoc> parents, SearchExecutionContext context) {}

    record ParentDoc(LeafReaderContext leaf, int localDocId) {}

    private TestThreadPool threadPool;
    private ClusterService clusterService;
    private ModelRegistry modelRegistry;

    /**
     * The mappings of the fixtures carry their own {@code model_settings}, so the registry is only consulted by a {@code semantic_text}
     * field that declares none. It knows no endpoints, so such a field has no model settings. The disk BBQ plugin, with a trial license,
     * provides the vectors format that the codec writes {@code bbq_disk} fields with.
     */
    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new InferencePlugin(Settings.EMPTY) {
            @Override
            protected Supplier<ModelRegistry> getModelRegistry() {
                return ChunkScoringTestCase.this::emptyModelRegistry;
            }
        }, new TrialLicenseStateDiskBBQPlugin(Settings.EMPTY));
    }

    private synchronized ModelRegistry emptyModelRegistry() {
        if (modelRegistry == null) {
            threadPool = createThreadPool();
            clusterService = ClusterServiceUtils.createClusterService(threadPool);
            modelRegistry = new ModelRegistry(clusterService, new NoOpClient(threadPool), Utils.noopInferenceIndexMappingManager());
            modelRegistry.clusterChanged(new ClusterChangedEvent("init", clusterService.state(), clusterService.state()) {
                @Override
                public boolean localNodeMaster() {
                    return false;
                }
            });
        }
        return modelRegistry;
    }

    @After
    private void closeModelRegistryServices() {
        Releasables.close(clusterService, threadPool);
    }

    final Map<String, Object> readQueries() throws IOException {
        var input = Streams.readFully(ChunkScoringTestCase.class.getResourceAsStream("queries.json"));
        return XContentHelper.convertToMap(input, false, XContentType.JSON).v2();
    }

    final String readMappings() throws IOException {
        return Streams.readFully(ChunkScoringTestCase.class.getResourceAsStream("mappings.json")).utf8ToString();
    }

    final MapperService createDefaultMapperService(boolean useLegacyFormat) throws IOException {
        return createMapperService(useLegacyFormat, readMappings());
    }

    final MapperService createMapperService(boolean useLegacyFormat, String mappings) throws IOException {
        if (useLegacyFormat) {
            Settings settings = SemanticInferenceMetadataFieldsMapperTests.randomIndexSettings(true);
            MapperService mapperService = createMapperService(
                IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(settings),
                settings,
                mapping(b -> {})
            );
            merge(mapperService, mappings);
            return mapperService;
        }
        return createMapperService(Settings.EMPTY, mappings);
    }

    static BytesReference readSampleDoc(boolean useLegacyFormat) throws IOException {
        String fileName = useLegacyFormat ? "sample-doc-legacy.json.gz" : "sample-doc.json.gz";
        try (var in = new GZIPInputStream(ChunkScoringTestCase.class.getResourceAsStream(fileName))) {
            return new BytesArray(in.readAllBytes());
        }
    }

    /**
     * Indexes {@code numDocs} copies of {@code source} into a single segment, so that every parent but the first has the chunks of an
     * earlier parent before it.
     */
    final void withIndexedDocs(
        MapperService mapperService,
        BytesReference source,
        int numDocs,
        CheckedConsumer<IndexedDocs, IOException> test
    ) throws IOException {
        withSegments(mapperService, List.of(Collections.nCopies(numDocs, source)), test);
    }

    /**
     * Indexes {@code segments} so that every inner list is exactly one segment, in order, and no segments are merged. The layout is
     * explicit because block loaders score a parent within its segment: where a parent sits relative to the previous parent, and how
     * many segments the shard has, change what they must compute. The search execution context has the index's searcher, as the DSL has
     * when it rewrites a query.
     */
    final void withSegments(
        MapperService mapperService,
        List<List<BytesReference>> segments,
        CheckedConsumer<IndexedDocs, IOException> test
    ) throws IOException {
        withSegments(mapperService, segments, Set.of(), test);
    }

    /**
     * Same as {@link #withSegments(MapperService, List, CheckedConsumer)}, and deletes the parents at the given positions (counted
     * over all segments) together with their chunks. They stay in their segments but are not in the returned parents.
     */
    final void withSegments(
        MapperService mapperService,
        List<List<BytesReference>> segments,
        Set<Integer> deletedParents,
        CheckedConsumer<IndexedDocs, IOException> test
    ) throws IOException {
        withSegments(mapperService, segments, deletedParents, reader -> reader, test);
    }

    /**
     * Same as {@link #withSegments(MapperService, List, Set, CheckedConsumer)}, with the index's reader wrapped as security wraps it
     * (for example by {@code FieldPermissions#filter}) before it gets the shard id that the bit set cache needs.
     */
    final void withSegments(
        MapperService mapperService,
        List<List<BytesReference>> segments,
        Set<Integer> deletedParents,
        CheckedFunction<DirectoryReader, DirectoryReader, IOException> wrapReader,
        CheckedConsumer<IndexedDocs, IOException> test
    ) throws IOException {
        // The codec of the mappings, as on a shard, so that chunks are scored on the vectors a shard stores: quantized or bfloat16 as
        // the mapping says. The test default stores raw float32 vectors, so quantized scores would go untested.
        // Segments are only ever created by the explicit flush after each group of documents
        IndexWriterConfig config = new IndexWriterConfig(new StandardAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE)
            .setRAMBufferSizeMB(1024)
            .setCodec(CodecService.createESDefaultCodec(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null));
        int numDocs = 0;
        int numLuceneDocs = 0;
        List<int[]> blocks = new ArrayList<>();
        try (Directory dir = newDirectory(); IndexWriter iw = new IndexWriter(dir, config)) {
            for (List<BytesReference> segment : segments) {
                for (BytesReference source : segment) {
                    var doc = mapperService.documentMapper()
                        .parse(new SourceToParse(Integer.toString(numDocs++), source, XContentType.JSON));
                    assertNull(doc.dynamicMappingsUpdate());
                    iw.addDocuments(doc.docs());
                    blocks.add(new int[] { numLuceneDocs, numLuceneDocs + doc.docs().size() });
                    numLuceneDocs += doc.docs().size();
                }
                iw.flush();
            }
            if (deletedParents.isEmpty() == false) {
                try (DirectoryReader flushed = DirectoryReader.open(iw)) {
                    for (int parent : deletedParents) {
                        for (int docId = blocks.get(parent)[0]; docId < blocks.get(parent)[1]; docId++) {
                            assertNotEquals("segments are not merged", -1L, iw.tryDeleteDocument(flushed, docId));
                        }
                    }
                }
            }
            numDocs -= deletedParents.size();
            DirectoryReader wrappedReader = DirectoryReader.open(iw);
            try {
                wrappedReader = wrapReader.apply(wrappedReader);
                wrappedReader = wrapInMockESDirectoryReader(wrappedReader);
            } catch (IOException | RuntimeException | Error e) {
                IOUtils.closeWhileHandlingException(wrappedReader);
                throw e;
            }
            try (DirectoryReader reader = wrappedReader) {
                // Random reader wrapping would hide the shard id the bit set cache needs, failing a few runs in a thousand
                IndexSearcher searcher = newSearcher(reader, false);
                List<LeafReaderContext> leaves = searcher.getIndexReader().leaves();
                assertThat("one leaf per segment", leaves.size(), equalTo(segments.size()));
                TopDocs parents = searcher.search(Queries.newNonNestedFilter(IndexVersion.current()), numDocs, Sort.INDEXORDER);
                assertThat(parents.scoreDocs.length, equalTo(numDocs));
                List<ParentDoc> parentDocs = new ArrayList<>();
                for (var scoreDoc : parents.scoreDocs) {
                    LeafReaderContext leaf = leaves.get(ReaderUtil.subIndex(scoreDoc.doc, leaves));
                    parentDocs.add(new ParentDoc(leaf, scoreDoc.doc - leaf.docBase));
                }
                test.accept(new IndexedDocs(searcher, parentDocs, createSearchExecutionContext(mapperService, searcher)));
            }
        }
    }

    /**
     * {@link #assertLeafScorerMatchesStatic} for the parents in index order, with repeats, last to first and shuffled with repeats,
     * with the test framework's query cache and then without one.
     * <p>
     * The scorer walks the chunks with the iterator of their nested filter, a term query. Outside tests nothing caches a term query,
     * so the iterator reads postings, which move past the document they are on when asked to advance to it. The test framework
     * caches queries at random, and a cached filter iterates over a bit set, which stays on that document. Only the run without a
     * cache always checks that the scorer never asks that.
     */
    final void assertLeafScorerMatchesStaticInEveryOrder(
        IndexedDocs indexed,
        SemanticFieldType fieldType,
        List<Query> leafQueries,
        List<ParentDoc> parents
    ) throws IOException {
        assertLeafScorerMatchesStaticInSequences(indexed, fieldType, leafQueries, parents);
        QueryCache testCache = IndexSearcher.getDefaultQueryCache();
        IndexSearcher.setDefaultQueryCache(null);
        try {
            assertLeafScorerMatchesStaticInSequences(indexed, fieldType, leafQueries, parents);
        } finally {
            IndexSearcher.setDefaultQueryCache(testCache);
        }
    }

    private void assertLeafScorerMatchesStaticInSequences(
        IndexedDocs indexed,
        SemanticFieldType fieldType,
        List<Query> leafQueries,
        List<ParentDoc> parents
    ) throws IOException {
        for (List<ParentDoc> sequence : List.of(parents, withRepeats(parents), parents.reversed(), shuffledWithRepeats(parents))) {
            assertLeafScorerMatchesStatic(indexed, fieldType, leafQueries, sequence);
        }
    }

    /**
     * Scores the parents of {@code sequence} in its order with one {@link LeafChunkScorer} per segment, kept for the whole sequence as a
     * chunk reader keeps it, and checks each result against the static helper, which builds everything anew for every parent: the same
     * chunk indices, offsets and float scores.
     */
    private void assertLeafScorerMatchesStatic(
        IndexedDocs indexed,
        SemanticFieldType fieldType,
        List<Query> leafQueries,
        List<ParentDoc> sequence
    ) throws IOException {
        IndexVersion indexVersion = indexed.context().indexVersionCreated();
        Map<LeafReaderContext, LeafChunkScorer> scorers = new IdentityHashMap<>();
        for (ParentDoc parent : sequence) {
            BitSet parents = indexed.context().bitsetFilter(fieldType.getChunksField().parentTypeFilter()).getBitSet(parent.leaf());
            LeafReader reader = parent.leaf().reader();
            LeafChunkScorer scorer = scorers.computeIfAbsent(
                parent.leaf(),
                leaf -> new LeafChunkScorer(parents, indexVersion, reader, fieldType, leafQueries)
            );
            List<OffsetAndScore> expected = SemanticTextChunkUtils.extractOffsetAndScores(
                parents,
                indexVersion,
                reader,
                fieldType,
                parent.localDocId(),
                leafQueries
            );
            assertThat(
                "document [" + parent.localDocId() + "] of segment [" + parent.leaf().ord + "]",
                scorer.scores(parent.localDocId()),
                equalTo(expected)
            );
        }
    }

    static LeafChunkScorer newLeafChunkScorer(
        IndexedDocs indexed,
        SemanticFieldType fieldType,
        List<Query> leafQueries,
        LeafReaderContext leaf
    ) throws IOException {
        return new LeafChunkScorer(
            indexed.context().bitsetFilter(fieldType.getChunksField().parentTypeFilter()).getBitSet(leaf),
            indexed.context().indexVersionCreated(),
            leaf.reader(),
            fieldType,
            leafQueries
        );
    }

    /** Each parent one to three times in a row, in the given order, as when a page holds a document more than once. */
    static List<ParentDoc> withRepeats(List<ParentDoc> parents) {
        List<ParentDoc> repeated = new ArrayList<>();
        for (ParentDoc parent : parents) {
            repeated.addAll(Collections.nCopies(between(1, 3), parent));
        }
        return repeated;
    }

    /** The parents in random order, each one to three times in a row, so segments interleave and go back and forth. */
    static List<ParentDoc> shuffledWithRepeats(List<ParentDoc> parents) {
        List<ParentDoc> shuffled = new ArrayList<>(parents);
        Collections.shuffle(shuffled, random());
        return withRepeats(shuffled);
    }

    /**
     * The chunk-scoring queries the DSL highlighter extracts from the query a semantic {@code match} on the field becomes.
     */
    static List<Query> dslLeafQueries(SearchExecutionContext context, SemanticFieldType fieldType, InferenceResults results)
        throws IOException {
        QueryBuilder semanticQuery = fieldType.semanticQuery(results, null, 1f, null);
        Query luceneQuery = context.toQuery(semanticQuery).query();
        return SemanticTextChunkUtils.extractQueries(fieldType.getEmbeddingsField(), fieldType.getModelSettings().taskType(), luceneQuery);
    }

    @SuppressWarnings("unchecked")
    final MlDenseEmbeddingResults denseFixtureResults() throws IOException {
        List<Number> embeddings = (List<Number>) ((Map<String, Object>) readQueries().get("dense_vector_1")).get("embeddings");
        double[] inference = embeddings.stream().mapToDouble(Number::doubleValue).toArray();
        return new MlDenseEmbeddingResults(DEFAULT_RESULTS_FIELD, inference, false);
    }

    @SuppressWarnings("unchecked")
    final TextExpansionResults sparseFixtureResults() throws IOException {
        Map<String, Number> embeddings = (Map<String, Number>) ((Map<String, Object>) readQueries().get("sparse_vector_1")).get(
            "embeddings"
        );
        List<WeightedToken> tokens = new ArrayList<>();
        embeddings.forEach((token, weight) -> tokens.add(new WeightedToken(token, weight.floatValue())));
        return new TextExpansionResults(DEFAULT_RESULTS_FIELD, tokens, false);
    }

    final SemanticFieldType semanticFieldType(MapperService mapperService, String fieldName) {
        return (SemanticFieldType) mapperService.mappingLookup().getFieldType(fieldName);
    }
}
