/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.mapper;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xpack.inference.common.chunks.ChunkScoringQueries;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper.SemanticTextFieldType;
import org.elasticsearch.xpack.inference.queries.SemanticMatchResults;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * Loads the best-scoring chunks of a {@code semantic_text} field for chunk ranking. Chunks are scored and picked with
 * the helpers the DSL {@code semantic} highlighter uses, so a row holds the same chunks, in the same order, as a highlighted hit.
 * Only chunks of the field's own values are loaded; chunks of text copied in through {@code copy_to} are skipped. Zero-length chunks,
 * which older indices can hold for empty values, have no text and are never loaded.
 */
class SemanticChunksBlockLoader implements BlockLoader {
    private final SemanticTextFieldType fieldType;
    private final SemanticChunks config;
    private final BlockLoaderContext blContext;
    /** The scoring query of the last top-level reader a reader was built for; {@code null} before the first one. */
    private ScoringQuery builtScoringQuery;
    /** The path in {@code _source} of the values assigned directly to the field, which is what its chunks' offsets refer to. */
    private final String ownSourcePath;

    SemanticChunksBlockLoader(SemanticTextFieldType fieldType, SemanticChunks config, BlockLoaderContext blContext) {
        this.fieldType = fieldType;
        this.config = config;
        this.blContext = blContext;
        // Ingest keys a multi-field's chunks by its parent's path, which its direct value fetcher reads unless the field keeps its original
        // values in binary doc values for synthetic or columnar _source. That store also holds values copied into the parent, so this
        // loader does not yet handle a multi-field whose parent is a copy_to target.
        String parentField = blContext.parentField(fieldType.name());
        this.ownSourcePath = parentField != null ? parentField : fieldType.name();
    }

    @Override
    public Builder builder(BlockFactory factory, int expectedCount) {
        return factory.bytesRefs(expectedCount);
    }

    @Override
    public IOFunction<CircuitBreaker, ColumnAtATimeReader> columnAtATimeReader(LeafReaderContext context) {
        return null;
    }

    @Override
    public RowStrideReader rowStrideReader(CircuitBreaker breaker, LeafReaderContext leaf) throws IOException {
        if (config.queryBuilder() == null) {
            throw new IllegalStateException("[" + this + "] has no resolved query to score chunks with");
        }
        InferenceResults results = SemanticMatchResults.find(
            config.queryBuilder(),
            config.clusterAlias(),
            fieldType.getSearchInferenceId()
        );
        // Sparse token pruning reads term statistics across the whole shard, so it needs the top-level reader
        Query scoringQuery = scoringQuery(results, ReaderUtil.getTopLevelContext(leaf).reader());
        if (scoringQuery == null) {
            // The DSL highlighter returns no snippets without a scoring query
            return ConstantNull.ROW_READER;
        }
        BitSet parentBitSet = fieldType.getChunksField()
            .bitsetProducer()
            .apply(fieldType.getChunksField().parentTypeFilter())
            .getBitSet(leaf);
        if (parentBitSet == null) {
            return ConstantNull.ROW_READER;
        }
        return new ChunkReader(leaf, parentBitSet, List.of(scoringQuery));
    }

    /**
     * Builds the scoring query once per top-level reader, and remembers a {@code null} one too. The query only depends on that reader
     * and the inference results, but ES|QL builds a reader for every segment it reads, and again after a thread change, while sparse
     * token pruning reads the term statistics of every segment of the shard: building it per reader would cost the square of the number
     * of segments. ES|QL builds a new loader whenever a driver moves to a shard, so this builds it once per shard visit.
     * <p>
     * The reader is compared by identity: a reader wrapped by field- or document-level security shares the cache key of the reader it
     * wraps, but not its statistics.
     */
    @Nullable
    private Query scoringQuery(InferenceResults results, IndexReader topLevelReader) throws IOException {
        // No locking: a loader belongs to one operator of one driver, which reads on one thread at a time. The cached ScoringQuery is an
        // immutable record, so a race would only build it twice.
        ScoringQuery built = builtScoringQuery;
        if (built == null || built.topLevelReader() != topLevelReader) {
            built = new ScoringQuery(topLevelReader, ChunkScoringQueries.build(fieldType, results, topLevelReader));
            builtScoringQuery = built;
        }
        return built.query();
    }

    private record ScoringQuery(IndexReader topLevelReader, @Nullable Query query) {}

    @Override
    public StoredFieldsSpec rowStrideStoredFieldSpec() {
        return needsSource()
            ? StoredFieldsSpec.withSourcePaths(blContext.indexSettings().getIgnoredSourceFormat(), Set.of(ownSourcePath))
            : StoredFieldsSpec.NO_REQUIREMENTS;
    }

    /** Only the field's own chunks are read, so binary original values need no stored fields. */
    private boolean needsSource() {
        return fieldType.readsOriginalValuesFromDocValues(blContext) == false;
    }

    @Override
    public boolean supportsOrdinals() {
        return false;
    }

    @Override
    public SortedSetDocValues ordinals(LeafReaderContext context) {
        throw new UnsupportedOperationException();
    }

    @Override
    public String toString() {
        return "SemanticChunksBlockLoader["
            + fieldType.name()
            + ", "
            + config.numChunks()
            + ", "
            + (config.scoreOrder() ? "score" : "none")
            + "]";
    }

    /**
     * Until https://github.com/elastic/elasticsearch/pull/123763 ingest sent empty values to inference, which gave each one a zero-length
     * chunk, and indices created before {@code IndexVersions.SEMANTIC_FIELD_TYPE} read its offsets as they are (see
     * {@link OffsetSourceField}). Such a chunk has no text, and its offsets don't resolve when the value is empty, so it takes no slot.
     * Later indices read {@code [0, 0]} as an input index, which this doesn't count as empty.
     */
    private static boolean isEmptySpan(OffsetSourceFieldMapper.OffsetSource offset) {
        return offset.inputIndex() == null && offset.start() == offset.end();
    }

    private class ChunkReader implements RowStrideReader {
        private final LeafReaderContext leaf;
        private final BitSet parentBitSet;
        private final List<Query> scoringQueries;
        private final IndexVersion indexVersionCreated = blContext.indexSettings().getIndexVersionCreated();
        private final boolean needsSource = needsSource();
        private final Thread creationThread = Thread.currentThread();

        ChunkReader(LeafReaderContext leaf, BitSet parentBitSet, List<Query> scoringQueries) {
            this.leaf = leaf;
            this.parentBitSet = parentBitSet;
            this.scoringQueries = scoringQueries;
        }

        @Override
        public void read(int docId, StoredFields storedFields, Builder builder) throws IOException {
            List<OffsetAndScore> topChunks = topChunks(docId);
            if (topChunks.isEmpty()) {
                builder.appendNull();
                return;
            }
            Source source = needsSource ? storedFields.source() : Source.empty(null);
            SemanticFieldContent content = SemanticFieldContent.load(fieldType, blContext, leaf, source, docId);
            if (content.isEmpty()) {
                if (blContext.warnings() != null) {
                    blContext.warnings()
                        .registerWarning("Chunk loading returns null for [" + fieldType.name() + "]: its original text is missing");
                }
                builder.appendNull();
                return;
            }
            BytesRefBuilder bytes = (BytesRefBuilder) builder;
            if (topChunks.size() > 1) {
                bytes.beginPositionEntry();
            }
            for (OffsetAndScore chunk : topChunks) {
                bytes.appendBytesRef(new BytesRef(chunkText(content, chunk, docId)));
            }
            if (topChunks.size() > 1) {
                bytes.endPositionEntry();
            }
        }

        /**
         * Best score first or, for {@code order: none}, in text order. Only the field's own, non-empty chunks take a slot; the next best
         * takes the place of a chunk that is skipped.
         */
        private List<OffsetAndScore> topChunks(int docId) throws IOException {
            List<OffsetAndScore> scored = SemanticTextChunkUtils.extractOffsetAndScores(
                parentBitSet,
                indexVersionCreated,
                leaf.reader(),
                fieldType,
                docId,
                scoringQueries
            );
            if (scored.isEmpty()) {
                // The helper returns an immutable list when the document has no chunks
                return scored;
            }
            // The same comparator the highlighter uses; the sort is stable, so equal scores keep chunk order
            scored.sort(Comparator.comparingDouble(OffsetAndScore::score).reversed());
            List<OffsetAndScore> top = new ArrayList<>(Math.min(scored.size(), config.numChunks()));
            for (OffsetAndScore chunk : scored) {
                if (top.size() == config.numChunks()) {
                    break;
                }
                if (chunk.offset().field().equals(ownSourcePath) && isEmptySpan(chunk.offset()) == false) {
                    top.add(chunk);
                }
            }
            if (config.scoreOrder() == false) {
                top.sort(Comparator.comparingInt(OffsetAndScore::index));
            }
            return top;
        }

        private String chunkText(SemanticFieldContent content, OffsetAndScore chunk, int docId) {
            Object resolved;
            try {
                resolved = content.resolve(chunk.offset());
            } catch (RuntimeException e) {
                throw new IllegalStateException(failure("cannot resolve the text of", chunk, docId), e);
            }
            if (resolved instanceof String text) {
                return text;
            }
            throw new IllegalStateException(failure("found a non-text value for", chunk, docId));
        }

        private String failure(String what, OffsetAndScore chunk, int docId) {
            return "["
                + SemanticChunksBlockLoader.this
                + "] "
                + what
                + " chunk ["
                + chunk.offset().start()
                + ", "
                + chunk.offset().end()
                + "] of field ["
                + fieldType.name()
                + "] in document ["
                + docId
                + "]";
        }

        @Override
        public boolean canReuse(int startingDocID) {
            return creationThread == Thread.currentThread();
        }

        @Override
        public void close() {}

        @Override
        public String toString() {
            return SemanticChunksBlockLoader.this.toString();
        }
    }
}
