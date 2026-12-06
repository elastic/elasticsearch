/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.mapper;

import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xpack.core.inference.chunking.ChunkerUtils;
import org.elasticsearch.xpack.inference.common.chunks.ChunkScoringQueries;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.SemanticTextFieldMapper.SemanticTextFieldType;
import org.elasticsearch.xpack.inference.queries.SemanticMatchResults;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Loads the best-scoring chunks of a {@code semantic_text} field for {@code TOP_SEMANTIC_CHUNKS}. Chunks are scored and picked with
 * the helpers the DSL {@code semantic} highlighter uses, so a row holds the same chunks, in the same order, as a highlighted hit.
 * Each chunk's text is read from the field its offset names, which is how chunks of text copied in through {@code copy_to} are found.
 * <p>
 * Field-level security hides fields by filtering the segment's field infos, so the loader compares them with the unfiltered ones.
 * A row is {@code null} when the chunks themselves are hidden; chunks of a hidden {@code copy_to} source are skipped, because their
 * text is hidden too.
 */
class SemanticChunksBlockLoader implements BlockLoader {
    private static final String ORIGINAL_VALUES_LABEL = "semantic chunks original values";

    private final SemanticTextFieldType fieldType;
    private final SemanticChunks config;
    private final BlockLoaderContext blContext;
    /** The path in {@code _source} of the values assigned directly to the field, which is what its chunks' offsets refer to. */
    private final String ownSourcePath;
    /** The fields without which no chunk can be read: the vectors, the offsets and the binary store of the original values. */
    private final Set<String> chunkFields;
    /** Every field the chunks' text can come from: the field itself and its {@code copy_to} sources. */
    private final Set<String> sourceFields;

    SemanticChunksBlockLoader(SemanticTextFieldType fieldType, SemanticChunks config, BlockLoaderContext blContext) {
        this.fieldType = fieldType;
        this.config = config;
        this.blContext = blContext;
        // Ingest keys a multi-field's chunks by its parent's path, which is also where its direct value fetcher reads
        String parentField = blContext.parentField(fieldType.name());
        this.ownSourcePath = parentField != null ? parentField : fieldType.name();
        this.chunkFields = Set.of(
            SemanticTextField.getEmbeddingsFieldName(fieldType.name()),
            SemanticTextField.getOffsetsFieldName(fieldType.name()),
            SemanticTextField.getOriginalValuesFieldName(fieldType.name())
        );
        this.sourceFields = blContext.sourcePaths(fieldType.name());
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
        Set<String> hidden = hiddenFields(leaf.reader());
        if (hidden.stream().anyMatch(chunkFields::contains)) {
            return new HiddenChunksReader();
        }
        // Sparse token pruning reads term statistics across the whole shard, so it needs the top-level reader
        Query scoringQuery = ChunkScoringQueries.build(fieldType, results, ReaderUtil.getTopLevelContext(leaf).reader());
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
        return new ChunkReader(breaker, leaf, parentBitSet, List.of(scoringQuery), hidden);
    }

    /** The chunk and source fields the segment has but that field-level security hides from this reader. */
    private Set<String> hiddenFields(LeafReader reader) {
        FieldInfos visible = reader.getFieldInfos();
        FieldInfos all = FilterLeafReader.unwrap(reader).getFieldInfos();
        Set<String> hidden = new HashSet<>();
        for (Set<String> fields : List.of(chunkFields, sourceFields)) {
            for (String field : fields) {
                if (all.fieldInfo(field) != null && visible.fieldInfo(field) == null) {
                    hidden.add(field);
                }
            }
        }
        return hidden;
    }

    private void warn(String message) {
        if (blContext.warnings() != null) {
            blContext.warnings().registerWarning(message);
        }
    }

    @Override
    public StoredFieldsSpec rowStrideStoredFieldSpec() {
        return needsSource() ? StoredFieldsSpec.NEEDS_SOURCE : StoredFieldsSpec.NO_REQUIREMENTS;
    }

    /** Original values read from binary doc values need no stored fields unless {@code copy_to} sources are involved. */
    private boolean needsSource() {
        return fieldType.readsOriginalValuesFromDocValues(blContext) == false
            || blContext.sourcePaths(fieldType.name()).equals(Set.of(ownSourcePath)) == false;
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

    /** Reads rows of a segment whose chunks are hidden by field-level security. */
    private class HiddenChunksReader implements RowStrideReader {
        @Override
        public void read(int docId, StoredFields storedFields, Builder builder) {
            warn(hiddenChunksWarning());
            builder.appendNull();
        }

        @Override
        public boolean canReuse(int startingDocID) {
            return true;
        }

        @Override
        public void close() {}

        @Override
        public String toString() {
            return SemanticChunksBlockLoader.this + "[hidden]";
        }
    }

    private String hiddenChunksWarning() {
        return "TOP_SEMANTIC_CHUNKS skipped chunks of [" + fieldType.name() + "] that the user is not allowed to read";
    }

    private class ChunkReader implements RowStrideReader {
        private final CircuitBreaker breaker;
        private final LeafReaderContext leaf;
        private final BitSet parentBitSet;
        private final List<Query> scoringQueries;
        private final Set<String> hiddenSources;
        private final IndexVersion indexVersionCreated = blContext.indexSettings().getIndexVersionCreated();
        private final boolean needsSource = needsSource();
        private final Thread creationThread = Thread.currentThread();

        ChunkReader(CircuitBreaker breaker, LeafReaderContext leaf, BitSet parentBitSet, List<Query> scoringQueries, Set<String> hidden) {
            this.breaker = breaker;
            this.leaf = leaf;
            this.parentBitSet = parentBitSet;
            this.scoringQueries = scoringQueries;
            this.hiddenSources = hidden;
        }

        @Override
        public void read(int docId, StoredFields storedFields, Builder builder) throws IOException {
            List<OffsetAndScore> topChunks = topChunks(docId);
            if (topChunks.isEmpty()) {
                builder.appendNull();
                return;
            }
            List<String> texts = chunkTexts(topChunks, needsSource ? storedFields.source() : Source.empty(null), docId);
            if (texts == null) {
                warn("TOP_SEMANTIC_CHUNKS returns null for [" + fieldType.name() + "]: it has chunks of a non-text input");
                builder.appendNull();
                return;
            }
            BytesRefBuilder bytes = (BytesRefBuilder) builder;
            if (texts.size() > 1) {
                bytes.beginPositionEntry();
            }
            for (String text : texts) {
                bytes.appendBytesRef(new BytesRef(config.numWords() > 0 ? ChunkerUtils.truncateToWords(text, config.numWords()) : text));
            }
            if (texts.size() > 1) {
                bytes.endPositionEntry();
            }
        }

        /** Best score first or, for {@code order: none}, in text order. */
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
            boolean skippedHidden = false;
            for (OffsetAndScore chunk : scored) {
                if (top.size() == config.numChunks()) {
                    break;
                }
                if (hiddenSources.contains(chunk.offset().field())) {
                    skippedHidden = true;
                } else {
                    top.add(chunk);
                }
            }
            if (skippedHidden) {
                warn(hiddenChunksWarning());
            }
            if (config.scoreOrder() == false) {
                top.sort(Comparator.comparingInt(OffsetAndScore::index));
            }
            return top;
        }

        /** The chunks' texts, or {@code null} if one of them is not text. */
        private List<String> chunkTexts(List<OffsetAndScore> chunks, Source source, int docId) throws IOException {
            // Each source field is loaded once per row
            Map<String, SemanticFieldContent> contents = new HashMap<>();
            try {
                return cutTexts(chunks, source, docId, contents);
            } finally {
                // only charged contents are in the map
                for (SemanticFieldContent content : contents.values()) {
                    breaker.addWithoutBreaking(-content.ramBytesUsed());
                }
            }
        }

        private List<String> cutTexts(List<OffsetAndScore> chunks, Source source, int docId, Map<String, SemanticFieldContent> contents)
            throws IOException {
            List<String> texts = new ArrayList<>(chunks.size());
            for (OffsetAndScore chunk : chunks) {
                SemanticFieldContent content = contents.get(chunk.offset().field());
                if (content == null) {
                    content = loadContent(chunk.offset().field(), source, docId);
                    // The values are user-sized and held until the row is cut, but the block builder charges only the chunks. Charged
                    // after the load, as the size is only known then.
                    breaker.addEstimateBytesAndMaybeBreak(content.ramBytesUsed(), ORIGINAL_VALUES_LABEL);
                    contents.put(chunk.offset().field(), content);
                }
                Object resolved;
                try {
                    resolved = content.resolve(chunk.offset());
                } catch (RuntimeException e) {
                    throw new IllegalStateException(failure("cannot resolve the text of", chunk, docId), e);
                }
                if (resolved instanceof Map<?, ?>) {
                    return null;
                }
                texts.add((String) resolved);
            }
            return texts;
        }

        /** Loads a source field as the highlighter does, except that the field itself keeps reading the store its type prefers. */
        private SemanticFieldContent loadContent(String sourceField, Source source, int docId) throws IOException {
            MappedFieldType sourceType = sourceField.equals(ownSourcePath)
                ? fieldType
                : blContext.mappingLookup().getFieldType(sourceField);
            if (sourceType == null) {
                throw new IllegalStateException(
                    "[" + SemanticChunksBlockLoader.this + "] source field [" + sourceField + "] is not mapped"
                );
            }
            return SemanticFieldContent.load(sourceType, blContext, leaf, source, docId);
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
                + chunk.offset().field()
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
