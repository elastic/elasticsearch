/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.mapper;

import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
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
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xpack.core.inference.chunking.ChunkerUtils;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.FieldSubsetReader;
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
 * Loads the best-scoring chunks of a {@code semantic_text} field for chunk ranking. Chunks are scored and picked with
 * the helpers the DSL {@code semantic} highlighter uses, so a row holds the same chunks, in the same order, as a highlighted hit.
 * Each chunk's text is read from the field its offset names, which is how chunks of text copied in through {@code copy_to} are found.
 * <p>
 * Field-level security hides fields by filtering the segment's field infos, so the loader compares them with the unfiltered ones.
 * A row is {@code null} when the chunks themselves are hidden; chunks of a hidden {@code copy_to} source are skipped, because their
 * text is hidden too, which {@code ChunkReader#isHidden} decides from what the filtered reader returns.
 */
class SemanticChunksBlockLoader implements BlockLoader {
    private static final String ORIGINAL_VALUES_LABEL = "semantic chunks original values";

    private final SemanticTextFieldType fieldType;
    private final SemanticChunks config;
    private final BlockLoaderContext blContext;
    /** The scoring query of the last top-level reader a reader was built for; {@code null} before the first one. */
    private ScoringQuery builtScoringQuery;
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
        return new ChunkReader(breaker, leaf, parentBitSet, List.of(scoringQuery), hidden, hasFieldLevelSecurity(leaf.reader()));
    }

    /** Whether field-level security filters the segment, see {@code ChunkReader#isHidden}. */
    private static boolean hasFieldLevelSecurity(LeafReader reader) {
        LeafReader current = reader;
        while (current instanceof FilterLeafReader filter) {
            if (filter instanceof FieldSubsetReader) {
                return true;
            }
            current = filter.getDelegate();
        }
        return false;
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
        // No locking: a loader belongs to one operator of one driver, which reads on one thread at a time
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

    /**
     * The warning for a row that is {@code null} because field-level security hides the chunks themselves, rather than the text of
     * one source. A role that grants the field but not its subfields does that, so the warning names the access that returns them.
     */
    private String nullChunksWarning() {
        return "Chunk loading returns null for ["
            + fieldType.name()
            + "]: the user is not allowed to read its chunks; reading them needs access to ["
            + fieldType.name()
            + ".*]";
    }

    /** Reads rows of a segment whose chunks are hidden by field-level security. */
    private class HiddenChunksReader implements RowStrideReader {
        @Override
        public void read(int docId, StoredFields storedFields, Builder builder) {
            warn(nullChunksWarning());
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
        return "Chunk loading skipped chunks of [" + fieldType.name() + "] that the user is not allowed to read";
    }

    private class ChunkReader implements RowStrideReader {
        private final CircuitBreaker breaker;
        private final LeafReaderContext leaf;
        private final BitSet parentBitSet;
        private final List<Query> scoringQueries;
        private final Set<String> hiddenSources;
        private final boolean fieldLevelSecurity;
        private final IndexVersion indexVersionCreated = blContext.indexSettings().getIndexVersionCreated();
        private final boolean needsSource = needsSource();
        private final Thread creationThread = Thread.currentThread();

        ChunkReader(
            CircuitBreaker breaker,
            LeafReaderContext leaf,
            BitSet parentBitSet,
            List<Query> scoringQueries,
            Set<String> hidden,
            boolean fieldLevelSecurity
        ) {
            this.breaker = breaker;
            this.leaf = leaf;
            this.parentBitSet = parentBitSet;
            this.scoringQueries = scoringQueries;
            this.hiddenSources = hidden;
            this.fieldLevelSecurity = fieldLevelSecurity;
        }

        @Override
        public void read(int docId, StoredFields storedFields, Builder builder) throws IOException {
            // Each source field is loaded at most once per row, see content
            Map<String, SemanticFieldContent> contents = new HashMap<>();
            List<String> texts;
            try {
                List<OffsetAndScore> topChunks = topChunks(docId, storedFields, contents);
                if (topChunks.isEmpty()) {
                    builder.appendNull();
                    return;
                }
                texts = chunkTexts(topChunks, docId, storedFields, contents);
            } finally {
                // Only charged contents are in the map. Under field-level security choosing the chunks can load some already.
                for (SemanticFieldContent content : contents.values()) {
                    breaker.addWithoutBreaking(-content.ramBytesUsed());
                }
            }
            if (texts == null) {
                warn("Chunk loading returns null for [" + fieldType.name() + "]: it has chunks of a non-text input");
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

        /**
         * Best score first or, for {@code order: none}, in text order. The chunks of a source the user can't read are skipped, and the
         * next best take their place.
         */
        private List<OffsetAndScore> topChunks(int docId, StoredFields storedFields, Map<String, SemanticFieldContent> contents)
            throws IOException {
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
                if (isHidden(chunk.offset().field(), docId, storedFields, contents)) {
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

        /**
         * Whether the user can't read the text of a source field. Security hides it from the segment when it hides a field with its
         * name. Not every source has one, such as a {@code semantic_text} source or one that is not indexed, so under field-level
         * security a source that has chunks but no value in the row is hidden too: security filtered its value out of
         * {@code _source}, or hid the doc values it is read from. A {@code copy_to} source is then read from {@code _source} (see
         * {@link #loadContent}), so its value is exactly what the user sees there. The text only ever comes from the filtered reader.
         */
        private boolean isHidden(String sourceField, int docId, StoredFields storedFields, Map<String, SemanticFieldContent> contents)
            throws IOException {
            if (hiddenSources.contains(sourceField)) {
                return true;
            }
            return fieldLevelSecurity && content(sourceField, docId, storedFields, contents).isEmpty();
        }

        /** The chunks' texts, or {@code null} if one of them is not text. */
        private List<String> chunkTexts(
            List<OffsetAndScore> chunks,
            int docId,
            StoredFields storedFields,
            Map<String, SemanticFieldContent> contents
        ) throws IOException {
            List<String> texts = new ArrayList<>(chunks.size());
            for (OffsetAndScore chunk : chunks) {
                SemanticFieldContent content = content(chunk.offset().field(), docId, storedFields, contents);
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

        /** The values of a source field in the row, loaded the first time one of its chunks needs them and kept in {@code contents}. */
        private SemanticFieldContent content(
            String sourceField,
            int docId,
            StoredFields storedFields,
            Map<String, SemanticFieldContent> contents
        ) throws IOException {
            SemanticFieldContent content = contents.get(sourceField);
            if (content == null) {
                content = loadContent(sourceField, needsSource ? storedFields.source() : Source.empty(null), docId);
                // The values are user-sized and held until the row is cut, but the block builder charges only the chunks. Charged
                // after the load, as the size is only known then.
                breaker.addEstimateBytesAndMaybeBreak(content.ramBytesUsed(), ORIGINAL_VALUES_LABEL);
                contents.put(sourceField, content);
            }
            return content;
        }

        /**
         * Loads a source field as the highlighter does, except that the field itself keeps reading the store its type prefers.
         * <p>
         * Under field-level security a {@code copy_to} source is always read from {@code _source}, even a semantic field that keeps
         * its values in doc values. Security filters those doc values by their own name, {@code <source>.input}, which a role that
         * excludes only the source leaves visible, while it filters {@code _source} by the source's path. A field with
         * {@code copy_to} keeps its exact value for synthetic {@code _source} in {@code _ignored_source}, which security filters by
         * path too, so this is the value the user sees in {@code _source}.
         */
        private SemanticFieldContent loadContent(String sourceField, Source source, int docId) throws IOException {
            boolean own = sourceField.equals(ownSourcePath);
            MappedFieldType sourceType = own ? fieldType : blContext.mappingLookup().getFieldType(sourceField);
            if (sourceType == null) {
                throw new IllegalStateException(
                    "[" + SemanticChunksBlockLoader.this + "] source field [" + sourceField + "] is not mapped"
                );
            }
            if (fieldLevelSecurity && own == false) {
                return SemanticFieldContent.loadFromSource(sourceType, blContext, leaf, source, docId);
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
