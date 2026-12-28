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
import org.apache.lucene.search.highlight.SimpleHTMLEncoder;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOFunction;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks.HighlightTags;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.FieldSubsetReader;
import org.elasticsearch.xpack.inference.common.chunks.ChunkScoringQueries;
import org.elasticsearch.xpack.inference.common.chunks.LeafChunkScorer;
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
 * Zero-length chunks, which older indices can hold for empty values, have no text and are never loaded.
 * <p>
 * Field-level security filters the chunk fields in the segment and authorizes source paths separately. A row is {@code null} when
 * the chunks themselves are hidden; chunks of a hidden source are skipped so the next visible chunks can fill their place.
 * <p>
 * When the config has highlight tags, each picked chunk is wrapped whole in them, see {@link #highlight}.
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
    /** The fields without which no chunk can be read: the vectors, offsets and, when used, the binary original-value store. */
    private final Set<String> chunkFields;
    /** Sources in the current mapping; indexed offsets may still name a source whose {@code copy_to} was removed. */
    private final Set<String> sourceFields;

    SemanticChunksBlockLoader(SemanticTextFieldType fieldType, SemanticChunks config, BlockLoaderContext blContext) {
        this.fieldType = fieldType;
        this.config = config;
        this.blContext = blContext;
        // Ingest keys a multi-field's chunks by its parent's path, which its direct value fetcher reads unless the field keeps its original
        // values in binary doc values for synthetic or columnar _source. That store also holds values copied into the parent, so
        // loadContent lets SemanticFieldContent.chunkContentSource choose between the store and the parent's source for each document.
        String parentField = blContext.parentField(fieldType.name());
        this.ownSourcePath = parentField != null ? parentField : fieldType.name();
        this.chunkFields = new HashSet<>(
            Set.of(SemanticTextField.getEmbeddingsFieldName(fieldType.name()), SemanticTextField.getOffsetsFieldName(fieldType.name()))
        );
        if (readsOwnValuesFromDocValues()) {
            chunkFields.add(SemanticTextField.getOriginalValuesFieldName(fieldType.name()));
        }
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
        return new ChunkReader(
            breaker,
            leaf,
            new LeafChunkScorer(
                parentBitSet,
                blContext.indexSettings().getIndexVersionCreated(),
                leaf.reader(),
                fieldType,
                List.of(scoringQuery)
            ),
            hidden,
            fieldSubsetReader(leaf.reader())
        );
    }

    /** The reader that authorizes source paths, even when they have no field info of their own. */
    @Nullable
    private static FieldSubsetReader fieldSubsetReader(LeafReader reader) {
        LeafReader current = reader;
        while (current instanceof FilterLeafReader filter) {
            if (filter instanceof FieldSubsetReader subset) {
                return subset;
            }
            current = filter.getDelegate();
        }
        return null;
    }

    /** The chunk and source fields the segment has but that field-level security hides from this reader. */
    private Set<String> hiddenFields(LeafReader reader) {
        FieldInfos visible = reader.getFieldInfos();
        FieldInfos all = FilterLeafReader.unwrap(reader).getFieldInfos();
        Set<String> hidden = new HashSet<>();
        Set<String> fields = new HashSet<>(chunkFields);
        fields.addAll(sourceFields);
        if (fieldType.readsOriginalValuesFromDocValues(blContext)) {
            fields.add(SemanticTextField.getOriginalValuesFieldName(fieldType.name()));
        }
        for (String field : fields) {
            if (all.fieldInfo(field) != null && visible.fieldInfo(field) == null) {
                hidden.add(field);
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
            ? StoredFieldsSpec.withSourcePaths(blContext.indexSettings().getIgnoredSourceFormat(), sourceFields)
            : StoredFieldsSpec.NO_REQUIREMENTS;
    }

    /** Original values read from binary doc values need no stored fields unless {@code copy_to} sources are involved. */
    private boolean needsSource() {
        return readsOwnValuesFromDocValues() == false || sourceFields.equals(Set.of(ownSourcePath)) == false;
    }

    /** Multi-fields choose between their original input column and preserved parent source for each document. */
    private boolean readsOwnValuesFromDocValues() {
        return ownSourcePath.equals(fieldType.name()) && fieldType.readsOriginalValuesFromDocValues(blContext);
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
            + (config.tags() == null ? "" : ", " + config.tags())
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

    /**
     * Wraps a chunk in the highlight tags. Most chunks start with the whitespace before their first word, so whitespace at either
     * end, as {@link String#strip} finds it, stays outside the tags and {@code TRIM} leaves the tagged text alone. A chunk of
     * nothing but whitespace has no text to mark and is returned as it is, without an empty pair of tags. With {@code html} the
     * text is escaped as the {@code html} encoder of lexical snippets escapes it; the tags are not.
     */
    private static String highlight(String chunk, HighlightTags tags) {
        int start = chunk.length() - chunk.stripLeading().length();
        int end = chunk.stripTrailing().length();
        if (start >= end) {
            return chunk;
        }
        String text = chunk.substring(start, end);
        String marked = tags.html() ? SimpleHTMLEncoder.htmlEncode(text) : text;
        return chunk.substring(0, start) + tags.preTag() + marked + tags.postTag() + chunk.substring(end);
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

    /**
     * Reads the rows of one segment for as long as ES|QL keeps it, which is one visit of a driver to the segment, or less: ES|QL builds
     * a new reader when a page starts before the last document read, or on another thread. Setting up the scoring of a row cost more
     * than scoring it, so the reader keeps that state from row to row: the {@link LeafChunkScorer} with its scorer and offsets, and the
     * doc values that hold a semantic field's original values, opened on the first row that reads them, with their decode buffer charged
     * to the breaker until {@link #close}. All of these only move forward.
     * <p>
     * Two rare paths still open readers for every row: the check whether a multi-field's parent kept its value in
     * {@code _ignored_source}, which most rows never reach, and the source of a {@code copy_to} that has since been removed from the
     * mapping, whose loader must not keep a decoded document for every segment visited.
     */
    private class ChunkReader implements RowStrideReader {
        private final CircuitBreaker breaker;
        private final LeafReaderContext leaf;
        private final LeafChunkScorer chunkScorer;
        private final Set<String> hiddenSources;
        @Nullable
        private final FieldSubsetReader fieldSubsetReader;
        private final boolean needsSource = needsSource();
        private final Thread creationThread = Thread.currentThread();
        /** Doc-values fetchers this reader keeps open for its segment, by field. */
        private final Map<String, ValueFetcher> docValuesFetchers = new HashMap<>();
        /** The bytes charged for them, released in {@link #close}. */
        private long docValuesBytes;
        private int lastDocId = -1;

        ChunkReader(
            CircuitBreaker breaker,
            LeafReaderContext leaf,
            LeafChunkScorer chunkScorer,
            Set<String> hidden,
            @Nullable FieldSubsetReader fieldSubsetReader
        ) {
            this.breaker = breaker;
            this.leaf = leaf;
            this.chunkScorer = chunkScorer;
            this.hiddenSources = hidden;
            this.fieldSubsetReader = fieldSubsetReader;
        }

        @Override
        public void read(int docId, StoredFields storedFields, Builder builder) throws IOException {
            if (docId < lastDocId) {
                // What the reader keeps can't go back; a wrong row would be worse than a failed query
                throw new IllegalStateException(
                    "[" + SemanticChunksBlockLoader.this + "] cannot read document [" + docId + "] after [" + lastDocId + "]"
                );
            }
            lastDocId = docId;
            List<OffsetAndScore> topChunks = topChunks(docId);
            if (topChunks.isEmpty()) {
                builder.appendNull();
                return;
            }
            List<String> texts = chunkTexts(topChunks, docId, storedFields);
            if (texts == null) {
                builder.appendNull();
                return;
            }
            BytesRefBuilder bytes = (BytesRefBuilder) builder;
            if (texts.size() > 1) {
                bytes.beginPositionEntry();
            }
            for (String text : texts) {
                bytes.appendBytesRef(new BytesRef(config.tags() == null ? text : highlight(text, config.tags())));
            }
            if (texts.size() > 1) {
                bytes.endPositionEntry();
            }
        }

        /**
         * Best score first or, for {@code order: none}, in text order. Zero-length chunks and the chunks of a source the user can't read
         * are skipped, and the next best take their place.
         */
        private List<OffsetAndScore> topChunks(int docId) throws IOException {
            List<OffsetAndScore> scored = chunkScorer.scores(docId);
            if (scored.isEmpty()) {
                return scored;
            }
            // The scorer's list is its cache for a repeated document
            scored = new ArrayList<>(scored);
            // The same comparator the highlighter uses; the sort is stable, so equal scores keep chunk order
            scored.sort(Comparator.comparingDouble(OffsetAndScore::score).reversed());
            List<OffsetAndScore> top = new ArrayList<>(Math.min(scored.size(), config.numChunks()));
            boolean skippedHidden = false;
            for (OffsetAndScore chunk : scored) {
                if (top.size() == config.numChunks()) {
                    break;
                }
                if (isEmptySpan(chunk.offset())) {
                    // Checked first: an empty chunk has no text to hide, so it neither warns nor takes a slot
                    continue;
                }
                if (isHidden(chunk.offset().field())) {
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
         * Source paths and internal input fields are authorized independently: a source may have no field info, or its input
         * store may remain visible when the path is denied. An authorized path with no value is missing text, not a hidden field.
         */
        private boolean isHidden(String field) {
            return hiddenSources.contains(field) || fieldSubsetReader != null && fieldSubsetReader.grantsAccessTo(field) == false;
        }

        /** The chunks' texts, or {@code null} with a warning if original text is missing or one input is not text. */
        private List<String> chunkTexts(List<OffsetAndScore> chunks, int docId, StoredFields storedFields) throws IOException {
            // Each source field is loaded at most once per row, see content
            Map<String, SemanticFieldContent> contents = new HashMap<>();
            try {
                return chunkTexts(chunks, docId, storedFields, contents);
            } finally {
                // Only charged contents are in the map
                for (SemanticFieldContent content : contents.values()) {
                    breaker.addWithoutBreaking(-content.ramBytesUsed());
                }
            }
        }

        private List<String> chunkTexts(
            List<OffsetAndScore> chunks,
            int docId,
            StoredFields storedFields,
            Map<String, SemanticFieldContent> contents
        ) throws IOException {
            List<String> texts = new ArrayList<>(chunks.size());
            for (OffsetAndScore chunk : chunks) {
                SemanticFieldContent content = content(chunk.offset().field(), docId, storedFields, contents);
                if (content == null) {
                    return null;
                }
                if (content.isEmpty()) {
                    warn("Chunk loading returns null for [" + fieldType.name() + "]: its original text is missing");
                    return null;
                }
                Object resolved;
                try {
                    resolved = content.resolve(chunk.offset());
                } catch (RuntimeException e) {
                    throw new IllegalStateException(failure("cannot resolve the text of", chunk, docId), e);
                }
                if (resolved instanceof Map<?, ?>) {
                    warn("Chunk loading returns null for [" + fieldType.name() + "]: it has chunks of a non-text input");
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
                // Removing copy_to from a mapping leaves existing offsets naming the old source. That path was not requested
                // from the stored-fields loader, so load that path through the same filtered reader on demand.
                Source source = sourceFields.contains(sourceField)
                    ? needsSource ? storedFields.source() : Source.empty(null)
                    : historicalSource(sourceField, docId);
                content = loadContent(sourceField, source, docId);
                if (content == null) {
                    return null;
                }
                // The values are user-sized and held until the row is cut, but the block builder charges only the chunks. Charged
                // after the load, as the size is only known then.
                breaker.addEstimateBytesAndMaybeBreak(content.ramBytesUsed(), ORIGINAL_VALUES_LABEL);
                contents.put(sourceField, content);
            }
            return content;
        }

        /**
         * A historical copy source can be absent from today's mapping paths. Its loader lives only for this row so no shared
         * source-provider cache retains a decoded document for every segment visited.
         */
        private Source historicalSource(String sourceField, int docId) throws IOException {
            SourceLoader sourceLoader = blContext.mappingLookup()
                .newSourceLoader(new SourceFilter(new String[] { sourceField }, null), SourceFieldMetrics.NOOP, null);
            var storedLoader = StoredFieldLoader.create(
                blContext.mappingLookup().isSourceSynthetic() == false,
                sourceLoader.requiredStoredFields()
            ).getLoader(leaf, null);
            storedLoader.advanceTo(docId);
            return sourceLoader.leaf(leaf, null).source(storedLoader, docId);
        }

        /**
         * Loads a source field as the highlighter does, choosing between a multi-field's original input and preserved parent source.
         * <p>
         * Under field-level security a {@code copy_to} source is always read from {@code _source}, even a semantic field that keeps
         * its values in doc values. Security filters those doc values by their own name, {@code <source>.input}, which a role that
         * excludes only the source leaves visible, while it filters {@code _source} by the source's path. A field with
         * {@code copy_to} keeps its exact value for synthetic {@code _source} in {@code _ignored_source}, which security filters by
         * path too, so this is the value the user sees in {@code _source}.
         */
        private SemanticFieldContent loadContent(String sourceField, Source source, int docId) throws IOException {
            boolean own = sourceField.equals(ownSourcePath);
            MappedFieldType sourceType = own && ownSourcePath.equals(fieldType.name())
                ? fieldType
                : blContext.mappingLookup().getFieldType(sourceField);
            if (sourceType == null) {
                throw new IllegalStateException(
                    "[" + SemanticChunksBlockLoader.this + "] source field [" + sourceField + "] is not mapped"
                );
            }
            var contentSource = SemanticFieldContent.chunkContentSource(
                fieldType,
                sourceType,
                blContext.mappingLookup(),
                blContext.indexSettings(),
                leaf,
                docId
            );
            if (contentSource.fromSource() == false
                && contentSource.fieldType() == fieldType
                && fieldType.readsOriginalValuesFromDocValues(blContext)) {
                String inputField = SemanticTextField.getOriginalValuesFieldName(fieldType.name());
                if (isHidden(inputField)) {
                    warn(nullChunksWarning());
                    return null;
                }
            }
            if (fieldSubsetReader != null && own == false) {
                return SemanticFieldContent.loadFromSource(sourceType, blContext, leaf, source, docId);
            }
            if (contentSource.fromSource() == false
                && contentSource.fieldType() instanceof SemanticFieldMapper.SemanticFieldType semantic
                && semantic.readsOriginalValuesFromDocValues(blContext)) {
                return SemanticFieldContent.fetch(docValuesFetcher(semantic), source, docId);
            }
            return contentSource.load(blContext, leaf, source, docId);
        }

        /**
         * The fetcher of a semantic field's original values in doc values, opened on the first row that needs it and kept for the
         * segment. Doc values decode into a buffer that lives as long as they do, so it is charged once, after they are opened and
         * before the first decode allocates it. A trip leaves nothing charged and nothing kept.
         */
        private ValueFetcher docValuesFetcher(SemanticFieldMapper.SemanticFieldType type) throws IOException {
            ValueFetcher fetcher = docValuesFetchers.get(type.name());
            if (fetcher == null) {
                fetcher = type.directValueFetcher(blContext);
                fetcher.setNextReader(leaf);
                long bytes = fetcher instanceof BytesChargeable chargeable ? chargeable.bytesToCharge() : 0;
                breaker.addEstimateBytesAndMaybeBreak(bytes, TrackingBinaryDocValues.DECODE_BREAKER_LABEL);
                docValuesBytes += bytes;
                docValuesFetchers.put(type.name(), fetcher);
            }
            return fetcher;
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
            // The scorer, the offset postings and the doc values only move forward; ES|QL builds a new reader when this says no
            return creationThread == Thread.currentThread() && startingDocID >= lastDocId;
        }

        @Override
        public void close() {
            breaker.addWithoutBreaking(-docValuesBytes);
            docValuesBytes = 0;
            docValuesFetchers.clear();
        }

        @Override
        public String toString() {
            return SemanticChunksBlockLoader.this.toString();
        }
    }
}
