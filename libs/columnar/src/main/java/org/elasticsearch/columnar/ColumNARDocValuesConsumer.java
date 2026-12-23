/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.DocValuesConsumer;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocIDMerger;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.DocsWithFieldSet;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.MergeState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOSupplier;
import org.apache.lucene.util.IOUtils;
import org.elasticsearch.columnar.indexed.IndexedColumnMetadata;
import org.elasticsearch.columnar.indexed.IndexedColumnSource;
import org.elasticsearch.columnar.indexed.IndexedColumnWriter;
import org.elasticsearch.columnar.numeric.ColumnarNumericBinaryDocValues;
import org.elasticsearch.columnar.numeric.NumericColumnMetadata;
import org.elasticsearch.columnar.numeric.NumericColumnValues;
import org.elasticsearch.columnar.numeric.NumericColumnWriter;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.numeric.NumericPipelineSelector;
import org.elasticsearch.columnar.numeric.SkipIndexCodec;
import org.elasticsearch.columnar.string.BestCoverage;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.DictionaryStringColumnReader;
import org.elasticsearch.columnar.string.StringColumnMetadata;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.string.StringColumnValues;
import org.elasticsearch.columnar.string.StringColumnWriter;
import org.elasticsearch.columnar.string.SummaryMerger;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.string.ValueStream;
import org.elasticsearch.columnar.string.Vocabulary;
import org.elasticsearch.columnar.substrate.BlockBytesCodec;
import org.elasticsearch.columnar.substrate.BlockWindows;
import org.elasticsearch.columnar.substrate.BytesSink;
import org.elasticsearch.columnar.substrate.ColumnOutputs;
import org.elasticsearch.columnar.substrate.ColumnarCodecUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

/**
 * Writes tagged columns onto the binary substrate; numeric types decode their {@code NumericBinaryPayload}
 * into the long column. Field metadata is flushed on {@link #close()}.
 *
 * <p><b>Merge contract.</b> {@link #mergeBinaryField} re-encodes all source segments through the
 * current writer's pipeline. There is no version-preserving merge and no mixed-version output
 * segment: a force-merge is a silent format upgrade.
 */
final class ColumNARDocValuesConsumer extends DocValuesConsumer {

    private final int maxDoc;
    private final Directory directory;
    private final IOContext context;
    private final IndexOutput data;
    private final IndexOutput addressing;
    private final IndexOutput lengths;
    private final IndexOutput navigation;
    private final IndexOutput meta;
    private final IndexOutput skipIndex;
    private final ColumnOutputs outputs;
    private final List<FieldEntry> fields = new ArrayList<>();
    private final NumericPipelineSelector pipelineSelector;
    private final ColumnarFieldTypeSelector typeSelector;
    private final int blockSize;
    private final StringColumnOptionsSelector stringSelector;
    private final FormatVersion writeVersion;
    private final int blockWindowSize;
    private final SegmentWriteState state;

    /** The terms file and what writes into it, created with the first indexed column, so a segment without one has neither. */
    private IndexOutput terms;
    private IndexedColumnWriter indexed;

    private boolean closed = false;

    private record FieldEntry(int fieldNumber, ColumnarFieldType type, boolean singleValued, ColumnMetadata metadata) {}

    ColumNARDocValuesConsumer(
        SegmentWriteState state,
        NumericPipelineSelector pipelineSelector,
        ColumnarFieldTypeSelector typeSelector,
        int blockSize,
        StringColumnOptionsSelector stringSelector,
        FormatVersion writeVersion,
        int blockWindowSize
    ) throws IOException {
        this.pipelineSelector = pipelineSelector;
        this.typeSelector = typeSelector;
        this.blockSize = blockSize;
        this.stringSelector = stringSelector;
        this.writeVersion = writeVersion;
        this.blockWindowSize = blockWindowSize;
        this.state = state;
        this.maxDoc = state.segmentInfo.maxDoc();
        this.directory = state.directory;
        this.context = state.context;
        boolean success = false;
        try {
            data = createOutput(state, ColumNARDocValuesFormat.DATA_EXTENSION, ColumNARDocValuesFormat.DATA_CODEC, writeVersion);
            addressing = createOutput(
                state,
                ColumNARDocValuesFormat.ADDRESSING_EXTENSION,
                ColumNARDocValuesFormat.ADDRESSING_CODEC,
                writeVersion
            );
            lengths = createOutput(state, ColumNARDocValuesFormat.LENGTHS_EXTENSION, ColumNARDocValuesFormat.LENGTHS_CODEC, writeVersion);
            navigation = createOutput(
                state,
                ColumNARDocValuesFormat.NAVIGATION_EXTENSION,
                ColumNARDocValuesFormat.NAVIGATION_CODEC,
                writeVersion
            );
            skipIndex = createOutput(state, ColumNARDocValuesFormat.SKIP_EXTENSION, ColumNARDocValuesFormat.SKIP_CODEC, writeVersion);
            meta = createOutput(state, ColumNARDocValuesFormat.META_EXTENSION, ColumNARDocValuesFormat.META_CODEC, writeVersion);
            outputs = new ColumnOutputs(data, addressing, lengths, navigation);
            success = true;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(this);
            }
        }
    }

    private StringColumnOptions stringOptions(FieldInfo field, ColumnarFieldType type) {
        StringColumnOptions options = stringSelector.select(field.name, type);
        if (options.enablePlainSkipIndex() && writeVersion.onOrAfter(FormatVersion.VERSION_SKIP_INDEX_PLAIN) == false) {
            options = options.withPlainSkipIndex(false);
        }
        if (options.chunkRangesEnabled() && writeVersion.onOrAfter(FormatVersion.VERSION_PLAIN_CHUNK_RANGES) == false) {
            options = options.withChunkRanges(false);
        }
        if (options.membershipBitsPerValue() > 0 && writeVersion.onOrAfter(FormatVersion.VERSION_MEMBERSHIP_FILTER) == false) {
            options = options.withMembershipFilter(0);
        }
        return options;
    }

    private static IndexOutput createOutput(SegmentWriteState state, String extension, String codec, FormatVersion writeVersion)
        throws IOException {
        final String name = IndexFileNames.segmentFileName(state.segmentInfo.name, state.segmentSuffix, extension);
        final IndexOutput out = state.directory.createOutput(name, state.context);
        boolean success = false;
        try {
            ColumnarCodecUtil.writeHeader(out, codec, writeVersion, state.segmentInfo.getId(), state.segmentSuffix);
            success = true;
            return out;
        } finally {
            if (success == false) {
                IOUtils.closeWhileHandlingException(out);
            }
        }
    }

    @Override
    public void addBinaryField(FieldInfo field, DocValuesProducer valuesProducer) throws IOException {
        ColumnarFieldType type = typeSelector.select(field);
        // Exhaustive, so a column type added later is a compile error here rather than a surprise at runtime.
        switch (type) {
            case LONG, DOUBLE -> writeNumericColumn(
                field,
                type,
                () -> ColumnarNumericBinaryDocValues.decodePayloads(valuesProducer.getBinary(field))
            );
            case STRING -> {
                final StringColumnOptions options = stringOptions(field, type);
                writeStringColumn(field, type, options, () -> decodeBlobs(valuesProducer.getBinary(field), options), null);
            }
            case INDEXED -> {
                final StringColumnOptions options = stringOptions(field, type);
                writeInvertedColumn(field, type, options, () -> decodeBlobs(valuesProducer.getBinary(field), options));
            }
        }
    }

    /**
     * Merge: re-runs the encoder pipeline over the source segments, reading their values in bulk off
     * disk via {@link ColumnarNumericBinaryDocValues#directValues}. A fresh merge cursor
     * ({@link DocIDMerger} in merged doc order) is built per pass — count, iterator, values (the skip
     * index is built inline while the values are encoded, so it needs no pass of its own).
     */
    @Override
    public void mergeBinaryField(FieldInfo field, MergeState mergeState) throws IOException {
        ColumnarFieldType type = typeSelector.select(field);
        switch (type) {
            case LONG, DOUBLE -> writeNumericColumn(field, type, () -> numericMergeCursor(field, mergeState));
            case STRING -> {
                final StringColumnOptions options = stringOptions(field, type);
                final Vocabulary.Terms vocabulary = mergedVocabulary(field, mergeState, options.dictionary(), options.summary()).terms();
                writeStringColumn(
                    field,
                    type,
                    options,
                    () -> stringMergeCursor(field, mergeState, options, (source, binary) -> ordinalMap(binary, vocabulary)),
                    vocabulary
                );
            }
            case INDEXED -> {
                final StringColumnOptions options = stringOptions(field, type);
                final List<IndexedColumnWriter.MergeInput> inputs = indexedInputs(field, mergeState);
                if (inputs == null) {
                    // A segment that holds the field in another shape has no index to merge, so the values are inverted.
                    writeInvertedColumn(
                        field,
                        type,
                        options,
                        () -> stringMergeCursor(field, mergeState, options, (source, binary) -> null)
                    );
                } else {
                    mergeIndexedColumn(field, type, options, mergeState, inputs);
                }
            }
        }
    }

    /**
     * The index of every segment holding {@code field}, or null where any of them holds it as anything else, which has no
     * terms and doc lists to merge.
     */
    private static List<IndexedColumnWriter.MergeInput> indexedInputs(FieldInfo field, MergeState mergeState) throws IOException {
        final List<IndexedColumnWriter.MergeInput> inputs = new ArrayList<>(mergeState.docValuesProducers.length);
        for (int i = 0; i < mergeState.docValuesProducers.length; i++) {
            final DocValuesProducer producer = mergeState.docValuesProducers[i];
            if (producer == null) {
                continue;
            }
            final FieldInfo readerField = mergeState.fieldInfos[i].fieldInfo(field.name);
            if (readerField == null || readerField.getDocValuesType() != DocValuesType.BINARY) {
                continue;
            }
            final BinaryDocValues binary = producer.getBinary(readerField);
            if (binary == null) {
                continue;
            }
            if (binary instanceof IndexedColumnSource source) {
                inputs.add(new IndexedColumnWriter.MergeInput(i, source.indexed(), mergeState.docMaps[i]));
            } else {
                return null;
            }
        }
        return inputs;
    }

    private IndexedColumnWriter indexedWriter() throws IOException {
        if (indexed == null) {
            terms = createOutput(state, ColumNARDocValuesFormat.TERMS_EXTENSION, ColumNARDocValuesFormat.TERMS_CODEC, writeVersion);
            indexed = new IndexedColumnWriter(state, terms);
        }
        return indexed;
    }

    /** Writes an indexed column from its values, which are inverted: every distinct value becomes a term. */
    private void writeInvertedColumn(
        FieldInfo field,
        ColumnarFieldType type,
        StringColumnOptions options,
        IOSupplier<StringColumnValues> cursors
    ) throws IOException {
        final IndexedColumnMetadata metadata = indexedWriter().writeInverted(
            field,
            maxDoc,
            cursors,
            options,
            outputs,
            skipIndex,
            blockWindowSize
        );
        fields.add(new FieldEntry(field.number, type, options.singleValued(), metadata));
    }

    /**
     * Merges indexed columns without inverting: the terms and their doc lists are merged first, which settles the merged
     * dictionary and says what each input's ordinals become; the values are then written, as ordinals, from the inputs.
     */
    private void mergeIndexedColumn(
        FieldInfo field,
        ColumnarFieldType type,
        StringColumnOptions options,
        MergeState mergeState,
        List<IndexedColumnWriter.MergeInput> inputs
    ) throws IOException {
        final IndexedColumnWriter writer = indexedWriter();
        final IndexedColumnWriter.Column column = writer.newColumn(field, outputs);
        final int[][] ordinalMaps = writer.mergeTerms(column, inputs, mergeState.needsIndexSort, mergeState.docValuesProducers.length);
        final ValueStream.Metadata dictionary = column.finishDictionary();
        final IOSupplier<StringColumnValues> cursors = () -> stringMergeCursor(
            field,
            mergeState,
            options,
            (source, binary) -> ordinalMaps[source]
        );
        long valueBytes = 0;
        for (IndexedColumnWriter.MergeInput input : inputs) {
            valueBytes += input.index().valueBytes();
        }
        final StringColumnValues counter = cursors.get();
        StringColumnValues.Totals totals = counter.totals();
        DocsWithFieldSet docsWithField = null;
        if (totals == null) {
            docsWithField = new DocsWithFieldSet();
            totals = count(counter, docsWithField);
        }
        final StringColumnMetadata values = StringColumnWriter.writeIndexed(
            maxDoc,
            totals,
            valueBytes,
            docsWithField,
            cursors,
            dictionary,
            column.numTerms(),
            options,
            outputs,
            skipIndex,
            blockWindowSize
        );
        fields.add(new FieldEntry(field.number, type, options.singleValued(), column.complete(values)));
    }

    private static NumericColumnValues numericMergeCursor(FieldInfo field, MergeState mergeState) throws IOException {
        List<ColumnMergeSub<NumericColumnValues>> subs = new ArrayList<>();
        long cost = 0;
        for (int i = 0; i < mergeState.docValuesProducers.length; i++) {
            DocValuesProducer producer = mergeState.docValuesProducers[i];
            if (producer == null) {
                continue;
            }
            FieldInfo readerField = mergeState.fieldInfos[i].fieldInfo(field.name);
            if (readerField == null || readerField.getDocValuesType() != DocValuesType.BINARY) {
                continue;
            }
            BinaryDocValues binary = producer.getBinary(readerField);
            if (binary == null) {
                continue;
            }
            // Our own numeric column decodes directly; a foreign source falls back to the payload. A ColumNAR string column
            // here is a type the wiring resolved against a segment that recorded another, so fail rather than misdecode.
            if (binary instanceof ColumnarStringBinaryDocValues) {
                throw new IllegalStateException(
                    "field [" + field.name + "] is merged as a numeric column but a source segment holds a string column"
                );
            }
            NumericColumnValues values = binary instanceof ColumnarNumericBinaryDocValues columnar
                ? columnar.directValues()
                : ColumnarNumericBinaryDocValues.decodePayloads(binary);
            cost += values.cost();
            subs.add(new ColumnMergeSub<>(mergeState.docMaps[i], values));
        }

        DocIDMerger<ColumnMergeSub<NumericColumnValues>> merger = DocIDMerger.of(subs, mergeState.needsIndexSort);
        long finalCost = cost;
        return new NumericColumnValues() {
            private ColumnMergeSub<NumericColumnValues> current;
            private int docID = -1;

            @Override
            public int docID() {
                return docID;
            }

            @Override
            public int nextDoc() throws IOException {
                current = merger.next();
                docID = current == null ? DocIdSetIterator.NO_MORE_DOCS : current.mappedDocID;
                return docID;
            }

            @Override
            public int valueCount() {
                return current.values.valueCount();
            }

            @Override
            public long nextValue() throws IOException {
                return current.values.nextValue();
            }

            @Override
            public int advance(int target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long cost() {
                return finalCost;
            }
        };
    }

    /**
     * One source segment's cursor, in merged doc order. The type parameter keeps the column's own value
     * accessors reachable through {@link #values}, which {@link DocIDMerger.Sub} itself does not expose.
     */
    private static final class ColumnMergeSub<T extends DocIdSetIterator> extends DocIDMerger.Sub {
        private final T values;

        ColumnMergeSub(MergeState.DocMap docMap, T values) {
            super(docMap);
            this.values = values;
        }

        @Override
        public int nextDoc() throws IOException {
            return values.nextDoc();
        }
    }

    /** Where a merged column's terms came from, and what they were. */
    record MergedVocabulary(Source source, Vocabulary.Terms terms) {
        /** The ways of knowing a merged column's terms, in the order they are tried. */
        enum Source {
            /** Taken from the segments' own dictionaries, which name every value between them. */
            DICTIONARY_UNION,
            /** Summed from what the segments recorded surveying, when their dictionaries do not cover it. */
            COMBINED_SUMMARIES,
            /** No dictionary kept, either because the segments' records rule one out or because they cannot
             * show one, which at equal caps is as much as the values would show. */
            SUMMARY_REFUSAL,
            /** The records cannot speak: a deletion, a segment without one, or a cap tighter than the
             * dictionary's. The merged values are surveyed as a flush surveys them. */
            SURVEY
        }
    }

    private static final MergedVocabulary SURVEYED = new MergedVocabulary(MergedVocabulary.Source.SURVEY, null);

    /**
     * How a merged column's vocabulary is settled, without reading a value where that is possible.
     *
     * <p>Tried in order: the union of the segments' own dictionaries, which names every value between them;
     * what the segments summarised, whose summed counts can prove a dictionary worth keeping and whose best
     * coverage can prove none is, and which decides the layout either way while it was allowed the
     * dictionary's bytes; and the values, where deletions, a missing summary or a tighter cap leave the
     * records unable to speak.
     */
    MergedVocabulary mergedVocabulary(
        FieldInfo field,
        MergeState mergeState,
        DictionaryPolicy dictionaryPolicy,
        SummaryPolicy summaryPolicy
    ) throws IOException {
        if (dictionaryPolicy.enabled() == false) {
            return SURVEYED;
        }
        final List<StringColumnReader> inputColumns = inputColumns(field, mergeState);
        if (inputColumns == null) {
            return SURVEYED;
        }
        return vocabularyFrom(inputColumns, hasDeletions(mergeState), dictionaryPolicy, summaryPolicy);
    }

    /**
     * The same decision over columns already opened, so which way it went can be established without a merge
     * in flight.
     *
     * @param inputColumns the columns the merge reads, each one this codec wrote
     * @param hasDeletions whether any input still carries deleted documents
     */
    static MergedVocabulary vocabularyFrom(
        List<StringColumnReader> inputColumns,
        boolean hasDeletions,
        DictionaryPolicy dictionaryPolicy,
        SummaryPolicy summaryPolicy
    ) throws IOException {
        final Vocabulary.Terms union = unionOfDictionaries(inputColumns, dictionaryPolicy);
        if (union != null) {
            return new MergedVocabulary(MergedVocabulary.Source.DICTIONARY_UNION, union);
        }
        // NOTE: asked before the summaries are opened. A deleted value is still counted in what its segment
        // summarised, so nothing read here could be used, and reading it would allocate every term only to
        // throw the lot away.
        if (hasDeletions) {
            return SURVEYED;
        }
        final SummaryMerger.Decision decision = readSummaries(inputColumns, dictionaryPolicy, summaryPolicy).decide(true);
        return switch (decision.outcome()) {
            case DICTIONARY -> new MergedVocabulary(MergedVocabulary.Source.COMBINED_SUMMARIES, decision.vocabulary());
            case NO_DICTIONARY -> new MergedVocabulary(MergedVocabulary.Source.SUMMARY_REFUSAL, decision.vocabulary());
            case UNDECIDED -> SURVEYED;
        };
    }

    /**
     * The columns the inputs hold for {@code field}, skipping segments the field never appeared in, or null
     * where any input is not a column this codec wrote and so describes nothing a merge can reuse.
     */
    private static List<StringColumnReader> inputColumns(FieldInfo field, MergeState mergeState) throws IOException {
        final List<StringColumnReader> columns = new ArrayList<>(mergeState.docValuesProducers.length);
        for (int i = 0; i < mergeState.docValuesProducers.length; i++) {
            final DocValuesProducer producer = mergeState.docValuesProducers[i];
            if (producer == null) {
                continue;
            }
            final FieldInfo readerField = mergeState.fieldInfos[i].fieldInfo(field.name);
            if (readerField == null || readerField.getDocValuesType() != DocValuesType.BINARY) {
                continue;
            }
            final BinaryDocValues binary = producer.getBinary(readerField);
            if ((binary instanceof ColumnarStringBinaryDocValues) == false) {
                return null;
            }
            final StringColumnReader reader = ((ColumnarStringBinaryDocValues) binary).reader();
            // A segment the field never appeared in has nothing to contribute and nothing to disagree with;
            // it must not decide the shape of the merged column.
            if (reader.numValues() > 0) {
                columns.add(reader);
            }
        }
        return columns;
    }

    /**
     * The union of the segments' dictionaries, or null when it cannot stand for the merged column: a
     * segment without a dictionary, or one that let values escape, holds values the union would not name.
     * It is bounded by the same policy as a surveyed vocabulary, and abandoned once it exceeds it.
     */
    private static Vocabulary.Terms unionOfDictionaries(List<StringColumnReader> inputColumns, DictionaryPolicy dictionaryPolicy)
        throws IOException {
        // NOTE: asked of every input before the first term is copied. One input without a dictionary, or
        // with values that escaped it, holds values the union would not name, and finding that out on the
        // last input means having allocated every earlier input's terms for nothing.
        for (StringColumnReader reader : inputColumns) {
            if ((reader instanceof DictionaryStringColumnReader) == false || reader.escapeCount() > 0) {
                return null;
            }
        }
        final TreeSet<BytesRef> union = new TreeSet<>();
        long unionBytes = 0;
        long columnBytes = 0;
        long numValues = 0;
        final BytesRef term = new BytesRef();
        for (StringColumnReader reader : inputColumns) {
            final DictionaryStringColumnReader dictionary = (DictionaryStringColumnReader) reader;
            for (int t = 0; t < dictionary.dictionarySize(); t++) {
                dictionary.termAt(StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL + t, term);
                if (union.add(BytesRef.deepCopyOf(term))) {
                    unionBytes += term.length;
                    if (unionBytes > dictionaryPolicy.maxBytes()) {
                        return null;
                    }
                }
            }
            columnBytes += reader.valueBytes();
            numValues += reader.numValues();
        }
        if (union.isEmpty()) {
            return null;
        }
        // How often each term is used is not recorded in a dictionary column, so the union carries no
        // counts. It does not need them: it names every value, and a merge of these segments always
        // prefers it to a survey.
        return Vocabulary.known(
            new ArrayList<>(union),
            columnBytes,
            1.0,
            numValues,
            BestCoverage.of(numValues, numValues, dictionaryPolicy.maxBytes()),
            null
        );
    }

    private static boolean hasDeletions(MergeState mergeState) {
        for (Bits liveDocs : mergeState.liveDocs) {
            if (liveDocs != null) {
                return true;
            }
        }
        return false;
    }

    private static SummaryMerger readSummaries(
        List<StringColumnReader> inputColumns,
        DictionaryPolicy dictionaryPolicy,
        SummaryPolicy summaryPolicy
    ) throws IOException {
        final SummaryMerger merger = new SummaryMerger(dictionaryPolicy, summaryPolicy);
        if (merger.needsSummaries() == false) {
            return merger;
        }
        // NOTE: one input short of a summary settles the merge on its own, so it is looked for on every
        // input before any of their terms are read.
        for (StringColumnReader reader : inputColumns) {
            if (reader.hasSummary() == false) {
                merger.addWithoutSummary();
                return merger;
            }
        }
        final List<BytesRef> terms = new ArrayList<>();
        final List<Long> counts = new ArrayList<>();
        for (StringColumnReader reader : inputColumns) {
            terms.clear();
            counts.clear();
            if (reader.hasSummaryTerms()) {
                reader.readSummary(terms, counts);
            }
            merger.add(reader.summaryValues(), reader.valueBytes(), reader.bestCoverage(), terms, counts);
        }
        return merger;
    }

    /**
     * What each of a segment's dictionary ordinals becomes in the merged column, indexed by the segment's own
     * ordinal, or null when the segment has no dictionary the merged vocabulary was built from.
     *
     * <p>Only the terms are mapped. A null and an escaped value both fall outside it, and the cursor answers
     * {@code -1} for either, because neither names a term the merged column would recognise: what those are
     * is settled by the value the cursor hands back, not by an ordinal meaning something else over there.
     */
    private static int[] ordinalMap(BinaryDocValues values, Vocabulary.Terms vocabulary) throws IOException {
        if (vocabulary == null || (values instanceof ColumnarStringBinaryDocValues) == false) {
            return null;
        }
        final StringColumnReader reader = ((ColumnarStringBinaryDocValues) values).reader();
        if ((reader instanceof DictionaryStringColumnReader) == false) {
            return null;
        }
        final DictionaryStringColumnReader dictionary = (DictionaryStringColumnReader) reader;
        // Long enough for the term ordinals and no longer, so the escape marker indexes off the end and is
        // turned away without a test of its own. The reserved null's entry is never read.
        final int[] map = new int[dictionary.dictionarySize() + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL];
        // That "off the end" is the escape marker's own ordinal, and the two are only equal by construction.
        // Pinned here so a reserved-ordinal space that ever grew would fail rather than let an escape index a
        // real term's entry and be remapped as though the dictionary named it.
        assert map.length == dictionary.escapeOrdinal()
            : "ordinal map of " + map.length + " does not end at the escape marker " + dictionary.escapeOrdinal();
        final BytesRef term = new BytesRef();
        for (int i = 0; i < dictionary.dictionarySize(); i++) {
            final int ordinal = StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL + i;
            dictionary.termAt(ordinal, term);
            final int id = vocabulary.terms().find(term);
            if (id < 0 || vocabulary.ordinalOfId()[id] == Vocabulary.DROPPED) {
                // The merged vocabulary was built from these dictionaries, so every term should be in it.
                return null;
            }
            // The ordinal the merged column will store, so the writer can take it as it stands.
            map[ordinal] = vocabulary.ordinalOfId()[id] + StringColumnMetadata.Dictionary.FIRST_TERM_ORDINAL;
        }
        return map;
    }

    /**
     * The string counterpart of {@link #numericMergeCursor}: reads each source segment's values off disk via
     * {@link ColumnarStringBinaryDocValues#directValues}, in merged doc order. A fresh cursor is built per
     * pass - the count, the iterator, then the values.
     */
    /** What each ordinal of an input's dictionary becomes in the merged column, or null where the input's values are to be resolved. */
    @FunctionalInterface
    private interface OrdinalMaps {
        int[] of(int source, BinaryDocValues values) throws IOException;
    }

    private static StringColumnValues stringMergeCursor(
        FieldInfo field,
        MergeState mergeState,
        StringColumnOptions options,
        OrdinalMaps ordinalMaps
    ) throws IOException {
        List<ColumnMergeSub<StringColumnValues>> subs = new ArrayList<>();
        long cost = 0;
        // What the counting pass would work out, summed from what the segments recorded. Held only while
        // every input is one of our own columns contributing all of its documents; anything else — a foreign
        // segment, or one with deletions — and there is nothing to sum, so the pass has to run.
        int numDocsWithField = 0;
        long numValues = 0;
        long numNullSlots = 0;
        int minLength = -1;
        int maxLength = -1;
        boolean recorded = true;
        boolean oneSlotADocument = true;
        for (int i = 0; i < mergeState.docValuesProducers.length; i++) {
            DocValuesProducer producer = mergeState.docValuesProducers[i];
            if (producer == null) {
                continue;
            }
            FieldInfo readerField = mergeState.fieldInfos[i].fieldInfo(field.name);
            if (readerField == null || readerField.getDocValuesType() != DocValuesType.BINARY) {
                continue;
            }
            BinaryDocValues binary = producer.getBinary(readerField);
            if (binary == null) {
                continue;
            }
            // A ColumNAR numeric column here is a type mismatch; fail rather than misdecode.
            if (binary instanceof ColumnarNumericBinaryDocValues) {
                throw new IllegalStateException(
                    "field [" + field.name + "] is merged as a string column but a source segment holds a numeric column"
                );
            }
            // Read decoded values directly for our own columns; fall back to the payload for anything else.
            final StringColumnValues values;
            if (binary instanceof ColumnarStringBinaryDocValues columnar) {
                values = columnar.directValues(ordinalMaps.of(i, binary));
                final StringColumnReader reader = columnar.reader();
                numDocsWithField += reader.numDocsWithField();
                numValues += reader.numValues();
                // A column keeping an addressing table has a document out of step with its slots somewhere.
                oneSlotADocument &= reader.hasValueAddresses() == false;
                numNullSlots += reader.numNullSlots();
                if (reader.minLength() >= 0) {
                    minLength = minLength < 0 ? reader.minLength() : Math.min(minLength, reader.minLength());
                    maxLength = Math.max(maxLength, reader.maxLength());
                }
                // A deleted document is dropped as the merger maps it, so the segment's totals over-state
                // what this merge takes from it.
                recorded &= mergeState.liveDocs[i] == null;
            } else {
                values = decodeBlobs(binary, options);
                recorded = false;
            }
            cost += values.cost();
            subs.add(new ColumnMergeSub<>(mergeState.docMaps[i], values));
        }

        // Values are streamed only when every input streams. One unsorted input marks the merged column unsorted, even if
        // deletions left it in order, which only forgoes a bisection.
        boolean streams = true;
        boolean mayBeSorted = true;
        for (ColumnMergeSub<StringColumnValues> sub : subs) {
            streams &= sub.values.streamsValues();
            mayBeSorted &= sub.values.mayBeSorted();
        }
        final boolean streamsValues = streams;
        final boolean valuesMayBeSorted = mayBeSorted;
        DocIDMerger<ColumnMergeSub<StringColumnValues>> merger = DocIDMerger.of(subs, mergeState.needsIndexSort);
        long finalCost = cost;
        StringColumnValues.Totals totals = recorded
            ? new StringColumnValues.Totals(numDocsWithField, numValues, numNullSlots, minLength, maxLength, oneSlotADocument)
            : null;
        return new StringColumnValues() {
            private ColumnMergeSub<StringColumnValues> current;
            private int docID = -1;
            /** The input the previous value came from; an input's recorded repeat holds only if it is the current one. */
            private ColumnMergeSub<StringColumnValues> previousValueFrom;
            private boolean sameInputAsPrevious;

            @Override
            public Totals totals() {
                return totals;
            }

            @Override
            public int docID() {
                return docID;
            }

            @Override
            public int nextDoc() throws IOException {
                current = merger.next();
                docID = current == null ? DocIdSetIterator.NO_MORE_DOCS : current.mappedDocID;
                return docID;
            }

            @Override
            public int ordinal() throws IOException {
                return current.values.ordinal();
            }

            @Override
            public int valueCount() throws IOException {
                return current.values.valueCount();
            }

            @Override
            public int nullCount() throws IOException {
                return current.values.nullCount();
            }

            @Override
            public void nextValue() throws IOException {
                sameInputAsPrevious = previousValueFrom == current;
                previousValueFrom = current;
                current.values.nextValue();
            }

            @Override
            public BytesRef value() throws IOException {
                return current.values.value();
            }

            @Override
            public void transferValue(BytesSink sink) throws IOException {
                current.values.transferValue(sink);
            }

            @Override
            public boolean streamsValues() {
                return streamsValues;
            }

            @Override
            public boolean repeatsPrevious() throws IOException {
                return sameInputAsPrevious && current.values.repeatsPrevious();
            }

            @Override
            public boolean mayBeSorted() {
                return valuesMayBeSorted;
            }

            @Override
            public int valueLength() throws IOException {
                return current.values.valueLength();
            }

            @Override
            public int advance(int target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long cost() {
                return finalCost;
            }
        };
    }

    private static StringColumnValues decodeBlobs(BinaryDocValues binary, StringColumnOptions options) {
        return options.singleValued()
            ? ColumnarStringBinaryDocValues.decodeRawValues(binary)
            : ColumnarStringBinaryDocValues.decodePayloads(binary);
    }

    /** Counts the column in one pass, noting which documents hold a value. */
    private static StringColumnValues.Totals count(StringColumnValues counter, DocsWithFieldSet docsWithField) throws IOException {
        int numDocsWithField = 0;
        long numValues = 0;
        long numNullSlots = 0;
        int minLength = -1;
        int maxLength = -1;
        boolean oneSlotADocument = true;
        for (int doc = counter.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = counter.nextDoc()) {
            numDocsWithField++;
            docsWithField.add(doc);
            final int count = counter.valueCount();
            oneSlotADocument &= count == 1;
            numValues += count;
            numNullSlots += counter.nullCount();
            // A cursor over one of our own plain columns answers a length without resolving the value;
            // over a dictionary column it resolves the term, as writing the column does.
            for (int i = 0; i < count; i++) {
                counter.nextValue();
                final int length = counter.valueLength();
                if (length >= 0) {
                    minLength = minLength < 0 ? length : Math.min(minLength, length);
                    maxLength = Math.max(maxLength, length);
                }
            }
        }
        return new StringColumnValues.Totals(numDocsWithField, numValues, numNullSlots, minLength, maxLength, oneSlotADocument);
    }

    private void writeNumericColumn(FieldInfo field, ColumnarFieldType type, IOSupplier<NumericColumnValues> cursors) throws IOException {
        // Count in one pass, then stream the values block by block from fresh cursors — never buffer
        // the whole field on-heap, so a large merge stays memory-bounded.
        int numDocsWithField = 0;
        long numValues = 0;
        NumericColumnValues counter = cursors.get();
        for (int doc = counter.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = counter.nextDoc()) {
            numDocsWithField++;
            numValues += counter.valueCount();
        }

        // A BINARY field can't carry a skipper, so the column builds its own skip index inline
        // during the value-encode pass — no extra cursor over the data.
        final NumericPipeline pipeline = pipelineSelector.select(field.name, type).build(blockSize);
        assert pipeline.blockSize() == blockSize
            : "template ignored blockSize argument: built " + pipeline.blockSize() + ", expected " + blockSize;
        NumericColumnMetadata metadata = NumericColumnWriter.write(
            maxDoc,
            numDocsWithField,
            numValues,
            true,
            cursors,
            pipeline,
            BlockBytesCodec.forId(BlockBytesCodec.IDENTITY_ID),
            SkipIndexCodec.forId(SkipIndexCodec.MULTI_LEVEL_ID),
            BlockWindows.of(blockWindowSize),
            outputs,
            skipIndex
        );
        fields.add(new FieldEntry(field.number, type, false, metadata));
    }

    /**
     * Counts the column in one pass, then streams the slots block by block from fresh cursors — never
     * buffering the whole field on-heap. The totals the pass collects are needed up front: they decide whether
     * a plain column stores lengths at all, and where its blocks of values end.
     *
     * <p>Where the column may take a dictionary and nothing has settled its terms yet, the same pass surveys
     * them: on ingest every pass copies each value out of the indexing buffer again, and the count and the
     * survey each need every value, so the two share one walk and the writer is handed both. That walk also
     * collects which documents hold a value, so a sparse column's presence is written without a walk of its
     * own, and every column reads its values once more to write them — two reads of each value and two
     * cursors, dense or sparse, sorted or not.
     *
     * <p>A cursor that already knows the totals — a merge of our own columns, which each recorded theirs —
     * reports them instead and the pass is skipped; such a merge mostly knows its terms from what the inputs
     * recorded too, and where it does not the writer surveys them itself. The writer's own checks still hold
     * the totals against what it writes, so a cursor that mis-reports them does not go unnoticed.
     *
     * @param known the terms a merge settled from what its inputs recorded, or null where the values decide
     */
    private void writeStringColumn(
        FieldInfo field,
        ColumnarFieldType type,
        StringColumnOptions options,
        IOSupplier<StringColumnValues> cursors,
        Vocabulary.Terms known
    ) throws IOException {
        StringColumnValues counter = cursors.get();
        StringColumnValues.Totals totals = counter.totals();
        Vocabulary.Survey survey = known == null ? null : new Vocabulary.Survey(known);
        // Whichever pass counts the column also sees which documents hold a value, so it keeps them and a
        // sparse column's presence is written from that instead of from a cursor of its own.
        final DocsWithFieldSet docsWithField = totals == null ? new DocsWithFieldSet() : null;
        if (totals == null && known == null && options.dictionary().enabled()) {
            final Vocabulary.Counted counted = Vocabulary.countAndSurvey(counter, options.dictionary(), options.summary(), docsWithField);
            totals = counted.totals();
            survey = counted.survey();
        } else if (totals == null) {
            // Nothing to survey: the column takes no dictionary, or a merge already knows its terms and only
            // lost the totals to the deletions it drops on the way.
            totals = count(counter, docsWithField);
        }
        if (totals.numNullSlots() > 0 && writeVersion.onOrAfter(FormatVersion.VERSION_NO_NULL_SLOTS)) {
            throw new IllegalStateException(
                "field ["
                    + field.name
                    + "] holds ["
                    + totals.numNullSlots()
                    + "] null slots, which format version ["
                    + writeVersion.version()
                    + "] cannot write"
            );
        }

        StringColumnMetadata metadata = StringColumnWriter.write(
            maxDoc,
            totals,
            cursors,
            options,
            survey,
            docsWithField,
            directory,
            context,
            outputs,
            skipIndex,
            blockWindowSize
        );
        fields.add(new FieldEntry(field.number, type, options.singleValued(), metadata));
    }

    @Override
    public void addNumericField(FieldInfo field, DocValuesProducer valuesProducer) {
        throw typedNotSupported("numeric");
    }

    @Override
    public void addSortedNumericField(FieldInfo field, DocValuesProducer valuesProducer) {
        throw typedNotSupported("sorted-numeric");
    }

    @Override
    public void addSortedField(FieldInfo field, DocValuesProducer valuesProducer) {
        throw typedNotSupported("sorted");
    }

    @Override
    public void addSortedSetField(FieldInfo field, DocValuesProducer valuesProducer) {
        throw typedNotSupported("sorted-set");
    }

    private static UnsupportedOperationException typedNotSupported(String shape) {
        return new UnsupportedOperationException(
            "ColumNAR is a binary doc-values format and does not handle "
                + shape
                + " doc values; store the field as a binary doc-values field and supply its type via a ColumnarFieldTypeSelector"
        );
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        boolean success = false;
        try {
            for (FieldEntry entry : fields) {
                meta.writeInt(entry.fieldNumber());
                meta.writeByte(entry.type().id());
                if (entry.type() == ColumnarFieldType.STRING || entry.type() == ColumnarFieldType.INDEXED) {
                    meta.writeByte(entry.singleValued() ? ColumNARDocValuesFormat.PLAIN : ColumNARDocValuesFormat.COLUMNAR_PAYLOAD);
                }
                entry.metadata().writeTo(meta, writeVersion);
            }
            meta.writeInt(-1);
            if (indexed != null) {
                // Finishes the postings files; the terms file is ours.
                indexed.close();
                CodecUtil.writeFooter(terms);
            }
            CodecUtil.writeFooter(meta);
            CodecUtil.writeFooter(data);
            CodecUtil.writeFooter(addressing);
            CodecUtil.writeFooter(lengths);
            CodecUtil.writeFooter(navigation);
            CodecUtil.writeFooter(skipIndex);
            success = true;
        } finally {
            if (success) {
                IOUtils.close(data, addressing, lengths, navigation, skipIndex, terms, meta);
            } else {
                IOUtils.closeWhileHandlingException(indexed, data, addressing, lengths, navigation, skipIndex, terms, meta);
            }
        }
    }
}
