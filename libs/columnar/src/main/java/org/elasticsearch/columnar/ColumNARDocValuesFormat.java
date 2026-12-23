/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.codecs.DocValuesConsumer;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.numeric.NumericPipelineSelector;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.BlockWindows;

import java.io.IOException;

/**
 * A binary Lucene {@link DocValuesFormat}: every field is a {@code BinaryDocValues} column whose
 * {@link ColumnarFieldType} is resolved by the injected {@link ColumnarFieldTypeSelector}, served through
 * this library's own range-query and block-loader APIs. The typed doc-values shapes are rejected.
 *
 * <p>Pipeline selection is delegated to the injected {@link NumericPipelineSelector}, the column type to
 * the injected {@link ColumnarFieldTypeSelector}, and the string options, framing included, to the injected
 * {@link StringColumnOptionsSelector}. All are supplied by the caller rather than read from a
 * {@link org.apache.lucene.index.FieldInfo} attribute, so the codec decision stays in the integration's
 * wiring and never leaks into the mapping layer. The no-arg SPI constructor is read-only (the producer reads
 * the type and the framing from column metadata); its selector fails fast if a write path ever reaches it.
 */
public class ColumNARDocValuesFormat extends DocValuesFormat {

    /**
     * Type selector for the read-only SPI constructor. The producer reads the column type from the column
     * metadata, so the write path never resolves a type through this constructor; if it does, fail fast
     * rather than write a column of the wrong type.
     */
    private static final ColumnarFieldTypeSelector READ_ONLY_TYPE_SELECTOR = field -> {
        throw new IllegalStateException("ColumNARDocValuesFormat built via the read-only SPI constructor cannot write fields");
    };

    /** Smallest allowed block size. Must be a power of 2. */
    public static final int MIN_BLOCK_SIZE = 128;

    /**
     * Largest allowed block size, in values. This caps the per-field allocations a column makes for one block —
     * exactly, at {@code long[blockSize]}, for a numeric column. A string column's block buffer holds
     * {@code blockSize} values, whose byte size is a property of the data rather than of this cap; bounding
     * those bytes is what the byte-derived chunking in {@code docs/PLAN.md} is for.
     */
    public static final int MAX_BLOCK_SIZE = 8192;

    /** Default block size used when none is specified. */
    public static final int DEFAULT_BLOCK_SIZE = MIN_BLOCK_SIZE;

    /** Smallest block window, in documents: the window a bulk scorer works through. */
    public static final int MIN_BLOCK_WINDOW_SIZE = 4096;

    /** Largest block window, in documents. */
    public static final int MAX_BLOCK_WINDOW_SIZE = 1 << 16;

    /** Documents in a block window when none is specified: the most values a chunk holds. */
    public static final int DEFAULT_BLOCK_WINDOW_SIZE = 16384;

    static final String DATA_CODEC = "ColumNARData";
    static final String DATA_EXTENSION = "cnd";
    static final String META_CODEC = "ColumNARMeta";
    static final String META_EXTENSION = "cnm";
    static final String SKIP_CODEC = "ColumNARSkipIndex";
    static final String SKIP_EXTENSION = "cns";
    /** What is kept per document: presence, slot counts, value addresses. */
    static final String ADDRESSING_CODEC = "ColumNARAddressing";
    static final String ADDRESSING_EXTENSION = "cna";
    /** A plain column's value lengths, which place its values and say which slots are null. */
    static final String LENGTHS_CODEC = "ColumNARLengths";
    static final String LENGTHS_EXTENSION = "cnl";
    /** What is kept per block or per chunk and locates everything else; small, and read up front. */
    static final String NAVIGATION_CODEC = "ColumNARNavigation";
    static final String NAVIGATION_EXTENSION = "cnn";

    /** The term states of indexed columns, which the postings format's own header follows. */
    static final String TERMS_CODEC = "ColumNARTerms";
    static final String TERMS_EXTENSION = "cnt";

    static final byte COLUMNAR_PAYLOAD = 0;
    static final byte PLAIN = 1;

    private final NumericPipelineSelector pipelineSelector;
    private final ColumnarFieldTypeSelector typeSelector;
    private final int blockSize;
    private final StringColumnOptionsSelector stringSelector;
    private final FormatVersion writeVersion;
    private final int blockWindowSize;

    /** The bounds a string column's dictionary is chosen under when a field names none of its own. */
    public static final DictionaryPolicy DEFAULT_DICTIONARY_POLICY = StringColumnOptions.DEFAULT_DICTIONARY;

    /** The bound a column's vocabulary is left behind under when a field names none of its own. */
    public static final SummaryPolicy DEFAULT_SUMMARY_POLICY = StringColumnOptions.DEFAULT_SUMMARY;

    /**
     * SPI constructor. Read-only: it serves the producer, which reads each field's type from the column
     * metadata. Its type selector fails fast if a write path ever reaches it.
     */
    public ColumNARDocValuesFormat() {
        this((fieldName, type) -> NumericPipeline::defaultPipeline, READ_ONLY_TYPE_SELECTOR, DEFAULT_BLOCK_SIZE);
    }

    /** Constructs a format with a custom type selector, using the default pipeline and block size. */
    public ColumNARDocValuesFormat(final ColumnarFieldTypeSelector typeSelector) {
        this((fieldName, type) -> NumericPipeline::defaultPipeline, typeSelector, DEFAULT_BLOCK_SIZE);
    }

    /**
     * Constructs a format with a custom pipeline selector, type selector, and block size.
     * {@code blockSize} must be a power of 2 in [{@value #MIN_BLOCK_SIZE}, {@value #MAX_BLOCK_SIZE}].
     */
    public ColumNARDocValuesFormat(
        final NumericPipelineSelector pipelineSelector,
        final ColumnarFieldTypeSelector typeSelector,
        int blockSize
    ) {
        this(pipelineSelector, typeSelector, blockSize, DEFAULT_DICTIONARY_POLICY, DEFAULT_SUMMARY_POLICY);
    }

    /**
     * Constructs a format with a custom pipeline selector, type selector, block size, and the bounds its
     * string columns choose a dictionary under.
     * {@code blockSize} must be a power of 2 in [{@value #MIN_BLOCK_SIZE}, {@value #MAX_BLOCK_SIZE}].
     */
    public ColumNARDocValuesFormat(
        final NumericPipelineSelector pipelineSelector,
        final ColumnarFieldTypeSelector typeSelector,
        int blockSize,
        final DictionaryPolicy dictionaryPolicy,
        final SummaryPolicy summaryPolicy
    ) {
        this(
            pipelineSelector,
            typeSelector,
            blockSize,
            StringColumnOptionsSelector.always(StringColumnOptions.DEFAULT.withPolicies(dictionaryPolicy, summaryPolicy)),
            FormatVersion.CURRENT
        );
    }

    /**
     * Every column is written as the selector for its kind says that field should be, in the layout of
     * {@code writeVersion}. A segment of any version from {@link FormatVersion#BASELINE} on is still read, whatever the
     * version a format writes.
     */
    public ColumNARDocValuesFormat(
        final NumericPipelineSelector pipelineSelector,
        final ColumnarFieldTypeSelector typeSelector,
        int blockSize,
        final StringColumnOptionsSelector stringSelector,
        final FormatVersion writeVersion
    ) {
        this(pipelineSelector, typeSelector, blockSize, stringSelector, writeVersion, DEFAULT_BLOCK_WINDOW_SIZE);
    }

    /**
     * As above, with the documents in a block window, a power of two in [{@value #MIN_BLOCK_WINDOW_SIZE},
     * {@value #MAX_BLOCK_WINDOW_SIZE}]; see {@link BlockWindows}.
     */
    public ColumNARDocValuesFormat(
        final NumericPipelineSelector pipelineSelector,
        final ColumnarFieldTypeSelector typeSelector,
        int blockSize,
        final StringColumnOptionsSelector stringSelector,
        final FormatVersion writeVersion,
        int blockWindowSize
    ) {
        super(ColumnarFormat.NAME);
        if (blockWindowSize < MIN_BLOCK_WINDOW_SIZE || blockWindowSize > MAX_BLOCK_WINDOW_SIZE || Integer.bitCount(blockWindowSize) != 1) {
            throw new IllegalArgumentException(
                "blockWindowSize must be a power of 2 in ["
                    + MIN_BLOCK_WINDOW_SIZE
                    + ", "
                    + MAX_BLOCK_WINDOW_SIZE
                    + "], got: "
                    + blockWindowSize
            );
        }
        if (blockSize < MIN_BLOCK_SIZE || blockSize > MAX_BLOCK_SIZE || (blockSize & (blockSize - 1)) != 0) {
            throw new IllegalArgumentException(
                "blockSize must be a power of 2 in [" + MIN_BLOCK_SIZE + ", " + MAX_BLOCK_SIZE + "], got: " + blockSize
            );
        }
        this.pipelineSelector = pipelineSelector;
        this.typeSelector = typeSelector;
        this.blockSize = blockSize;
        this.stringSelector = stringSelector;
        this.writeVersion = writeVersion;
        this.blockWindowSize = blockWindowSize;
    }

    /** Documents in a block window of the segments this format writes. */
    public int blockWindowSize() {
        return blockWindowSize;
    }

    @Override
    public DocValuesConsumer fieldsConsumer(SegmentWriteState state) throws IOException {
        return new ColumNARDocValuesConsumer(
            state,
            pipelineSelector,
            typeSelector,
            blockSize,
            stringSelector,
            writeVersion,
            blockWindowSize
        );
    }

    @Override
    public DocValuesProducer fieldsProducer(SegmentReadState state) throws IOException {
        return new ColumNARDocValuesProducer(state);
    }
}
