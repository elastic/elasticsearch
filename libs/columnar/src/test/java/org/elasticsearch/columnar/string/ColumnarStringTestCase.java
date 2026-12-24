/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.index.DocsWithFieldSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOSupplier;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarTestUtils;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.columnar.substrate.ColumnTestFiles;
import org.elasticsearch.columnar.substrate.ColumnarCodecUtil;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

import static org.elasticsearch.columnar.ColumnarTestUtils.randomValidBlockSize;

/**
 * Base class for tests that need a string column on disk. It owns the whole lifecycle — the data and meta files,
 * their headers and footers, the metadata round trip, and closing the directory and input afterwards — so a test
 * describes a column as an array of per-document slots and asserts against a reader over it.
 *
 * <p>A column is described as {@code BytesRef[][]}: a {@code null} row is a document with no value at all, and a
 * {@code null} element within a row is a null slot. A row may hold nothing but nulls — the mapper writes a
 * payload for an all-null array, which is what keeps it distinct from a field that is simply absent — so the
 * codec sees that shape and these fixtures have to be able to describe it. A {@code BytesRef[]} column is the
 * single-valued special case of the same thing.
 *
 * <p>The files are fixtures rather than real segments — this class writes and reads them both — so they carry
 * their own codec names. Nothing here has to track the names the format itself uses.
 */
public abstract class ColumnarStringTestCase extends ESTestCase {

    private static final String COLUMN_FILES = "str";
    private static final String META_FILE = "str.cnm";
    private static final String META_CODEC = "ColumnarStringTestMeta";

    /** What a test does with the column it asked for. */
    protected interface ColumnCheck {
        void check(StringColumnMetadata metadata, StringColumnReader reader) throws IOException;
    }

    /**
     * Writes {@code docValues} as a single-valued string column — a {@code null} entry being a document with no
     * value — reads the metadata back through the header and footer checks, and runs {@code check} over a reader
     * on it.
     *
     * <p>The block size, the chunk codec and the bytes a chunk holds are all random, so repeated runs land the
     * values on different block boundaries and different chunk boundaries, and read them back both verbatim
     * and compressed. A test that needs particular boundaries fixes them with
     * {@link #withColumn(BytesRef[], int, ChunkCodec, int, ColumnCheck)}.
     */
    protected void withColumn(final BytesRef[] docValues, final ColumnCheck check) throws IOException {
        withColumn(singleValued(docValues), check);
    }

    /** As {@link #withColumn(BytesRef[], ColumnCheck)}, with the block size fixed. */
    protected void withColumn(final BytesRef[] docValues, final int blockSize, final ColumnCheck check) throws IOException {
        withColumn(singleValued(docValues), blockSize, check);
    }

    /** As {@link #withColumn(BytesRef[], ColumnCheck)}, with every layout choice fixed. */
    protected void withColumn(
        final BytesRef[] docValues,
        final int blockSize,
        final ChunkCodec chunkCodec,
        final int targetChunkBytes,
        final ColumnCheck check
    ) throws IOException {
        withColumn(singleValued(docValues), blockSize, chunkCodec, targetChunkBytes, DictionaryPolicy.NONE, check);
    }

    /**
     * As {@link #withColumn(BytesRef[], ColumnCheck)}, under a dictionary policy. The default is
     * {@link DictionaryPolicy#NONE}, so a test asks for a dictionary rather than happening to get one.
     */
    protected void withColumn(
        final BytesRef[] docValues,
        final int blockSize,
        final ChunkCodec chunkCodec,
        final int targetChunkBytes,
        final DictionaryPolicy policy,
        final ColumnCheck check
    ) throws IOException {
        withColumn(singleValued(docValues), blockSize, chunkCodec, targetChunkBytes, policy, check);
    }

    /** As {@link #withColumn(BytesRef[], ColumnCheck)}, over a column whose documents may hold several slots. */
    protected void withColumn(final BytesRef[][] docSlots, final ColumnCheck check) throws IOException {
        withColumn(docSlots, randomValidBlockSize(), check);
    }

    /** As {@link #withColumn(BytesRef[][], ColumnCheck)}, with the block size fixed. */
    protected void withColumn(final BytesRef[][] docSlots, final int blockSize, final ColumnCheck check) throws IOException {
        withColumn(docSlots, blockSize, randomChunkCodec(), randomTargetChunkBytes(), DictionaryPolicy.NONE, check);
    }

    /** As {@link #withColumn(BytesRef[][], ColumnCheck)}, with every layout choice fixed. */
    protected void withColumn(
        final BytesRef[][] docSlots,
        final int blockSize,
        final ChunkCodec chunkCodec,
        final int targetChunkBytes,
        final ColumnCheck check
    ) throws IOException {
        withColumn(docSlots, blockSize, chunkCodec, targetChunkBytes, DictionaryPolicy.NONE, check);
    }

    /** As {@link #withColumn(BytesRef[][], ColumnCheck)}, with every layout choice fixed and under a dictionary policy. */
    protected void withColumn(
        final BytesRef[][] docSlots,
        final int blockSize,
        final ChunkCodec chunkCodec,
        final int targetChunkBytes,
        final DictionaryPolicy policy,
        final ColumnCheck check
    ) throws IOException {
        withColumn(
            docSlots,
            blockSize,
            chunkCodec,
            targetChunkBytes,
            policy,
            StringColumnOptions.DEFAULT_COMPRESSED_ORDINAL_BLOCK_SIZE,
            check
        );
    }

    /** As above, fixing the block a column's ordinals take when they are stored compressed. */
    protected void withColumn(
        final BytesRef[][] docSlots,
        final int blockSize,
        final ChunkCodec chunkCodec,
        final int targetChunkBytes,
        final DictionaryPolicy policy,
        final int compressedOrdinalBlockSize,
        final ColumnCheck check
    ) throws IOException {
        withColumn(
            docSlots,
            blockSize,
            chunkCodec,
            targetChunkBytes,
            policy,
            compressedOrdinalBlockSize,
            StringColumnOptions.DEFAULT_SLOT_COUNTS_BLOCK_SIZE,
            check
        );
    }

    /** As above, fixing the block a column's slot counts are kept in, so a test can put a boundary where it wants one. */
    protected void withColumn(
        final BytesRef[][] docSlots,
        final int blockSize,
        final ChunkCodec chunkCodec,
        final int targetChunkBytes,
        final DictionaryPolicy policy,
        final int compressedOrdinalBlockSize,
        final int slotCountsBlockSize,
        final ColumnCheck check
    ) throws IOException {
        withColumn(
            docSlots,
            randomizedOptions(blockSize, chunkCodec, targetChunkBytes, policy, compressedOrdinalBlockSize, slotCountsBlockSize),
            check
        );
    }

    protected static StringColumnOptions randomizedOptions(
        final int blockSize,
        final ChunkCodec chunkCodec,
        final int targetChunkBytes,
        final DictionaryPolicy policy,
        final int compressedOrdinalBlockSize,
        final int slotCountsBlockSize
    ) {
        // A test that names a byte target is naming how small a chunk should be, not that it must be cut by
        // bytes alone, so the value bound is randomized under it.
        final StringColumnOptions.Sizes sizes = new StringColumnOptions.Sizes(
            blockSize,
            randomChunkBounds(targetChunkBytes),
            randomChunkBounds(targetChunkBytes),
            StringColumnOptions.DEFAULT_PACKED_ORDINAL_BLOCK_SIZE,
            compressedOrdinalBlockSize,
            StringColumnOptions.DEFAULT_ESCAPE_RANK_BLOCK_SIZE,
            slotCountsBlockSize,
            randomLengthBlockSize(blockSize)
        );
        return new StringColumnOptions(
            policy,
            StringColumnOptions.DEFAULT_SUMMARY,
            chunkCodec,
            sizes,
            StringColumnOptions.DEFAULT_SINGLE_VALUED,
            StringColumnOptions.DEFAULT_ENABLE_SKIP_INDEX,
            StringColumnOptions.DEFAULT_ENABLE_PLAIN_SKIP_INDEX
        );
    }

    /**
     * A block of lengths that is the block of values doubled a random number of times, up to the largest
     * block the format writes. Sized off the values so a block of them lands on a block of lengths, and
     * random so the columns these tests write cross a varying number of them.
     */
    protected static int randomLengthBlockSize(int valuesPerBlock) {
        int size = valuesPerBlock;
        while (size < ColumNARDocValuesFormat.MAX_BLOCK_SIZE && randomBoolean()) {
            size <<= 1;
        }
        return size;
    }

    /** As above, with every choice named at once, for a test that cares about one the overloads do not reach. */
    protected void withColumn(final BytesRef[][] docSlots, final StringColumnOptions options, final ColumnCheck check) throws IOException {
        withColumn(docSlots, () -> cursor(docSlots), options, check);
    }

    /** As above, writing the column from {@code cursors} rather than from a plain cursor over {@code docSlots}. */
    protected void withColumn(
        final BytesRef[][] docSlots,
        final IOSupplier<StringColumnValues> cursors,
        final StringColumnOptions options,
        final ColumnCheck check
    ) throws IOException {
        withColumnAndSkipIndex(
            docSlots,
            cursors,
            options,
            UnaryOperator.identity(),
            (metadata, reader, skipIndex) -> check.check(metadata, reader)
        );
    }

    private int blockWindowSize;

    /** Documents in a block window of the columns this test writes: a random power of two, chosen once for each test. */
    protected int blockWindowSize() {
        if (blockWindowSize == 0) {
            blockWindowSize = 1 << between(0, 14);
        }
        return blockWindowSize;
    }

    /** What a test does with the column it asked for and the file its skip index was written to. */
    protected interface SkipIndexCheck {
        void check(StringColumnMetadata metadata, StringColumnReader reader, IndexInput skipIndex) throws IOException;
    }

    /** As above, for a test that reads the skip index itself. */
    protected void withColumnAndSkipIndex(final BytesRef[][] docSlots, final StringColumnOptions options, final SkipIndexCheck check)
        throws IOException {
        withColumnAndSkipIndex(docSlots, options, UnaryOperator.identity(), check);
    }

    /** As above, reading the column back through {@code readThrough}, for a test that watches what the reader asks of the files. */
    protected void withColumnAndSkipIndex(
        final BytesRef[][] docSlots,
        final StringColumnOptions options,
        final UnaryOperator<Directory> readThrough,
        final SkipIndexCheck check
    ) throws IOException {
        withColumnAndSkipIndex(docSlots, () -> cursor(docSlots), options, readThrough, check);
    }

    private void withColumnAndSkipIndex(
        final BytesRef[][] docSlots,
        final IOSupplier<StringColumnValues> cursors,
        final StringColumnOptions options,
        final UnaryOperator<Directory> readThrough,
        final SkipIndexCheck check
    ) throws IOException {
        final byte[] segmentId = new byte[16];
        random().nextBytes(segmentId);
        try (Directory dir = newDirectory()) {
            final StringColumnMetadata metadata = writeColumn(dir, segmentId, docSlots, cursors, options, blockWindowSize());
            try (ColumnTestFiles.Inputs inputs = ColumnTestFiles.open(readThrough.apply(dir), COLUMN_FILES, segmentId)) {
                check.check(metadata, StringColumnReader.open(metadata, inputs.inputs(), inputs.skipIndex()), inputs.skipIndex());
            }
        }
    }

    /**
     * Random per-document slots. {@code sparse} leaves some documents without a value at all; {@code nulls}
     * puts null slots among the values, including documents that hold nothing else — the mapper writes a
     * payload for those, so a column really does contain them.
     */
    protected static BytesRef[][] randomDocSlots(final int maxDoc, final int maxSlots, final boolean sparse, final boolean nulls) {
        final BytesRef[][] docSlots = new BytesRef[maxDoc][];
        for (int doc = 0; doc < maxDoc; doc++) {
            if (sparse && randomBoolean()) {
                continue;
            }
            final BytesRef[] slots = new BytesRef[between(1, maxSlots)];
            for (int slot = 0; slot < slots.length; slot++) {
                if (nulls && randomBoolean()) {
                    continue;
                }
                slots[slot] = new BytesRef(randomAlphaOfLengthBetween(0, 40));
            }
            docSlots[doc] = slots;
        }
        return docSlots;
    }

    /** One slot per document, so a {@code BytesRef[]} column reads as the degenerate {@code BytesRef[][]} one. */
    protected static BytesRef[][] singleValued(final BytesRef[] docValues) {
        final BytesRef[][] docSlots = new BytesRef[docValues.length][];
        for (int doc = 0; doc < docValues.length; doc++) {
            docSlots[doc] = docValues[doc] == null ? null : new BytesRef[] { docValues[doc] };
        }
        return docSlots;
    }

    /** The column as the layout that names its values with ordinals, failing the test when it is not one. */
    protected static StringColumnMetadata.Dictionary dictionaryOf(StringColumnMetadata metadata) {
        assertTrue("expected a dictionary column, got " + metadata.layout(), metadata instanceof StringColumnMetadata.Dictionary);
        return (StringColumnMetadata.Dictionary) metadata;
    }

    /** The column as the layout that stores its values, failing the test when it is not one. */
    protected static StringColumnMetadata.Plain plainOf(StringColumnMetadata metadata) {
        assertTrue("expected a plain column, got " + metadata.layout(), metadata instanceof StringColumnMetadata.Plain);
        return (StringColumnMetadata.Plain) metadata;
    }

    /**
     * What closes a chunk of {@code targetChunkBytes}: that byte target alone, or a value bound under it.
     * The value bounds include ones no block size divides, so a chunk closes at the first boundary past the
     * bound rather than on it.
     */
    protected static ChunkBounds randomChunkBounds(int targetChunkBytes) {
        return randomBoolean()
            ? ChunkBounds.ofBytes(targetChunkBytes)
            : new ChunkBounds(targetChunkBytes, randomFrom(1, 100, 128, 200, 1024));
    }

    /** Verbatim or compressed; a value must read back the same either way. */
    protected static ChunkCodec randomChunkCodec() {
        return randomFrom(ChunkCodec.IDENTITY, ChunkCodec.ZSTD);
    }

    /**
     * Bytes a chunk holds before it closes. The small sizes matter more than the realistic one: they put a
     * chunk boundary every few blocks, which is where a value that straddles two of them would be lost.
     */
    protected static int randomTargetChunkBytes() {
        return randomFrom(64, 512, 4096, 64 * 1024);
    }

    /** The number of documents in {@code docValues} that have a value. */
    protected static int numDocsWithField(final BytesRef[] docValues) {
        int numDocsWithField = 0;
        for (BytesRef value : docValues) {
            if (value != null) {
                numDocsWithField++;
            }
        }
        return numDocsWithField;
    }

    /** The number of documents in {@code docSlots} that have at least one slot. */
    protected static int numDocsWithField(final BytesRef[][] docSlots) {
        int numDocsWithField = 0;
        for (BytesRef[] slots : docSlots) {
            if (slots != null) {
                numDocsWithField++;
            }
        }
        return numDocsWithField;
    }

    /** The total number of slots across every document, null slots included. */
    protected static long numValues(final BytesRef[][] docSlots) {
        long numValues = 0;
        for (BytesRef[] slots : docSlots) {
            if (slots != null) {
                numValues += slots.length;
            }
        }
        return numValues;
    }

    /** The documents of {@code docSlots} that have at least one slot, as the consumer's counting pass collects them. */
    protected static DocsWithFieldSet docsWithField(final BytesRef[][] docSlots) {
        final DocsWithFieldSet docsWithField = new DocsWithFieldSet();
        for (int doc = 0; doc < docSlots.length; doc++) {
            if (docSlots[doc] != null) {
                docsWithField.add(doc);
            }
        }
        return docsWithField;
    }

    /** What the consumer counts before writing a column: documents, slots, nulls and the value lengths. */
    protected static StringColumnValues.Totals totals(final BytesRef[][] docSlots) {
        int minLength = -1;
        int maxLength = -1;
        for (BytesRef[] slots : docSlots) {
            if (slots == null) {
                continue;
            }
            for (BytesRef slot : slots) {
                if (slot != null) {
                    minLength = minLength < 0 ? slot.length : Math.min(minLength, slot.length);
                    maxLength = Math.max(maxLength, slot.length);
                }
            }
        }
        boolean oneSlotADocument = true;
        for (BytesRef[] slots : docSlots) {
            if (slots != null) {
                oneSlotADocument &= slots.length == 1;
            }
        }
        return new StringColumnValues.Totals(
            numDocsWithField(docSlots),
            numValues(docSlots),
            numNullSlots(docSlots),
            minLength,
            maxLength,
            oneSlotADocument
        );
    }

    /** The total number of null slots across every document. */
    protected static long numNullSlots(final BytesRef[][] docSlots) {
        long numNullSlots = 0;
        for (BytesRef[] slots : docSlots) {
            if (slots != null) {
                for (BytesRef slot : slots) {
                    if (slot == null) {
                        numNullSlots++;
                    }
                }
            }
        }
        return numNullSlots;
    }

    private static StringColumnMetadata writeColumn(
        final Directory dir,
        final byte[] segmentId,
        final BytesRef[][] docSlots,
        final IOSupplier<StringColumnValues> cursors,
        final StringColumnOptions options,
        final int blockWindowSize
    ) throws IOException {
        final StringColumnMetadata written;
        try (ColumnTestFiles.Outputs out = ColumnTestFiles.create(dir, COLUMN_FILES, segmentId)) {
            written = StringColumnWriter.write(
                docSlots.length,
                totals(docSlots),
                cursors,
                options,
                null,
                // Either way the presence comes out the same: collected by a counting pass, or walked by the writer.
                randomBoolean() ? docsWithField(docSlots) : null,
                dir,
                IOContext.DEFAULT,
                out.outputs(),
                out.skipIndex(),
                blockWindowSize
            );
        }
        final FormatVersion writeVersion = ColumnarTestUtils.writeVersionFor(written.hasNullSlots());
        try (IndexOutput meta = dir.createOutput(META_FILE, IOContext.DEFAULT)) {
            ColumnarCodecUtil.writeHeader(meta, META_CODEC, writeVersion, segmentId, "");
            written.writeTo(meta, writeVersion);
            ColumnarCodecUtil.writeFooter(meta);
        }
        try (ChecksumIndexInput in = dir.openChecksumInput(META_FILE)) {
            final FormatVersion version = ColumnarCodecUtil.checkHeader(in, META_CODEC, segmentId, "");
            final StringColumnMetadata read = StringColumnMetadata.readFrom(in, docSlots.length, version);
            ColumnarCodecUtil.checkFooter(in);
            return read;
        }
    }

    /** A fresh single-valued cursor over {@code docValues}; {@code advance} is unsupported, as the writer never calls it. */
    protected static StringColumnValues cursor(final BytesRef[] docValues) {
        return cursor(singleValued(docValues));
    }

    /** A fresh cursor over {@code docSlots}; {@code advance} is unsupported, as the writer never calls it. */
    protected static StringColumnValues cursor(final BytesRef[][] docSlots) {
        return new StringColumnValues() {
            private static final BytesRef EMPTY = new BytesRef(BytesRef.EMPTY_BYTES);

            private int doc = -1;
            private int upto;

            @Override
            public int valueCount() {
                return docSlots[doc].length;
            }

            @Override
            public int nullCount() {
                int nulls = 0;
                for (BytesRef slot : docSlots[doc]) {
                    if (slot == null) {
                        nulls++;
                    }
                }
                return nulls;
            }

            @Override
            public void nextValue() {
                upto++;
            }

            @Override
            public BytesRef value() {
                return docSlots[doc][upto - 1];
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                for (doc = doc + 1; doc < docSlots.length; doc++) {
                    if (docSlots[doc] != null) {
                        upto = 0;
                        return doc;
                    }
                }
                return doc = DocIdSetIterator.NO_MORE_DOCS;
            }

            @Override
            public int advance(int target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long cost() {
                return docSlots.length;
            }
        };
    }

    /**
     * A sink that takes a page as the values its documents hold, whichever shape the page arrived in. The values are
     * copies, so they outlive the page.
     */
    protected abstract static class ValuesSink implements StringBlockSink {
        /** Whether the last page arrived as ordinals. */
        protected boolean wasOrdinals;

        /** The page's values in document order, and how many each document holds, or null where each holds one. */
        protected abstract void page(List<BytesRef> values, int[] valueCounts, int docCount);

        @Override
        public void appendOrdinals(int[] ordinals, int valueCount, int[] valueCounts, int docCount, BytesRef[] dictionary, int size) {
            wasOrdinals = true;
            final List<BytesRef> values = new ArrayList<>(valueCount);
            for (int i = 0; i < valueCount; i++) {
                assertTrue("ordinal in range", ordinals[i] >= 0 && ordinals[i] < size);
                values.add(BytesRef.deepCopyOf(dictionary[ordinals[i]]));
            }
            page(values, valueCounts, docCount);
        }

        @Override
        public Values values(int valueCount, int[] valueCounts, int docCount) {
            wasOrdinals = false;
            final List<BytesRef> values = new ArrayList<>(valueCount);
            return new Values() {
                private boolean finished;

                @Override
                public void append(BytesRef value) {
                    assertFalse("appended to a finished page", finished);
                    values.add(BytesRef.deepCopyOf(value));
                }

                @Override
                public void finish() {
                    assertEquals("values handed over", valueCount, values.size());
                    finished = true;
                    page(values, valueCounts, docCount);
                }

                @Override
                public void close() {
                    assertTrue("a page was closed without being finished", finished);
                }
            };
        }
    }
}
