/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.LongValues;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.substrate.BlockWindows;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.columnar.substrate.ChunkIndexMetadata;
import org.elasticsearch.columnar.substrate.ChunkedBytesReader;
import org.elasticsearch.columnar.substrate.ChunkedBytesWriter;
import org.elasticsearch.columnar.substrate.ColumnInputs;
import org.elasticsearch.columnar.substrate.ColumnOutputs;
import org.elasticsearch.columnar.substrate.DiskSpans;
import org.elasticsearch.columnar.substrate.MonotonicReader;
import org.elasticsearch.columnar.substrate.MonotonicWriter;
import org.elasticsearch.columnar.substrate.internal.ByteArrayInts;

import java.io.IOException;
import java.util.Arrays;

/**
 * An indexed sequence of byte values, addressed in blocks of a fixed number of values and compressed in
 * chunks bounded by both bytes and values. One offset is recorded per block rather than per value, so reading
 * value {@code i} reads its block and walks the lengths within it — which keeps the offset table a fraction
 * of the size a per-value table would be.
 *
 * <p>A block records its values one of three ways, chosen per block by what the values in it look like.
 * <b>Inline</b> puts each length beside its own value, where a length and its value compress together as one
 * pattern. <b>Packed</b> puts the lengths bit-packed at their exact bit width at the block's head and the
 * values contiguously after them; the bit count is as narrow as the widest length needs. <b>Runs</b> stores
 * each distinct value once with how many values in a row hold it, for a block whose values repeat — the shape
 * a column sorted on this field takes. The block's first byte says which of the three was picked.
 *
 * <p>Blocks and chunks are separate on purpose. A block of long values and a block of short ones are the same
 * count of values and nothing like the same number of bytes, so the unit that is addressed cannot also be the
 * unit that is compressed, and a chunk is cut wherever its own bound falls rather than where a block ends.
 */
public final class ValueStream {

    /**
     * What an empty stream reports as its block size. It holds no values, so nothing ever addresses one and
     * the number only has to be one the reader accepts.
     */
    private static final int EMPTY_VALUES_PER_BLOCK = 1;

    /**
     * The three on-disk block layouts. The first byte of every block is the {@link BlockLayout#id} of the
     * layout that block was written with; any other value is a corrupt index.
     */
    enum BlockLayout {
        /** Lengths interleaved with values: one vInt length in front of each value. */
        INLINE((byte) 0),
        /** Bit-packed lengths at the block head, values contiguous after. */
        PACKED((byte) 1),
        /** Repeated values stored once each with a repeat count. */
        RUNS((byte) 2);

        /** The byte written as the first byte of every block of this layout. */
        final byte id;

        BlockLayout(byte id) {
            this.id = id;
        }

        /**
         * Returns the layout for the given marker byte, or {@code null} if the byte names no known layout.
         * A {@code null} result means the index is corrupt.
         */
        static BlockLayout fromId(byte b) {
            return switch (b) {
                case 0 -> INLINE;
                case 1 -> PACKED;
                case 2 -> RUNS;
                default -> null;
            };
        }
    }

    /** Mean value length below which a block keeps its lengths inline rather than packed. */
    private static final int INLINE_MEAN_LENGTH = 32;

    /** What a writer's block buffer starts at, and goes back to after an outlier block. */
    private static final int INITIAL_BLOCK_BYTES = 1024;

    /** The largest block buffer a writer keeps between blocks, the same bound a reader keeps for a span. */
    static final int RETAINED_BLOCK_BYTES = ChunkedBytesReader.RETAINED_SPAN_BYTES;

    /**
     * What a written stream records about itself.
     *
     * @param valueBytes the total length of the values before compression, counted as they are written.
     *                   Nothing downstream recovers it: the stored length is what the chunks compressed to,
     *                   and the block offsets address the stream rather than measure it.
     */
    public record Metadata(long numValues, long valueBytes, int valuesPerBlock, ChunkIndexMetadata chunks, MonotonicWriter.Table offsets) {

        public static Metadata empty() {
            return new Metadata(0, 0, EMPTY_VALUES_PER_BLOCK, ChunkIndexMetadata.empty(), MonotonicWriter.Table.NONE);
        }

        public void writeTo(DataOutput out, FormatVersion formatVersion) throws IOException {
            out.writeVLong(numValues);
            if (numValues == 0) {
                return;
            }
            out.writeVLong(valueBytes);
            out.writeVInt(valuesPerBlock);
            chunks.writeTo(out, formatVersion);
            out.writeVLong(offsets.dataOffset());
            out.writeVLong(offsets.dataLength());
            out.writeVInt(offsets.meta().length);
            out.writeBytes(offsets.meta(), 0, offsets.meta().length);
        }

        public static Metadata readFrom(DataInput in, FormatVersion formatVersion) throws IOException {
            final long numValues = in.readVLong();
            if (numValues == 0) {
                return empty();
            }
            final long valueBytes = in.readVLong();
            final int valuesPerBlock = in.readVInt();
            final ChunkIndexMetadata chunks = ChunkIndexMetadata.readFrom(in, formatVersion);
            final long dataOffset = in.readVLong();
            final long dataLength = in.readVLong();
            final byte[] meta = new byte[in.readVInt()];
            in.readBytes(meta, 0, meta.length);
            return new Metadata(numValues, valueBytes, valuesPerBlock, chunks, new MonotonicWriter.Table(dataOffset, dataLength, meta));
        }

        /** Adds the stream to {@code spans}: the chunks, and the table that locates its blocks in the navigation file. */
        public void addSpans(DiskSpans spans) {
            if (numValues == 0) {
                return;
            }
            chunks.addSpans(spans);
            spans.add(DiskSpans.File.NAVIGATION, offsets);
        }

        public Reader open(ColumnInputs inputs) throws IOException {
            if (numValues == 0) {
                return new Reader(null, null, 0, valuesPerBlock);
            }
            final long blocks = (numValues + valuesPerBlock - 1) / valuesPerBlock;
            return new Reader(
                chunks.open(inputs),
                MonotonicReader.open(inputs.navigation(), offsets.meta(), blocks + 1L, offsets.dataOffset(), offsets.dataLength()),
                numValues,
                valuesPerBlock
            );
        }
    }

    /** Appends values in order, a block at a time. A chunk closes at its byte target, so a block can span chunks. */
    public static final class Writer {

        private final ChunkedBytesWriter chunks;
        private final MonotonicWriter offsets;
        private final int valuesPerBlock;
        private long count = 0;
        private long valueBytes = 0;
        // A block's lengths are written ahead of its bytes, so the block is buffered until it is full. It
        // holds valuesPerBlock values, which is bounded and independent of the column.
        private final int[] pending;
        private byte[] pendingBytes = new byte[INITIAL_BLOCK_BYTES];
        // Holds a block's header, or a block of short values assembled inline, so neither is allocated per block.
        private byte[] scratch = BytesRef.EMPTY_BYTES;
        // What stageRuns found, read by the sizing and the write that follow it.
        private int[] runStarts = new int[0];
        private int[] runLens = new int[0];
        private int[] runReps = new int[0];
        private int pendingCount = 0;
        private int pendingLength = 0;
        private int lastBlockChunk = -1;

        public Writer(ChunkCodec codec, ChunkBounds chunkBounds, BlockWindows windows, int valuesPerBlock, ColumnOutputs outputs) {
            this.valuesPerBlock = valuesPerBlock;
            this.pending = new int[valuesPerBlock];
            this.chunks = new ChunkedBytesWriter(codec, chunkBounds, windows, outputs.data(), outputs.navigation());
            this.offsets = new MonotonicWriter(outputs.navigation());
        }

        /**
         * Marks the start of document {@code doc}, in a stream written in document order. Chunks close only between
         * blocks, so the cut for a new window lands at the start of the block holding it.
         */
        public void startDoc(int doc) {
            chunks.startDoc(doc);
        }

        public void add(BytesRef value) throws IOException {
            if (pendingBytes.length < pendingLength + value.length) {
                pendingBytes = ArrayUtil.grow(pendingBytes, pendingLength + value.length);
            }
            System.arraycopy(value.bytes, value.offset, pendingBytes, pendingLength, value.length);
            pending[pendingCount++] = value.length;
            pendingLength += value.length;
            count++;
            valueBytes += value.length;
            if (pendingCount == valuesPerBlock) {
                flushBlock();
            }
        }

        /** The chunk that holds the first byte of the block emitted last; a block that outgrows a chunk continues in the next. */
        int lastBlockChunk() {
            return lastBlockChunk;
        }

        /**
         * Emits the buffered block in whichever layout fits it best.
         *
         * <p><b>Runs</b> stores each distinct value once with how many values in a row hold it. It is taken
         * first and only where it is genuinely smaller, sized against what the stream would otherwise write.
         *
         * <p><b>Inline</b> keeps each length in front of its own value. It suits short values of differing
         * lengths, because the length and the value then repeat as one pattern that a compressor matches
         * whole — splitting them apart costs more than the packing saves.
         *
         * <p><b>Packed</b> bit-packs the lengths at their exact bit width ahead of the bytes, so a block
         * whose values are long, or all of one length, keeps them contiguous and hands a compressor an
         * unbroken run.
         */
        private void flushBlock() throws IOException {
            chunks.boundary(pendingCount);
            lastBlockChunk = chunks.chunkBeingFilled();
            offsets.add(chunks.uncompressedLength());
            // A run of equal values is stored once with a repeat, which is what a column sorted on this
            // field is made of. Worth it only where the runs are long enough to pay for the repeats, so the
            // two forms are sized against each other rather than guessed at.
            // Finding the runs is the part that compares bytes, so it is done once and what it found is what
            // the sizing and the write both read.
            final int runCount = stageRuns();
            if (runsAreSmaller(runCount)) {
                writeRuns(runCount);
                endBlock();
                return;
            }
            // Which layout is smaller is decided after compression, so an uncompressed byte count cannot
            // choose between them. A block of a single length is packed whatever its mean: its lengths
            // then cost a run a compressor takes out. Lengths that differ stay beside their values, up to
            // the mean length where the measured shapes turn over.
            int min = Integer.MAX_VALUE;
            int max = 0;
            for (int i = 0; i < pendingCount; i++) {
                final int length = pending[i];
                min = Math.min(min, length);
                max = Math.max(max, length);
            }
            if (min != max && pendingLength < pendingCount * INLINE_MEAN_LENGTH) {
                writeInline();
            } else {
                writePacked(ByteArrayInts.bitsRequired(max));
            }
            endBlock();
        }

        /**
         * Starts the next block, letting go of buffers that grew too large for outlier values. The block buffer stays while
         * blocks keep filling more than half of it, so a column of large values does not regrow it for every block.
         */
        private void endBlock() {
            final int blockBytes = pendingLength;
            pendingCount = 0;
            pendingLength = 0;
            if (pendingBytes.length > RETAINED_BLOCK_BYTES && blockBytes <= pendingBytes.length / 2) {
                pendingBytes = new byte[INITIAL_BLOCK_BYTES];
            }
            if (scratch.length > RETAINED_BLOCK_BYTES) {
                scratch = BytesRef.EMPTY_BYTES;
            }
        }

        /** The bytes this writer holds on to between blocks. */
        long retainedBytes() {
            return pendingBytes.length + scratch.length + 3L * Integer.BYTES * runStarts.length;
        }

        private void writePacked(int bits) throws IOException {
            // [PACKED marker] [bitsPerValue] [bit-packed lengths] [value bytes follow via second append]
            final int headerBytes = ByteArrayInts.bitPackedLength(pendingCount, bits);
            final int length = 2 + headerBytes;
            scratch = ArrayUtil.growNoCopy(scratch, length);
            scratch[0] = BlockLayout.PACKED.id;
            scratch[1] = (byte) bits;
            ByteArrayInts.writeBitPacked(pending, pendingCount, bits, scratch, 2);
            chunks.append(scratch, 0, length);
            chunks.append(pendingBytes, 0, pendingLength);
        }

        /**
         * Finds the runs the staged values hold, recording where each one's bytes start, how long they are
         * and how many values carry them. This is the only walk that compares bytes; sizing the two forms
         * against each other and writing the runs both read what it left.
         */
        private int stageRuns() {
            if (runStarts.length < pendingCount) {
                runStarts = new int[pendingCount];
                runLens = new int[pendingCount];
                runReps = new int[pendingCount];
            }
            int runs = 0;
            int at = 0;
            for (int i = 0; i < pendingCount; i++) {
                final boolean sameAsPrevious = i > 0
                    && pending[i] == pending[i - 1]
                    && Arrays.equals(pendingBytes, at - pending[i - 1], at, pendingBytes, at, at + pending[i]);
                if (sameAsPrevious) {
                    runReps[runs - 1]++;
                } else {
                    runStarts[runs] = at;
                    runLens[runs] = pending[i];
                    runReps[runs] = 1;
                    runs++;
                }
                at += pending[i];
            }
            return runs;
        }

        private boolean runsAreSmaller(int runCount) {
            if (runCount == pendingCount) {
                return false;
            }
            long runBytes = 0;
            for (int r = 0; r < runCount; r++) {
                runBytes += runLens[r];
            }
            // Two vints a run against one a value, plus the bytes each form actually stores.
            return runBytes + 2L * runCount < pendingLength + pendingCount;
        }

        /** Each distinct value once, preceded by its length and how many documents in a row hold it. */
        private void writeRuns(int runCount) throws IOException {
            scratch = ArrayUtil.growNoCopy(scratch, 1 + (1 + 2 * runCount) * ByteArrayInts.MAX_VINT_BYTES);
            scratch[0] = BlockLayout.RUNS.id;
            int header = 1;
            header += ByteArrayInts.writeVInt(runCount, scratch, header);
            for (int r = 0; r < runCount; r++) {
                header += ByteArrayInts.writeVInt(runLens[r], scratch, header);
                header += ByteArrayInts.writeVInt(runReps[r], scratch, header);
            }
            chunks.append(scratch, 0, header);
            // Values go straight from the block buffer, so the block is not copied a second time.
            for (int r = 0; r < runCount; r++) {
                chunks.append(pendingBytes, runStarts[r], runLens[r]);
            }
        }

        private void writeInline() throws IOException {
            // Each length stays in front of its own value rather than leading the block. A value is then
            // self-describing at its own address and can be handed over without consulting anything else,
            // which is the shape the binary surface speaks. The two are also what repeats, so a compressor
            // matches them as one token where separating them would leave it matching the shorter halves.
            //
            // The block is assembled whole and handed over once. Appending a length and then a value for
            // every one of them costs two calls and two bounds checks per value, to move a handful of bytes.
            // Only a block of short values is written this way, so the copy is small whatever the column holds.
            assert pendingLength < pendingCount * INLINE_MEAN_LENGTH : "inline block of " + pendingLength + " bytes";
            scratch = ArrayUtil.growNoCopy(scratch, 1 + pendingCount * ByteArrayInts.MAX_VINT_BYTES + pendingLength);
            scratch[0] = BlockLayout.INLINE.id;
            int at = 1;
            int from = 0;
            for (int i = 0; i < pendingCount; i++) {
                final int length = pending[i];
                at += ByteArrayInts.writeVInt(length, scratch, at);
                System.arraycopy(pendingBytes, from, scratch, at, length);
                at += length;
                from += length;
            }
            chunks.append(scratch, 0, at);
        }

        public Metadata finish() throws IOException {
            if (count == 0) {
                return Metadata.empty();
            }
            if (pendingCount > 0) {
                flushBlock();
            }
            offsets.add(chunks.uncompressedLength());
            final ChunkIndexMetadata index = ChunkIndexMetadata.of(chunks.finish());
            return new Metadata(count, valueBytes, valuesPerBlock, index, offsets.finish());
        }

    }

    /** Random access by value address; a block is decoded once and its value bounds kept for the next lookup. */
    public static final class Reader {

        private final ChunkedBytesReader chunks;
        private final LongValues offsets;
        private final long numValues;
        private final int valuesPerBlock;

        private final BytesRef block = new BytesRef();
        private long cachedBlock = -1;
        private int[] runLengths = new int[0];
        private int[] runRepeats = new int[0];
        private final int blockShift;
        private final int blockMask;
        private int[] starts;
        private int[] lengths;
        // Cursor for the readVInt(byte[], int[]) overload, reused across block decodes to avoid allocation.
        private final int[] cursor = new int[1];

        Reader(ChunkedBytesReader chunks, LongValues offsets, long numValues, int valuesPerBlock) {
            this.chunks = chunks;
            this.offsets = offsets;
            this.numValues = numValues;
            this.valuesPerBlock = valuesPerBlock;
            // A block holds a power of two values, so the block a value is in and where it sits inside it are
            // a shift and a mask rather than a division and a multiplication, on a path taken once a value.
            assert valuesPerBlock > 0 && (valuesPerBlock & (valuesPerBlock - 1)) == 0
                : "values per block must be a power of two, got " + valuesPerBlock;
            this.blockShift = Integer.numberOfTrailingZeros(valuesPerBlock);
            this.blockMask = valuesPerBlock - 1;
            this.starts = new int[valuesPerBlock];
            this.lengths = new int[valuesPerBlock];
        }

        public long numValues() {
            return numValues;
        }

        /** The most heap reading these values can hold; see {@link ChunkedBytesReader}. */
        public long bytesToCharge() {
            return chunks == null ? 0 : chunks.bytesToCharge();
        }

        /** Prefetches the blocks holding the values at {@code valueAddresses[0, count)}, which it sorts. */
        public void prefetch(long[] valueAddresses, int count) throws IOException {
            Arrays.sort(valueAddresses, 0, count);
            long lastBlock = -1;
            for (int i = 0; i < count; i++) {
                final long block = valueAddresses[i] >>> blockShift;
                if (block != lastBlock) {
                    lastBlock = block;
                    final long start = offsets.get(block);
                    chunks.prefetch(start, offsets.get(block + 1) - start);
                }
            }
        }

        /** Points {@code dst} at the value at {@code valueAddress}; the bytes are valid until the next call. */
        public void get(long valueAddress, BytesRef dst) throws IOException {
            read(valueAddress, dst);
        }

        /**
         * Places the value's bytes in {@code dst} and returns where they begin, as a token comparable only
         * within one reader. Two addresses hold the same stored bytes when this and {@code dst.length} both
         * match: a run is stored once and every value of it points at that one copy, so a caller tells a
         * repeat from a new value without comparing any bytes. The length is part of it because a value of
         * no bytes begins where the value stored after it does.
         *
         * <p>Two equal values stored apart - in different blocks, or in a block that did not take the run
         * form - answer differently, so a caller comparing them treats a repeat as new: correct, slower.
         */
        public long read(long valueAddress, BytesRef dst) throws IOException {
            assert valueAddress >= 0 && valueAddress < numValues : valueAddress + " out of [0, " + numValues + ")";
            final long blockIndex = valueAddress >>> blockShift;
            ensureBlock(blockIndex);
            final int within = (int) (valueAddress & blockMask);
            dst.bytes = block.bytes;
            dst.offset = starts[within];
            dst.length = lengths[within];
            return (blockIndex << 32) | Integer.toUnsignedLong(starts[within]);
        }

        private void ensureBlock(long blockIndex) throws IOException {
            if (blockIndex == cachedBlock) {
                return;
            }
            decodeBlock(blockIndex);
            cachedBlock = blockIndex;
        }

        /** Reads a block's lengths, then walks them to place its values; no value's bytes are examined. */
        private int decodeBlock(long blockIndex) throws IOException {
            final long start = offsets.get(blockIndex);
            final int span = (int) (offsets.get(blockIndex + 1) - start);
            chunks.span(start, span, block);
            final byte[] bytes = block.bytes;
            final BlockLayout layout = BlockLayout.fromId(bytes[block.offset]);
            if (layout == null) {
                throw new CorruptIndexException("unknown block layout [" + (bytes[block.offset] & 0xFF) + "]", chunks.toString());
            }
            final long first = blockIndex << blockShift;
            final int count = (int) Math.min(valuesPerBlock, numValues - first);
            return switch (layout) {
                case RUNS -> {
                    cursor[0] = block.offset + 1;
                    final int runCount = ByteArrayInts.readVInt(bytes, cursor);
                    if (runLengths.length < runCount) {
                        runLengths = new int[runCount];
                        runRepeats = new int[runCount];
                    }
                    for (int r = 0; r < runCount; r++) {
                        runLengths[r] = ByteArrayInts.readVInt(bytes, cursor);
                        runRepeats[r] = ByteArrayInts.readVInt(bytes, cursor);
                    }
                    int at = cursor[0];
                    // Every value of a run points at the one copy of its bytes, so the run is expanded without
                    // the bytes being duplicated.
                    int position = at;
                    int value = 0;
                    for (int r = 0; r < runCount; r++) {
                        for (int k = 0; k < runRepeats[r]; k++) {
                            starts[value] = position;
                            lengths[value] = runLengths[r];
                            value++;
                        }
                        position += runLengths[r];
                    }
                    yield count;
                }
                case INLINE -> {
                    cursor[0] = block.offset + 1;
                    for (int i = 0; i < count; i++) {
                        final int length = ByteArrayInts.readVInt(bytes, cursor);
                        starts[i] = cursor[0];
                        lengths[i] = length;
                        cursor[0] += length;
                    }
                    yield count;
                }
                case PACKED -> {
                    // [bitsPerValue] [bit-packed lengths] [value bytes]
                    final int bits = bytes[block.offset + 1] & 0xFF;
                    final int headerBytes = ByteArrayInts.bitPackedLength(count, bits);
                    ByteArrayInts.readBitPacked(bytes, block.offset + 2, count, bits, lengths);
                    int position = block.offset + 2 + headerBytes;
                    for (int i = 0; i < count; i++) {
                        starts[i] = position;
                        position += lengths[i];
                    }
                    yield count;
                }
            };
        }
    }

    private ValueStream() {}
}
