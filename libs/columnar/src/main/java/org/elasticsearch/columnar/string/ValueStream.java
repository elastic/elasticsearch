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
 *
 * <p>A stream of values in sorted order, such as a dictionary of terms, can be written <b>front coded</b>
 * instead: every value after the first of a block is stored as the length it shares with the value before it and
 * the bytes that differ. A reader materializes those values in order, only as far as the one asked for.
 */
public final class ValueStream {

    /**
     * What an empty stream reports as its block size. It holds no values, so nothing ever addresses one and
     * the number only has to be one the reader accepts.
     */
    private static final int EMPTY_VALUES_PER_BLOCK = 1;

    /**
     * The four on-disk block layouts. The first byte of every block is the {@link BlockLayout#id} of the
     * layout that block was written with; any other value is a corrupt index.
     */
    enum BlockLayout {
        /** Lengths interleaved with values: one vInt length in front of each value. */
        INLINE((byte) 0),
        /** Bit-packed lengths at the block head, values contiguous after. */
        PACKED((byte) 1),
        /** Repeated values stored once each with a repeat count. */
        RUNS((byte) 2),
        /** Each value as the length it shares with the one before it and the bytes after that; for sorted values. */
        FRONT_CODED((byte) 3);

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
                case 3 -> FRONT_CODED;
                default -> null;
            };
        }
    }

    /** The modes of a front coded block, the second byte of it. */
    private static final byte FRONT_VARIABLE = 0;
    private static final byte FRONT_FIXED_BYTE = 1;
    private static final byte FRONT_FIXED_NIBBLE = 2;
    private static final byte FRONT_FIXED_DELTA = 3;
    /** The trailing bytes of a value that a step is added to; a step carrying out of them is not a step. */
    private static final int MAX_STEP_BYTES = 7;
    private static final int MAX_NIBBLE = 15;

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
        private final boolean frontCoded;
        private int[] sharedLengths = new int[0];
        // The plan of a block as a first value and runs of a step, which writeSteps fills in.
        private long[] planValue = new long[0];
        private int[] planCount = new int[0];
        private int[] planTerm = new int[0];
        private int planRuns;

        public Writer(ChunkCodec codec, ChunkBounds chunkBounds, BlockWindows windows, int valuesPerBlock, ColumnOutputs outputs) {
            this(codec, chunkBounds, windows, valuesPerBlock, outputs, false);
        }

        /** As above; with {@code frontCoded} every block is {@link BlockLayout#FRONT_CODED}: add the values in sorted order. */
        public Writer(
            ChunkCodec codec,
            ChunkBounds chunkBounds,
            BlockWindows windows,
            int valuesPerBlock,
            ColumnOutputs outputs,
            boolean frontCoded
        ) {
            this.frontCoded = frontCoded;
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
            if (frontCoded) {
                writeFrontCoded();
                pendingCount = 0;
                pendingLength = 0;
                return;
            }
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

        private void writeFrontCoded() throws IOException {
            // [FRONT_CODED marker] [mode], then by mode:
            // VARIABLE: per value [vInt shared with the one before] [vInt bytes after that] [those bytes]
            // FIXED_BYTE / FIXED_NIBBLE: [vInt length of every value] [one shared length per value but the first, a byte or
            // a nibble each] [the bytes after the shared ones, value after value]
            // FIXED_DELTA: [vInt length of every value] [the first value] [vInt runs], then per run either [vLong step << 1]
            // [vInt values] for values each the one before plus the step, or [vLong shared << 1 | 1] [bytes after the shared
            // ones] for one value that is not
            if (sharedLengths.length < pendingCount) {
                sharedLengths = new int[pendingCount];
            }
            boolean fixed = true;
            boolean nibbles = true;
            int from = 0;
            int previousFrom = 0;
            for (int i = 0; i < pendingCount; i++) {
                final int length = pending[i];
                if (i == 0) {
                    sharedLengths[0] = 0;
                } else {
                    final int mismatch = Arrays.mismatch(
                        pendingBytes,
                        previousFrom,
                        previousFrom + pending[i - 1],
                        pendingBytes,
                        from,
                        from + length
                    );
                    sharedLengths[i] = mismatch < 0 ? Math.min(pending[i - 1], length) : mismatch;
                    fixed &= length == pending[0];
                    nibbles &= sharedLengths[i] <= MAX_NIBBLE;
                }
                previousFrom = from;
                from += length;
            }
            scratch = ArrayUtil.growNoCopy(
                scratch,
                2 + 2 * ByteArrayInts.MAX_VINT_BYTES + pendingCount * (ByteArrayInts.MAX_VLONG_BYTES + ByteArrayInts.MAX_VINT_BYTES)
                    + pendingLength
            );
            scratch[0] = BlockLayout.FRONT_CODED.id;
            int at = 2;
            if (fixed && pendingCount > 1 && writeSteps(pending[0], nibbles)) {
                return;
            }
            if (fixed) {
                scratch[1] = nibbles ? FRONT_FIXED_NIBBLE : FRONT_FIXED_BYTE;
                at += ByteArrayInts.writeVInt(pending[0], scratch, at);
                final int shared = pendingCount - 1;
                final int sharedBytes = nibbles ? (shared + 1) / 2 : shared;
                Arrays.fill(scratch, at, at + sharedBytes, (byte) 0);
                for (int i = 1; i < pendingCount; i++) {
                    if (nibbles) {
                        scratch[at + (i - 1) / 2] |= (byte) ((i - 1 & 1) == 0 ? sharedLengths[i] << 4 : sharedLengths[i]);
                    } else {
                        scratch[at + i - 1] = (byte) sharedLengths[i];
                    }
                }
                at += sharedBytes;
                from = 0;
                for (int i = 0; i < pendingCount; i++) {
                    final int rest = pending[i] - sharedLengths[i];
                    System.arraycopy(pendingBytes, from + sharedLengths[i], scratch, at, rest);
                    at += rest;
                    from += pending[i];
                }
            } else {
                scratch[1] = FRONT_VARIABLE;
                from = 0;
                for (int i = 0; i < pendingCount; i++) {
                    final int rest = pending[i] - sharedLengths[i];
                    at += ByteArrayInts.writeVInt(sharedLengths[i], scratch, at);
                    at += ByteArrayInts.writeVInt(rest, scratch, at);
                    System.arraycopy(pendingBytes, from + sharedLengths[i], scratch, at, rest);
                    at += rest;
                    from += pending[i];
                }
            }
            chunks.append(scratch, 0, at);
        }

        /**
         * Writes the block as a first value and runs of the step from one value to the next, when that is smaller than the
         * other fixed length forms. A step is the difference of the last {@link #MAX_STEP_BYTES} bytes, read as a number,
         * where the bytes before them are the same; a value that is not such a step from the one before it is kept apart.
         *
         * @return whether the block was written
         */
        private boolean writeSteps(int length, boolean nibbles) throws IOException {
            if (length == 0) {
                return false;
            }
            if (planValue.length < pendingCount) {
                planValue = new long[pendingCount];
                planCount = new int[pendingCount];
                planTerm = new int[pendingCount];
            }
            final int width = Math.min(length, MAX_STEP_BYTES);
            planRuns = 0;
            long previous = tail(0, length, width);
            for (int i = 1; i < pendingCount; i++) {
                final long tail = tail(i * length, length, width);
                final long step = tail - previous;
                previous = tail;
                if (sharedLengths[i] >= length - width && sharedLengths[i] < length && step > 0) {
                    if (planRuns > 0 && planCount[planRuns - 1] > 0 && planValue[planRuns - 1] == step) {
                        planCount[planRuns - 1]++;
                    } else {
                        planValue[planRuns] = step;
                        planCount[planRuns] = 1;
                        planRuns++;
                    }
                } else {
                    planValue[planRuns] = sharedLengths[i];
                    planCount[planRuns] = 0;
                    planTerm[planRuns] = i;
                    planRuns++;
                }
            }
            long stepsSize = 2 + ByteArrayInts.vIntLength(length) + length + ByteArrayInts.vIntLength(planRuns);
            long fixedSize = 2 + ByteArrayInts.vIntLength(length) + (nibbles ? pendingCount / 2 : pendingCount - 1) + length;
            for (int r = 0; r < planRuns; r++) {
                if (planCount[r] > 0) {
                    stepsSize += vLongLength(planValue[r] << 1) + ByteArrayInts.vIntLength(planCount[r]);
                } else {
                    stepsSize += vLongLength(planValue[r] << 1 | 1) + length - planValue[r];
                }
            }
            for (int i = 1; i < pendingCount; i++) {
                fixedSize += length - sharedLengths[i];
            }
            if (stepsSize >= fixedSize) {
                return false;
            }
            scratch[1] = FRONT_FIXED_DELTA;
            int at = 2;
            at += ByteArrayInts.writeVInt(length, scratch, at);
            System.arraycopy(pendingBytes, 0, scratch, at, length);
            at += length;
            at += ByteArrayInts.writeVInt(planRuns, scratch, at);
            for (int r = 0; r < planRuns; r++) {
                if (planCount[r] > 0) {
                    at += ByteArrayInts.writeVLong(planValue[r] << 1, scratch, at);
                    at += ByteArrayInts.writeVInt(planCount[r], scratch, at);
                } else {
                    final int shared = (int) planValue[r];
                    at += ByteArrayInts.writeVLong(planValue[r] << 1 | 1, scratch, at);
                    System.arraycopy(pendingBytes, planTerm[r] * length + shared, scratch, at, length - shared);
                    at += length - shared;
                }
            }
            chunks.append(scratch, 0, at);
            return true;
        }

        /** The last {@code width} bytes of the value of {@code length} bytes at {@code from}, as a number. */
        private long tail(int from, int length, int width) {
            long value = 0;
            for (int b = length - width; b < length; b++) {
                value = value << 8 | (pendingBytes[from + b] & 0xFF);
            }
            return value;
        }

        private static int vLongLength(long value) {
            return (70 - Long.numberOfLeadingZeros(value | 1)) / 7;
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
        // A front coded block is expanded here, a value at a time as far as one is asked for, since its values are not
        // contiguous in the block.
        private boolean frontCoded;
        private byte[] frontBytes = new byte[0];
        private int frontEnd;
        private int frontCursor;
        private byte frontMode;
        private int frontFixedLength;
        private int frontSharedAt;
        private long frontStep;
        private int frontStepsLeft;
        private int frontRunsLeft;
        private int frontDecoded;
        private int frontCount;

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

        /** The values to a block, so a reader of sorted values can bisect over the first of each. */
        public int valuesPerBlock() {
            return valuesPerBlock;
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
            if (frontCoded) {
                decodeFrontCodedTo(within);
                dst.bytes = frontBytes;
            } else {
                dst.bytes = block.bytes;
            }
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

        /** Expands the cached front coded block's values up to and including {@code within}; the earlier ones are kept. */
        private void decodeFrontCodedTo(int within) throws IOException {
            final byte[] bytes = block.bytes;
            while (frontDecoded <= within) {
                final int i = frontDecoded;
                if (frontMode == FRONT_FIXED_DELTA) {
                    decodeStepValue(i, bytes);
                    frontDecoded++;
                    continue;
                }
                final int shared;
                final int suffix;
                cursor[0] = frontCursor;
                if (frontMode == FRONT_VARIABLE) {
                    shared = ByteArrayInts.readVInt(bytes, cursor);
                    suffix = ByteArrayInts.readVInt(bytes, cursor);
                } else {
                    if (i == 0) {
                        shared = 0;
                    } else if (frontMode == FRONT_FIXED_BYTE) {
                        shared = bytes[frontSharedAt + i - 1] & 0xFF;
                    } else {
                        final int packed = bytes[frontSharedAt + (i - 1) / 2] & 0xFF;
                        shared = (i - 1 & 1) == 0 ? packed >>> 4 : packed & MAX_NIBBLE;
                    }
                    suffix = frontFixedLength - shared;
                }
                if (shared < 0 || suffix < 0 || shared > (i == 0 ? 0 : lengths[i - 1]) || i >= frontCount) {
                    throw new CorruptIndexException("corrupt front coded block", chunks.toString());
                }
                final int length = shared + suffix;
                frontBytes = ArrayUtil.grow(frontBytes, frontEnd + length);
                if (shared > 0) {
                    System.arraycopy(frontBytes, starts[i - 1], frontBytes, frontEnd, shared);
                }
                System.arraycopy(bytes, cursor[0], frontBytes, frontEnd + shared, suffix);
                starts[i] = frontEnd;
                lengths[i] = length;
                frontEnd += length;
                frontCursor = cursor[0] + suffix;
                frontDecoded++;
            }
        }

        /** Expands value {@code i} of a block of steps: the one before it plus the step of its run, or one kept apart. */
        private void decodeStepValue(int i, byte[] bytes) throws IOException {
            final int length = frontFixedLength;
            if (i >= frontCount) {
                throw new CorruptIndexException("corrupt front coded block", chunks.toString());
            }
            frontBytes = ArrayUtil.grow(frontBytes, frontEnd + length);
            if (i == 0) {
                System.arraycopy(bytes, frontSharedAt, frontBytes, frontEnd, length);
            } else {
                boolean apart = false;
                if (frontStepsLeft == 0) {
                    if (frontRunsLeft <= 0) {
                        throw new CorruptIndexException("front coded block runs out of runs", chunks.toString());
                    }
                    frontRunsLeft--;
                    cursor[0] = frontCursor;
                    final long header = ByteArrayInts.readVLong(bytes, cursor);
                    if ((header & 1) == 1) {
                        final int shared = (int) (header >>> 1);
                        if (shared < 0 || shared > length) {
                            throw new CorruptIndexException("corrupt front coded block", chunks.toString());
                        }
                        System.arraycopy(frontBytes, starts[i - 1], frontBytes, frontEnd, shared);
                        System.arraycopy(bytes, cursor[0], frontBytes, frontEnd + shared, length - shared);
                        frontCursor = cursor[0] + length - shared;
                        apart = true;
                    } else {
                        frontStep = header >>> 1;
                        frontStepsLeft = ByteArrayInts.readVInt(bytes, cursor);
                        frontCursor = cursor[0];
                        if (frontStep <= 0 || frontStepsLeft <= 0) {
                            throw new CorruptIndexException("corrupt front coded block", chunks.toString());
                        }
                    }
                }
                if (apart == false) {
                    System.arraycopy(frontBytes, starts[i - 1], frontBytes, frontEnd, length);
                    long carry = frontStep;
                    for (int b = length - 1; b >= length - MAX_STEP_BYTES && b >= 0 && carry != 0; b--) {
                        carry += frontBytes[frontEnd + b] & 0xFF;
                        frontBytes[frontEnd + b] = (byte) carry;
                        carry >>>= 8;
                    }
                    if (carry != 0) {
                        throw new CorruptIndexException("a step of a front coded block carries out of its bytes", chunks.toString());
                    }
                    frontStepsLeft--;
                }
            }
            starts[i] = frontEnd;
            lengths[i] = length;
            frontEnd += length;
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
            frontCoded = layout == BlockLayout.FRONT_CODED;
            return switch (layout) {
                case FRONT_CODED -> {
                    frontMode = bytes[block.offset + 1];
                    cursor[0] = block.offset + 2;
                    if (frontMode == FRONT_VARIABLE) {
                        frontCursor = cursor[0];
                    } else if (frontMode == FRONT_FIXED_DELTA) {
                        frontFixedLength = ByteArrayInts.readVInt(bytes, cursor);
                        frontSharedAt = cursor[0];
                        cursor[0] += frontFixedLength;
                        frontRunsLeft = ByteArrayInts.readVInt(bytes, cursor);
                        frontStepsLeft = 0;
                        frontCursor = cursor[0];
                    } else if (frontMode == FRONT_FIXED_BYTE || frontMode == FRONT_FIXED_NIBBLE) {
                        frontFixedLength = ByteArrayInts.readVInt(bytes, cursor);
                        frontSharedAt = cursor[0];
                        final int shared = count - 1;
                        frontCursor = frontSharedAt + (frontMode == FRONT_FIXED_NIBBLE ? (shared + 1) / 2 : shared);
                    } else {
                        throw new CorruptIndexException("unknown front coded mode [" + frontMode + "]", chunks.toString());
                    }
                    frontEnd = 0;
                    frontDecoded = 0;
                    frontCount = count;
                    yield count;
                }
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
