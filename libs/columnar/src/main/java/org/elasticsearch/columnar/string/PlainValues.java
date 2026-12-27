/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.LongValues;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.LongBlocks;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.substrate.BlockBytesCodec;
import org.elasticsearch.columnar.substrate.BlockWindows;
import org.elasticsearch.columnar.substrate.BytesSink;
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

import java.io.IOException;
import java.util.Arrays;

/**
 * The values of a plain column: their bytes one after another in the data, and each one's length as a column
 * of its own in the lengths file.
 *
 * <p>Each slot stores a code: {@link #NULL_CODE} for a null, {@link #REPEAT} for the value of the slot before, which
 * stores no bytes again, and otherwise two more than the value's byte count. The codes are bit-packed a block at a
 * time with runs and outliers taken out first, and a block's first slot is never a repeat, so every block decodes
 * on its own. Where a value begins is the sum of the byte counts before it: the navigation keeps that sum at the
 * start of every block, and a read adds up the ones inside its block.
 *
 * <p>A column whose values all have one length and none of them null keeps neither: a value begins at its
 * address times that length. Having no codes, it marks no repeats either, so a value equal to the one before
 * it is stored again.
 *
 * <p>Values are read a block of {@code valuesPerBlock} at a time, one span of the byte stream for the block. A block
 * holding more bytes than a chunk is read a value at a time instead.
 */
final class PlainValues {

    private PlainValues() {}

    /** The code of a null slot. */
    static final long NULL_CODE = 0;
    /** The code of a slot holding the same value as the slot before it. */
    static final long REPEAT = 1;
    /** What a value's byte count is stored above. */
    private static final long LENGTH_BASE = 2;

    /** The code a value of {@code length} bytes is stored as, unless it repeats the one before it. */
    static long code(long length) {
        return length + LENGTH_BASE;
    }

    /**
     * Where a plain column's values are, and the units they were written in. {@code starts} and {@code lengths}
     * are absent when {@code constantLength} is not {@code -1}.
     */
    record Metadata(
        int valuesPerBlock,
        long numValues,
        int constantLength,
        int chunkTargetBytes,
        ChunkIndexMetadata chunks,
        MonotonicWriter.Table starts,
        LongBlocks.Metadata lengths
    ) {

        boolean constant() {
            return constantLength >= 0;
        }

        void writeTo(DataOutput out, FormatVersion formatVersion) throws IOException {
            out.writeVInt(valuesPerBlock);
            out.writeVLong(numValues);
            out.writeVInt(constantLength + 1);
            out.writeVInt(chunkTargetBytes);
            chunks.writeTo(out, formatVersion);
            if (constant() == false) {
                out.writeVLong(starts.dataOffset());
                out.writeVLong(starts.dataLength());
                out.writeVInt(starts.meta().length);
                out.writeBytes(starts.meta(), 0, starts.meta().length);
                lengths.writeTo(out, formatVersion);
            }
        }

        static Metadata readFrom(DataInput in, FormatVersion formatVersion) throws IOException {
            final int valuesPerBlock = in.readVInt();
            final long numValues = in.readVLong();
            final int constantLength = in.readVInt() - 1;
            final int chunkTargetBytes = in.readVInt();
            final ChunkIndexMetadata chunks = ChunkIndexMetadata.readFrom(in, formatVersion);
            if (constantLength >= 0) {
                return new Metadata(valuesPerBlock, numValues, constantLength, chunkTargetBytes, chunks, MonotonicWriter.Table.NONE, null);
            }
            final long startsOffset = in.readVLong();
            final long startsLength = in.readVLong();
            final byte[] startsMeta = new byte[in.readVInt()];
            in.readBytes(startsMeta, 0, startsMeta.length);
            final LongBlocks.Metadata lengths = LongBlocks.Metadata.readFrom(in, formatVersion);
            return new Metadata(
                valuesPerBlock,
                numValues,
                constantLength,
                chunkTargetBytes,
                chunks,
                new MonotonicWriter.Table(startsOffset, startsLength, startsMeta),
                lengths
            );
        }

        /** Adds the values to {@code spans}: the chunks, the table of starts when the values differ in length, and their lengths. */
        void addSpans(DiskSpans spans) {
            chunks.addSpans(spans);
            if (constant() == false) {
                spans.add(DiskSpans.File.NAVIGATION, starts);
                lengths.addSpans(spans, DiskSpans.File.LENGTHS);
            }
        }

        Reader open(ColumnInputs inputs) throws IOException {
            return new Reader(this, inputs);
        }
    }

    /** Appends a column's values in slot order. */
    static final class Writer {
        private final ChunkedBytesWriter chunks;
        /** Both null when every value has {@link #constantLength}. */
        private final LongBlocks.Writer lengths;
        private final MonotonicWriter starts;
        private final int constantLength;
        private final int valuesPerBlock;
        private final int lengthBlockSize;
        private final long numValues;
        private final int chunkTargetBytes;
        private long count;
        private long valueBytes;
        private int minLength = -1;
        private int maxLength = -1;

        /** Runs of equal values, counting a run of nulls as one, so a reader can tell whether naming a page's values pays. */
        private long runs;
        private final BytesRefBuilder previous = new BytesRefBuilder();
        private boolean previousNull;
        /** Whether values come through {@link #transfer}, which keeps no {@link #previous}; a column takes one or the other. */
        private Boolean transferred;
        private final boolean tracksOwnerChunk;
        private int ownerChunk;

        /**
         * @param constantLength   the length every value has, which the caller knows before writing any of them,
         *                         or {@code -1}; a column with one keeps no lengths
         * @param tracksOwnerChunk whether the caller reads {@link #ownerChunk}, which only a column that captures
         *                         bounds does
         */
        Writer(
            ChunkCodec codec,
            ChunkBounds bounds,
            int valuesPerBlock,
            int lengthBlockSize,
            long numValues,
            int constantLength,
            ColumnOutputs outputs,
            BlockWindows windows,
            boolean tracksOwnerChunk
        ) {
            assert valuesPerBlock <= lengthBlockSize : valuesPerBlock + " > " + lengthBlockSize;
            this.tracksOwnerChunk = tracksOwnerChunk;
            this.chunks = new ChunkedBytesWriter(codec, bounds, windows, outputs.data(), outputs.navigation());
            this.constantLength = constantLength;
            if (constantLength >= 0) {
                this.lengths = null;
                this.starts = null;
            } else {
                this.lengths = new LongBlocks.Writer(
                    NumericPipeline.runsAndOutliersPipeline(lengthBlockSize),
                    BlockBytesCodec.forId(BlockBytesCodec.IDENTITY_ID),
                    outputs.lengths(),
                    outputs.navigation()
                );
                this.starts = new MonotonicWriter(outputs.navigation());
            }
            this.valuesPerBlock = valuesPerBlock;
            this.lengthBlockSize = lengthBlockSize;
            this.numValues = numValues;
            this.chunkTargetBytes = bounds.targetBytes();
        }

        /** Adds {@code value} and returns whether it equals the value before it. */
        boolean add(BytesRef value) throws IOException {
            assert transferred != Boolean.TRUE : "a column's values are either added or transferred";
            transferred = false;
            if (constantLength >= 0 && value.length != constantLength) {
                // The column's addresses are computed from the length, so one value off it misplaces every one after.
                throw new IllegalStateException("a value of " + value.length + " bytes in a column counted at " + constantLength);
            }
            final boolean repeat = count > 0 && previousNull == false && previous.get().bytesEquals(value);
            store(value, repeat);
            if (repeat == false) {
                runs++;
                previous.copyBytes(value);
            }
            return repeat;
        }

        /**
         * Adds a value that equals the one before it, which the writer holds, so the caller does not read it. The column
         * must have taken its values through {@link #add}, and the one before must be a value, not a null.
         */
        void addRepeat() throws IOException {
            assert transferred != Boolean.TRUE : "a column's values are either added or transferred";
            assert count > 0 && previousNull == false : "only a value can be repeated";
            transferred = false;
            store(previous.get(), true);
        }

        private void store(BytesRef value, boolean repeat) throws IOException {
            startSlot();
            final boolean storesBytes = lengths == null || repeat == false || count % lengthBlockSize == 0;
            if (storesBytes) {
                chunks.fit(value.length);
            }
            recordOwnerChunk();
            if (storesBytes == false) {
                lengths.add(REPEAT);
            } else {
                chunks.append(value.bytes, value.offset, value.length);
                if (lengths != null) {
                    lengths.add(code(value.length));
                }
            }
            valueBytes += value.length;
            minLength = minLength < 0 ? value.length : Math.min(minLength, value.length);
            maxLength = Math.max(maxLength, value.length);
            previousNull = false;
            count++;
        }

        /**
         * Adds the value of {@code length} bytes the cursor is on, handed over a piece at a time. {@code repeat} says
         * whether it equals the value before it.
         */
        void transfer(int length, boolean repeat, StringColumnValues value) throws IOException {
            assert transferred != Boolean.FALSE : "a column's values are either added or transferred";
            transferred = true;
            if (constantLength >= 0 && length != constantLength) {
                throw new IllegalStateException("a value of " + length + " bytes in a column counted at " + constantLength);
            }
            assert repeat == false || (count > 0 && previousNull == false) : "only a value can be repeated";
            startSlot();
            final boolean storesBytes = lengths == null || repeat == false || count % lengthBlockSize == 0;
            if (storesBytes) {
                chunks.fit(length);
            }
            recordOwnerChunk();
            if (storesBytes == false) {
                lengths.add(REPEAT);
            } else {
                final long before = chunks.uncompressedLength();
                value.transferValue(chunks::append);
                if (chunks.uncompressedLength() - before != length) {
                    // The lengths place every later value, so a wrong one misplaces them all.
                    throw new IllegalStateException(
                        "a value said to be " + length + " bytes handed over " + (chunks.uncompressedLength() - before)
                    );
                }
                if (lengths != null) {
                    lengths.add(code(length));
                }
            }
            valueBytes += length;
            minLength = minLength < 0 ? length : Math.min(minLength, length);
            maxLength = Math.max(maxLength, length);
            if (repeat == false) {
                runs++;
            }
            previousNull = false;
            count++;
        }

        void addNull() throws IOException {
            if (constantLength >= 0) {
                throw new IllegalStateException("a null in a column counted as holding none");
            }
            startSlot();
            recordOwnerChunk();
            lengths.add(NULL_CODE);
            if (count == 0 || previousNull == false) {
                runs++;
            }
            previousNull = true;
            count++;
        }

        /** Marks the start of document {@code doc}; see {@link ChunkedBytesWriter#startDoc}. */
        void startDoc(int doc) {
            chunks.startDoc(doc);
        }

        /**
         * The chunk that owns the slot just written: the one holding its first byte, or the one being filled if it has none.
         * Valid only if the writer was built with {@code tracksOwnerChunk}.
         */
        int ownerChunk() {
            assert tracksOwnerChunk : "the writer was not asked to track the chunk that owns a slot";
            return ownerChunk;
        }

        private void recordOwnerChunk() {
            if (tracksOwnerChunk) {
                ownerChunk = chunks.chunkBeingFilled();
            }
        }

        private void startSlot() throws IOException {
            if (starts != null && count % lengthBlockSize == 0) {
                starts.add(chunks.uncompressedLength());
            }
            if (count % valuesPerBlock == 0) {
                // A block of values is read as one span, so a chunk bounded by values counts it whole.
                chunks.boundary((int) Math.min(valuesPerBlock, numValues - count));
            }
        }

        long runs() {
            return runs;
        }

        /**
         * The last value taken through {@link #add}, which {@link #addRepeat} stores again. The caller must not keep or
         * change the returned bytes: the next call of {@link #add} overwrites them.
         */
        BytesRef previousValue() {
            return previous.get();
        }

        long valueBytes() {
            return valueBytes;
        }

        /** The shortest value written, in bytes, or {@code -1} when none was. */
        int minLength() {
            return minLength;
        }

        /** The longest value written, in bytes, or {@code -1} when none was. */
        int maxLength() {
            return maxLength;
        }

        Metadata finish() throws IOException {
            assert count == numValues : "wrote " + count + " values, told " + numValues;
            final ChunkIndexMetadata index = ChunkIndexMetadata.of(chunks.finish());
            if (constantLength >= 0) {
                return new Metadata(valuesPerBlock, count, constantLength, chunkTargetBytes, index, MonotonicWriter.Table.NONE, null);
            }
            return new Metadata(valuesPerBlock, count, -1, chunkTargetBytes, index, starts.finish(), lengths.finish());
        }
    }

    /** Reads a column's values by value address, a block of them and a block of lengths at a time. */
    static final class Reader {
        private final ChunkedBytesReader chunks;
        private final long numValues;
        private final int constantLength;
        private final int valuesShift;
        private final int valuesPerBlock;
        private final int chunkTargetBytes;

        /** Null when every value has {@link #constantLength}. */
        private final LongValues starts;
        private final long numLengthBlocks;
        private final LongBlocks.Reader lengths;
        private final int lengthShift;
        private final int lengthMask;

        /** Where each slot of the loaded block of lengths begins in the byte stream, and how many bytes it holds. */
        private final long[] slotStarts;
        private final int[] slotLengths;
        /** The loaded block of codes, which is what says a slot is null. */
        private final long[] codes;
        private long loadedLengths = -1;
        private int loadedCount;

        /**
         * The byte length of each slot of the block of lengths {@link #lengthsAt} last decoded. Kept apart from
         * {@link #slotLengths} so a lengths-only read neither pays for the byte offsets that block's loader computes
         * nor invalidates the block that loader has loaded. Allocated by the first lengths-only read, so a reader that
         * only filters or reads values never pays for it.
         */
        private int[] lengthsOnly;
        private long lengthsOnlyBlock = -1;

        /** The bytes of the loaded block of values, and the stream position they begin at. */
        private final BytesRef block = new BytesRef();
        private long loadedBlock = -1;
        private long blockStart;
        /** Whether the loaded block was read whole, or holds more bytes than a chunk and is read a value at a time. */
        private boolean blockWhole;

        private Reader(Metadata meta, ColumnInputs inputs) throws IOException {
            this.numValues = meta.numValues();
            this.constantLength = meta.constantLength();
            this.chunks = meta.chunks().open(inputs);
            this.valuesShift = Integer.numberOfTrailingZeros(meta.valuesPerBlock());
            this.valuesPerBlock = meta.valuesPerBlock();
            this.chunkTargetBytes = meta.chunkTargetBytes();
            if (meta.constant()) {
                this.starts = null;
                this.numLengthBlocks = 0;
                this.lengths = null;
                this.lengthShift = 0;
                this.lengthMask = 0;
                this.slotStarts = null;
                this.slotLengths = null;
                this.codes = null;
                return;
            }
            final int lengthBlockSize = meta.lengths().blockSize();
            this.numLengthBlocks = meta.lengths().numBlocks();
            this.lengthShift = Integer.numberOfTrailingZeros(lengthBlockSize);
            this.lengthMask = lengthBlockSize - 1;
            this.starts = MonotonicReader.open(
                inputs.navigation(),
                meta.starts().meta(),
                meta.lengths().numBlocks(),
                meta.starts().dataOffset(),
                meta.starts().dataLength()
            );
            this.lengths = new LongBlocks.Reader(meta.lengths(), inputs.lengths(), inputs.navigation());
            this.slotStarts = new long[lengthBlockSize];
            this.slotLengths = new int[lengthBlockSize];
            this.codes = new long[lengthBlockSize];
        }

        long numValues() {
            return numValues;
        }

        long bytesToCharge() {
            return chunks.bytesToCharge();
        }

        /**
         * Writes the byte length of the value at each of {@code ranks[0..count)} to the same position of {@code out}. A
         * negative rank is skipped and leaves its position untouched. Ranks are value addresses, so this is for a column
         * holding one slot a document, and none of them may address a null slot.
         *
         * <p>A length read needs only the stored codes, so a block is decoded straight to its lengths, without the byte
         * offsets {@link #length} has to place a value. Ranks that arrive in ascending order, as a page's do, decode each
         * block once.
         */
        void lengthsAt(int[] ranks, int count, int[] out) throws IOException {
            if (constantLength >= 0) {
                for (int i = 0; i < count; i++) {
                    if (ranks[i] >= 0) {
                        out[i] = constantLength;
                    }
                }
                return;
            }
            for (int i = 0; i < count; i++) {
                final int rank = ranks[i];
                if (rank < 0) {
                    continue;
                }
                final long block = (long) rank >>> lengthShift;
                if (block != lengthsOnlyBlock) {
                    decodeLengths(block);
                }
                out[i] = lengthsOnly[rank & lengthMask];
            }
        }

        /** Decodes the codes of {@code block} into {@link #lengthsOnly}. */
        private void decodeLengths(long block) throws IOException {
            final long[] stored = lengths.block(block);
            if (lengthsOnly == null) {
                lengthsOnly = new int[lengthMask + 1];
            }
            final int slots = (int) Math.min(lengthsOnly.length, numValues - (block << lengthShift));
            int previous = 0;
            for (int i = 0; i < slots; i++) {
                final long code = stored[i];
                // A repeat takes the length before it, which is zero for a null; a block's first slot is never a repeat.
                previous = code == REPEAT ? previous : code == NULL_CODE ? 0 : (int) (code - LENGTH_BASE);
                lengthsOnly[i] = previous;
            }
            lengthsOnlyBlock = block;
        }

        /**
         * Prefetches the values at {@code [firsts[i], firsts[i] + counts[i])}, a block at a time, in one stage: a column of one
         * length its value blocks, which their addresses locate, and any other column its blocks of lengths and the bytes
         * each of them covers, which the navigation file locates.
         */
        void prefetch(long[] firsts, long[] counts, int count) throws IOException {
            long last = -1;
            for (int i = 0; i < count; i++) {
                for (long address = firsts[i]; address < firsts[i] + counts[i]; address++) {
                    if (constantLength >= 0) {
                        final long block = address >>> valuesShift;
                        if (block != last) {
                            last = block;
                            final long first = block << valuesShift;
                            chunks.prefetch(first * constantLength, (Math.min(first + valuesPerBlock, numValues) - first) * constantLength);
                        }
                    } else {
                        final long block = address >>> lengthShift;
                        if (block != last) {
                            last = block;
                            lengths.prefetchBlocks(block, block);
                            final long start = starts.get(block);
                            final long end = block + 1 < numLengthBlocks ? starts.get(block + 1) : chunks.length();
                            chunks.prefetch(start, end - start);
                        }
                    }
                }
            }
        }

        /** Whether the slot at {@code valueAddress} is null, which its code says. */
        boolean isNull(long valueAddress) throws IOException {
            if (constantLength >= 0) {
                return false;
            }
            loadLengths(valueAddress >>> lengthShift);
            return codes[(int) (valueAddress & lengthMask)] == NULL_CODE;
        }

        /** The length in bytes of the value at {@code valueAddress}; zero for a null. */
        int length(long valueAddress) throws IOException {
            if (constantLength >= 0) {
                return constantLength;
            }
            loadLengths(valueAddress >>> lengthShift);
            return slotLengths[(int) (valueAddress & lengthMask)];
        }

        /** Points {@code dst} at the value at {@code valueAddress}; the bytes are valid until the next call. */
        void get(long valueAddress, BytesRef dst) throws IOException {
            read(valueAddress, dst);
        }

        /**
         * Points {@code dst} at the value and answers where it begins in the byte stream. Two reads with equal
         * answers and lengths read the same stored bytes.
         */
        long read(long valueAddress, BytesRef dst) throws IOException {
            assert valueAddress >= 0 && valueAddress < numValues : valueAddress + " out of [0, " + numValues + ")";
            if (loadBlock(valueAddress >>> valuesShift) == false) {
                final long start = start(valueAddress);
                chunks.span(start, length(valueAddress), dst);
                return start;
            }
            final long start;
            final int length;
            if (constantLength >= 0) {
                start = valueAddress * constantLength;
                length = constantLength;
            } else {
                final int i = (int) (valueAddress & lengthMask);
                start = slotStarts[i];
                length = slotLengths[i];
            }
            dst.bytes = block.bytes;
            dst.offset = block.offset + (int) (start - blockStart);
            dst.length = length;
            return start;
        }

        /** Hands the value at {@code valueAddress} to {@code sink} a piece at a time. A null hands over nothing. */
        void transfer(long valueAddress, BytesSink sink) throws IOException {
            assert valueAddress >= 0 && valueAddress < numValues : valueAddress + " out of [0, " + numValues + ")";
            final int length = length(valueAddress);
            if (length > 0) {
                // Decoding overwrites the buffer the loaded block points into.
                loadedBlock = -1;
                chunks.transfer(start(valueAddress), length, sink);
            }
        }

        /** Whether the slot at {@code valueAddress} is stored as a repeat of the value before it. */
        boolean repeatsPrevious(long valueAddress) throws IOException {
            if (constantLength >= 0) {
                return false;
            }
            loadLengths(valueAddress >>> lengthShift);
            return codes[(int) (valueAddress & lengthMask)] == REPEAT;
        }

        /** Where the value at {@code valueAddress} begins in the byte stream. */
        private long start(long valueAddress) throws IOException {
            if (constantLength >= 0) {
                return valueAddress * constantLength;
            }
            loadLengths(valueAddress >>> lengthShift);
            return slotStarts[(int) (valueAddress & lengthMask)];
        }

        /**
         * The stored codes, a block of them at a time: {@link #NULL_CODE}, {@link #REPEAT}, or a length above
         * {@link #LENGTH_BASE}. A column of one length stores none, and is answered as a block of that length.
         */
        StringColumnReader.SlotBlocks codes() {
            if (constantLength >= 0) {
                final long[] constant = new long[valuesPerBlock];
                Arrays.fill(constant, code(constantLength));
                return new StringColumnReader.SlotBlocks() {
                    @Override
                    public int blockSize() {
                        return valuesPerBlock;
                    }

                    @Override
                    public long numValues() {
                        return numValues;
                    }

                    @Override
                    public long[] block(long index) {
                        return constant;
                    }
                };
            }
            return new StringColumnReader.SlotBlocks() {
                @Override
                public int blockSize() {
                    return lengthMask + 1;
                }

                @Override
                public long numValues() {
                    return numValues;
                }

                @Override
                public long[] block(long index) throws IOException {
                    return lengths.block(index);
                }
            };
        }

        /**
         * Loads the block of values {@code valueBlock} as one span, unless it holds more bytes than a chunk or lies across
         * two, and answers whether it did. A block that is not loaded is read a value at a time.
         */
        private boolean loadBlock(long valueBlock) throws IOException {
            final long first = valueBlock << valuesShift;
            if (constantLength >= 0) {
                if (valueBlock != loadedBlock) {
                    final long end = Math.min(first + valuesPerBlock, numValues);
                    final long length = (end - first) * constantLength;
                    blockStart = first * constantLength;
                    blockWhole = length <= chunkTargetBytes && chunks.inOneChunk(blockStart, (int) length);
                    if (blockWhole) {
                        chunks.span(blockStart, (int) length, block);
                    }
                    loadedBlock = valueBlock;
                }
                return blockWhole;
            }
            loadLengths(first >>> lengthShift);
            if (valueBlock != loadedBlock) {
                // Starts never decrease, a repeat taking the start of the value before it, so the block's
                // bytes run from its first slot's start to its last slot's end.
                final int at = (int) (first & lengthMask);
                final int last = Math.min(at + valuesPerBlock, loadedCount) - 1;
                blockStart = slotStarts[at];
                final long length = slotStarts[last] + slotLengths[last] - blockStart;
                blockWhole = length <= chunkTargetBytes && chunks.inOneChunk(blockStart, (int) length);
                if (blockWhole) {
                    chunks.span(blockStart, (int) length, block);
                }
                loadedBlock = valueBlock;
            }
            return blockWhole;
        }

        private void loadLengths(long lengthBlock) throws IOException {
            if (lengthBlock == loadedLengths) {
                return;
            }
            loadedCount = (int) Math.min(slotStarts.length, numValues - (lengthBlock << lengthShift));
            System.arraycopy(lengths.block(lengthBlock), 0, codes, 0, loadedCount);
            long at = starts.get(lengthBlock);
            for (int i = 0; i < loadedCount; i++) {
                final long code = codes[i];
                if (code == REPEAT) {
                    // Never a block's first slot, and always right after a value.
                    slotStarts[i] = slotStarts[i - 1];
                    slotLengths[i] = slotLengths[i - 1];
                } else {
                    final int length = code == NULL_CODE ? 0 : (int) (code - LENGTH_BASE);
                    slotStarts[i] = at;
                    slotLengths[i] = length;
                    at += length;
                }
            }
            loadedLengths = lengthBlock;
            loadedBlock = -1;
        }
    }
}
