/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.atomic.LongAdder;

/** Flat scalar leaves of the structural (2.1/2.2) layout. Repetition and definition levels belong to the chunk. */
final class LanceStructuralPage implements Closeable {
    @FunctionalInterface
    interface SliceReader {
        ByteBuffer bytes(long offset, int size) throws IOException;
    }

    private record Chunk(long start, int rows, long offset, int size) {}

    private record DecodedChunk(@Nullable ByteBuffer defs, @Nullable ByteBuffer data) {}

    private final LanceInput input;
    private final CircuitBreaker breaker;
    @Nullable
    private final NodeByteBudget pageCacheBudget;
    @Nullable
    private final LongAdder transientFallbacks;
    private final LanceProto layout;
    private final LanceProto values;
    private final Chunk[] chunks;
    private final boolean large;
    private final boolean nullable;
    private final int bufferCount;
    private final long dictionaryOffset;
    private final int dictionarySize;
    private LanceDictionary.Strings dictionary;
    private ByteBuffer fixedDictionary;
    private int dictionaryItems;
    private BytesRefVector cachedDictVector;
    private byte[] externalConstant;
    private long dictionaryCharged;
    private NodeByteBudget.Hold dictionaryHold;
    private boolean transientDictionary;
    private long chunkCharged;
    private NodeByteBudget.Hold chunkHold;
    private boolean transientChunk;
    private int index;
    private DecodedChunk cached;

    LanceStructuralPage(
        LanceInput input,
        SliceReader initReader,
        long rows,
        List<Long> offsets,
        List<Long> sizes,
        LanceProto page,
        CircuitBreaker breaker,
        @Nullable NodeByteBudget pageCacheBudget,
        @Nullable LongAdder transientFallbacks
    ) throws IOException {
        this.input = input;
        this.breaker = breaker;
        this.pageCacheBudget = pageCacheBudget;
        this.transientFallbacks = transientFallbacks;
        int kind = page.variant("page layout");
        if (kind == 2) {
            layout = page.message(2);
            var layers = layout.numbers(5);
            if (layout.has(7) || layout.has(8) || (layers.equals(List.of(1L)) || layers.equals(List.of(3L))) == false) {
                throw new IOException("Unsupported Lance constant page with levels");
            }
            nullable = layers.equals(List.of(3L));
            if (offsets.isEmpty()) {
                if (layout.has(6) == false && nullable == false) {
                    throw new IOException("Missing value in non-null Lance constant page");
                }
                dictionaryOffset = 0;
                dictionarySize = 0;
            } else if (offsets.size() == 1 && layout.has(6) == false && nullable == false) {
                dictionaryOffset = offsets.getFirst();
                dictionarySize = LanceInput.count(sizes.getFirst(), "constant value size");
            } else {
                throw new IOException("Unsupported Lance constant page buffer layout");
            }
            values = null;
            chunks = null;
            bufferCount = 0;
            large = false;
            return;
        }
        if (kind != 1) {
            throw new IOException("Unsupported Lance structural page layout [" + kind + "]");
        }
        layout = page.message(1);
        var layers = layout.numbers(6);
        nullable = layout.has(2);
        if (offsets.size() != (layout.has(4) ? 3 : 2)
            || layout.has(1)
            || (layout.has(4) == false && layout.number(5) != 0)
            || layout.number(8) != 0
            || layout.number(9) != rows
            || layers.equals(List.of(nullable ? 3L : 1L)) == false) {
            throw new IOException("Unsupported nested Lance mini-block layout");
        }
        dictionaryOffset = layout.has(4) ? offsets.get(2) : 0;
        dictionarySize = layout.has(4) ? LanceInput.count(sizes.get(2), "dictionary size") : 0;
        bufferCount = LanceInput.count(layout.number(7), "mini-block value buffer count");
        if (bufferCount < 1 || bufferCount > 8) {
            throw new IOException("Unsupported Lance mini-block value buffer count");
        }
        values = layout.message(3);
        large = layout.number(10) != 0;
        int wordBytes = large ? 4 : 2;
        int tableSize = LanceInput.count(sizes.getFirst(), "mini-block table length");
        if (tableSize == 0 || tableSize % wordBytes != 0 || tableSize / wordBytes > 65536) {
            throw new IOException("Invalid or oversized Lance mini-block table");
        }
        ByteBuffer table = initReader.bytes(offsets.getFirst(), tableSize);
        chunks = new Chunk[tableSize / wordBytes];
        long row = 0;
        long consumed = 0;
        for (int i = 0; i < chunks.length; i++) {
            long word = large ? Integer.toUnsignedLong(table.getInt()) : Short.toUnsignedInt(table.getShort());
            int log = (int) (word & 15);
            boolean last = i == chunks.length - 1;
            int items = last ? LanceInput.count(rows - row, "last chunk row count") : 1 << log;
            int size = LanceInput.count(((word >>> 4) + 1) * 8, "chunk size");
            if ((last == false && log == 0)
                || (last && log != 0 && items != 1 << log)
                || items <= 0
                || row > rows - items
                || consumed > sizes.get(1) - size) {
                throw new IOException("Invalid Lance mini-block extents");
            }
            chunks[i] = new Chunk(row, items, offsets.get(1) + consumed, size);
            row += items;
            consumed += size;
        }
        if (consumed != sizes.get(1)) {
            throw new IOException("Lance mini-block table does not cover its data buffer");
        }
    }

    void read(String type, long first, int count, LanceColumnSink sink) throws IOException {
        try {
            if (chunks == null) {
                readConstant(type, count, sink);
                return;
            }
            while (count > 0) {
                Chunk chunk = advanceToChunk(first);
                int start = LanceInput.count(first - chunk.start, "mini-block row offset");
                ensureChunkLoaded(type, chunk);
                int take = Math.min(chunk.rows - start, count);
                try {
                    decode(type, chunk.rows, cached, start, take, sink);
                } finally {
                    finishChunkSlice(chunk, start, take);
                }
                first += take;
                count -= take;
            }
        } finally {
            releaseTransientState();
        }
    }

    Block readBlock(String type, long first, int count, BlockFactory blocks) throws IOException {
        try {
            if (chunks == null) {
                return readConstantBlock(type, count, blocks);
            }
            if (count == 0) {
                return blocks.newConstantNullBlock(0);
            }
            if ("string".equals(type)) {
                return layout.has(4) ? readStringDictionaryBlock(first, count, blocks) : readVariableStringBlock(first, count, blocks);
            }
            return switch (type) {
                case "bool" -> readBooleanBlock(first, count, blocks);
                case "int32" -> readIntBlock(first, count, blocks);
                case "int64" -> readLongBlock(first, count, blocks);
                case "float", "double" -> readDoubleBlock(type, first, count, blocks);
                default -> throw new IOException("Unsupported Lance scalar [" + type + "]");
            };
        } finally {
            releaseTransientState();
        }
    }

    private Chunk advanceToChunk(long first) throws IOException {
        while (true) {
            Chunk chunk = chunks[index];
            int start = LanceInput.count(first - chunk.start, "mini-block row offset");
            if (start < chunk.rows) {
                return chunk;
            }
            releaseChunk();
            index++;
        }
    }

    private void finishChunkSlice(Chunk chunk, int start, int take) {
        if (start + take >= chunk.rows) {
            releaseChunk();
            index++;
        } else if (transientChunk) {
            releaseChunk();
        }
    }

    private void ensureChunkLoaded(String type, Chunk chunk) throws IOException {
        if (cached != null) {
            return;
        }
        long rawCharge = HeapFootprint.byteArrayBytes(chunk.size);
        breaker.addEstimateBytesAndMaybeBreak(rawCharge, "<lance_chunk_io>");
        DecodedChunk decoded;
        long retained;
        try {
            decoded = decodeChunk(type, chunk.rows, input.bytes(chunk.offset, chunk.size));
            retained = retainedChunkBytes(decoded);
            if (retained > 0) {
                breaker.addEstimateBytesAndMaybeBreak(retained, "<lance_chunk>");
                chunkCharged = retained;
            }
        } finally {
            breaker.addWithoutBreaking(-rawCharge);
        }
        if (pageCacheBudget != null && retained > 0) {
            NodeByteBudget.Hold hold = pageCacheBudget.tryAdmit(retained);
            if (hold != null) {
                chunkHold = hold;
                transientChunk = false;
            } else {
                // Lossless transient fallback: serve the current batch without evicting footer caches or failing the query.
                transientChunk = true;
                recordTransientFallback();
            }
        } else {
            transientChunk = false;
        }
        cached = decoded;
    }

    private void readConstant(String type, int count, LanceColumnSink sink) throws IOException {
        if (layout.has(6)) {
            if ("string".equals(type)) {
                byte[] utf8 = layout.bytes(6).toByteArray();
                for (int i = 0; i < count; i++) {
                    sink.appendBytes(utf8);
                }
            } else {
                ByteBuffer value = layout.bytes(6).asReadOnlyByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
                validateScalarSize(type, value, 1);
                for (int i = 0; i < count; i++) {
                    appendScalar(type, value, 0, sink);
                }
            }
            return;
        }
        if (nullable) {
            for (int i = 0; i < count; i++) {
                sink.appendNull();
            }
            return;
        }
        byte[] utf8 = loadExternalConstant(type);
        for (int i = 0; i < count; i++) {
            sink.appendBytes(utf8);
        }
    }

    private Block readConstantBlock(String type, int count, BlockFactory blocks) throws IOException {
        if (layout.has(6)) {
            if ("string".equals(type)) {
                return blocks.newConstantBytesRefBlockWith(new BytesRef(layout.bytes(6).toByteArray()), count);
            }
            ByteBuffer value = layout.bytes(6).asReadOnlyByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
            validateScalarSize(type, value, 1);
            return switch (type) {
                case "bool" -> blocks.newConstantBooleanBlockWith((value.get(0) & 1) != 0, count);
                case "int32" -> blocks.newConstantIntBlockWith(value.getInt(0), count);
                case "int64" -> blocks.newConstantLongBlockWith(value.getLong(0), count);
                case "float" -> blocks.newConstantDoubleBlockWith(value.getFloat(0), count);
                case "double" -> blocks.newConstantDoubleBlockWith(value.getDouble(0), count);
                default -> throw new IOException("Unsupported Lance scalar [" + type + "]");
            };
        }
        if (nullable) {
            return blocks.newConstantNullBlock(count);
        }
        byte[] utf8 = loadExternalConstant(type);
        return blocks.newConstantBytesRefBlockWith(new BytesRef(utf8), count);
    }

    private byte[] loadExternalConstant(String type) throws IOException {
        if ("string".equals(type) == false) {
            throw new IOException("Unsupported external Lance constant page for [" + type + "]");
        }
        if (externalConstant != null) {
            return externalConstant;
        }
        if (dictionarySize < 20) {
            throw new IOException("Truncated Lance constant variable-width value");
        }
        long rawCharge = HeapFootprint.byteArrayBytes(dictionarySize);
        breaker.addEstimateBytesAndMaybeBreak(rawCharge, "<lance_constant_io>");
        try {
            ByteBuffer raw = input.bytes(dictionaryOffset, dictionarySize);
            int len = dictionarySize - 20;
            if (raw.getInt(0) != 2 || raw.getInt(4) != 8 || raw.getInt(8) != len || raw.getInt(12) != 0 || raw.getInt(16) != len) {
                throw new IOException("Invalid Lance constant variable-width framing");
            }
            long retained = HeapFootprint.byteArrayBytes(len);
            breaker.addEstimateBytesAndMaybeBreak(retained, "<lance_constant>");
            dictionaryCharged = retained;
            byte[] utf8 = new byte[len];
            raw.get(20, utf8);
            if (pageCacheBudget != null && len > 0) {
                NodeByteBudget.Hold hold = pageCacheBudget.tryAdmit(retained);
                if (hold != null) {
                    dictionaryHold = hold;
                    transientDictionary = false;
                } else {
                    transientDictionary = true;
                    recordTransientFallback();
                }
            } else {
                transientDictionary = false;
            }
            externalConstant = utf8;
            return utf8;
        } finally {
            breaker.addWithoutBreaking(-rawCharge);
        }
    }

    private Block readStringDictionaryBlock(long first, int count, BlockFactory blocks) throws IOException {
        long preAdjusted = blocks.preAdjustBreakerForInt(count);
        boolean ordinalsTransferred = false;
        try {
            int[] ordinals = new int[count];
            BitSet nulls = null;
            int out = 0;
            while (out < count) {
                Chunk chunk = advanceToChunk(first);
                int start = LanceInput.count(first - chunk.start, "mini-block row offset");
                ensureChunkLoaded("string", chunk);
                int take = Math.min(chunk.rows - start, count - out);
                try {
                    DecodedChunk current = cached;
                    if (current.data == null) {
                        if (nulls == null) {
                            nulls = new BitSet(count);
                        }
                        nulls.set(out, out + take);
                    } else {
                        for (int i = 0; i < take; i++) {
                            int row = start + i;
                            if (nullable && current.defs.getShort(row * 2) != 0) {
                                if (nulls == null) {
                                    nulls = new BitSet(count);
                                }
                                nulls.set(out + i);
                                continue;
                            }
                            int key = current.data.getInt(row * 4);
                            if (key < 0 || key >= dictionaryItems) {
                                throw new IOException("Invalid Lance dictionary index [" + key + "]");
                            }
                            ordinals[out + i] = key;
                        }
                    }
                } finally {
                    finishChunkSlice(chunk, start, take);
                }
                out += take;
                first += take;
            }
            int nullCount = nulls == null ? 0 : nulls.cardinality();
            int nonNullCount = count - nullCount;
            if (nonNullCount == 0) {
                blocks.adjustBreaker(-preAdjusted);
                ordinalsTransferred = true;
                return blocks.newConstantNullBlock(count);
            }
            if (transientDictionary == false && OrdinalBytesRefBlock.isDense(nonNullCount, dictionaryItems)) {
                IntBlock ordinalsBlock = buildIntBlock(ordinals, nulls, count, preAdjusted, blocks);
                ordinalsTransferred = true;
                boolean wrapped = false;
                try {
                    BytesRefVector dictVector = ensureCachedDictVector(blocks);
                    dictVector.incRef();
                    OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(ordinalsBlock, dictVector);
                    wrapped = true;
                    return block;
                } finally {
                    if (wrapped == false) {
                        ordinalsBlock.close();
                    }
                }
            }
            // Sparse dictionary batch or M-4 transient fallback: materialize directly from the contiguous arena.
            blocks.adjustBreaker(-preAdjusted);
            ordinalsTransferred = true;
            BytesRef scratch = new BytesRef(dictionary.bytes(), 0, 0);
            try (BytesRefBlock.Builder builder = blocks.newBytesRefBlockBuilder(count)) {
                for (int i = 0; i < count; i++) {
                    if (nulls != null && nulls.get(i)) {
                        builder.appendNull();
                    } else {
                        int key = ordinals[i];
                        scratch.offset = dictionary.offset(key);
                        scratch.length = dictionary.length(key);
                        builder.appendBytesRef(scratch);
                    }
                }
                return builder.build();
            }
        } finally {
            if (ordinalsTransferred == false) {
                blocks.adjustBreaker(-preAdjusted);
            }
        }
    }

    private BytesRefVector ensureCachedDictVector(BlockFactory blocks) {
        BlockFactory parent = blocks.parent();
        if (cachedDictVector != null) {
            return cachedDictVector;
        }
        BytesRefVector vector = parent.newDirectBytesRefVector(dictionary.bytes(), dictionary.startOffsets(), dictionary.items());
        vector.allowPassingToDifferentDriver();
        cachedDictVector = vector;
        // Ownership of the dictionary arena's breaker charge transfers to the ref-counted DirectBytesRefVector on parent.
        if (dictionaryCharged != 0) {
            long refund = dictionaryCharged;
            dictionaryCharged = 0;
            breaker.addWithoutBreaking(-refund);
        }
        return vector;
    }

    private Block readVariableStringBlock(long first, int count, BlockFactory blocks) throws IOException {
        Chunk firstChunk = advanceToChunk(first);
        int firstStart = LanceInput.count(first - firstChunk.start, "mini-block row offset");
        if (firstStart + count <= firstChunk.rows) {
            ensureChunkLoaded("string", firstChunk);
            DecodedChunk current = cached;
            if (current.data == null) {
                finishChunkSlice(firstChunk, firstStart, count);
                return blocks.newConstantNullBlock(count);
            }
            boolean hasNull = false;
            boolean allNull = nullable;
            for (int i = 0; nullable && i < count; i++) {
                if (current.defs.getShort((firstStart + i) * 2) != 0) {
                    hasNull = true;
                } else {
                    allNull = false;
                }
            }
            if (allNull) {
                finishChunkSlice(firstChunk, firstStart, count);
                return blocks.newConstantNullBlock(count);
            }
            if (hasNull == false) {
                ByteBuffer data = current.data;
                long minOffset = (firstChunk.rows + 1L) * 4;
                int firstByte = data.getInt(firstStart * 4);
                int prev = firstByte;
                for (int i = 0; i < count; i++) {
                    int begin = data.getInt((firstStart + i) * 4);
                    int end = data.getInt((firstStart + i + 1) * 4);
                    if (begin != prev || begin < minOffset || end < begin || end > data.limit()) {
                        finishChunkSlice(firstChunk, firstStart, count);
                        throw new IOException("Invalid Lance UTF-8 mini-block offsets");
                    }
                    prev = end;
                }
                int utf8Bytes = prev - firstByte;
                int[] startOffsets = new int[count + 1];
                boolean fullDenseTransfer = firstStart == 0
                    && count == firstChunk.rows
                    && data.hasArray()
                    && (current.defs == null || current.defs.hasArray() == false || current.defs.array() != data.array())
                    && utf8Bytes * 2 >= data.array().length;
                if (fullDenseTransfer) {
                    byte[] backing = data.array();
                    int base = data.arrayOffset();
                    for (int i = 0; i <= count; i++) {
                        startOffsets[i] = base + data.getInt(i * 4);
                    }
                    // Release the mini-block's temporary charge before DirectBytesRefVector charges the transferred byte[].
                    finishChunkSlice(firstChunk, firstStart, count);
                    return blocks.newDirectBytesRefVector(backing, startOffsets, count).asBlock();
                }
                byte[] compact = new byte[utf8Bytes];
                data.get(firstByte, compact);
                for (int i = 0; i <= count; i++) {
                    startOffsets[i] = data.getInt((firstStart + i) * 4) - firstByte;
                }
                finishChunkSlice(firstChunk, firstStart, count);
                return blocks.newDirectBytesRefVector(compact, startOffsets, count).asBlock();
            }
        }
        BytesRef scratch = new BytesRef();
        try (BytesRefBlock.Builder builder = blocks.newBytesRefBlockBuilder(count)) {
            int remaining = count;
            long cursor = first;
            while (remaining > 0) {
                Chunk chunk = advanceToChunk(cursor);
                int start = LanceInput.count(cursor - chunk.start, "mini-block row offset");
                ensureChunkLoaded("string", chunk);
                int take = Math.min(chunk.rows - start, remaining);
                try {
                    DecodedChunk current = cached;
                    if (current.data == null) {
                        for (int i = 0; i < take; i++) {
                            builder.appendNull();
                        }
                    } else {
                        ByteBuffer data = current.data;
                        long minOffset = (chunk.rows + 1L) * 4;
                        scratch.bytes = data.array();
                        int arrayOffset = data.arrayOffset();
                        for (int i = 0; i < take; i++) {
                            int row = start + i;
                            if (nullable && current.defs.getShort(row * 2) != 0) {
                                builder.appendNull();
                                continue;
                            }
                            int begin = data.getInt(row * 4);
                            int end = data.getInt((row + 1) * 4);
                            if (begin < minOffset || end < begin || end > data.limit()) {
                                throw new IOException("Invalid Lance UTF-8 mini-block offsets");
                            }
                            scratch.offset = arrayOffset + begin;
                            scratch.length = end - begin;
                            builder.appendBytesRef(scratch);
                        }
                    }
                } finally {
                    finishChunkSlice(chunk, start, take);
                }
                cursor += take;
                remaining -= take;
            }
            return builder.build();
        }
    }

    private Block readBooleanBlock(long first, int count, BlockFactory blocks) throws IOException {
        long preAdjusted = blocks.preAdjustBreakerForBoolean(count);
        boolean transferred = false;
        try {
            boolean[] valuesOut = new boolean[count];
            BitSet nulls = null;
            int out = 0;
            while (out < count) {
                Chunk chunk = advanceToChunk(first);
                int start = LanceInput.count(first - chunk.start, "mini-block row offset");
                ensureChunkLoaded("bool", chunk);
                int take = Math.min(chunk.rows - start, count - out);
                try {
                    DecodedChunk current = cached;
                    if (current.data == null) {
                        if (nulls == null) {
                            nulls = new BitSet(count);
                        }
                        nulls.set(out, out + take);
                    } else {
                        validateScalarSize("bool", current.data, chunk.rows);
                        for (int i = 0; i < take; i++) {
                            int row = start + i;
                            if (nullable && current.defs.getShort(row * 2) != 0) {
                                if (nulls == null) {
                                    nulls = new BitSet(count);
                                }
                                nulls.set(out + i);
                            } else {
                                valuesOut[out + i] = (current.data.get(row >>> 3) & (1 << (row & 7))) != 0;
                            }
                        }
                    }
                } finally {
                    finishChunkSlice(chunk, start, take);
                }
                out += take;
                first += take;
            }
            if (nulls != null && nulls.cardinality() == count) {
                blocks.adjustBreaker(-preAdjusted);
                transferred = true;
                return blocks.newConstantNullBlock(count);
            }
            Block block = nulls == null
                ? blocks.newBooleanArrayVector(valuesOut, count, preAdjusted).asBlock()
                : blocks.newBooleanArrayBlock(valuesOut, count, null, nulls, Block.MvOrdering.UNORDERED, preAdjusted);
            transferred = true;
            return block;
        } finally {
            if (transferred == false) {
                blocks.adjustBreaker(-preAdjusted);
            }
        }
    }

    private Block readIntBlock(long first, int count, BlockFactory blocks) throws IOException {
        long preAdjusted = blocks.preAdjustBreakerForInt(count);
        boolean transferred = false;
        try {
            int[] valuesOut = new int[count];
            BitSet nulls = null;
            int out = 0;
            boolean hasDict = layout.has(4);
            while (out < count) {
                Chunk chunk = advanceToChunk(first);
                int start = LanceInput.count(first - chunk.start, "mini-block row offset");
                ensureChunkLoaded("int32", chunk);
                int take = Math.min(chunk.rows - start, count - out);
                try {
                    DecodedChunk current = cached;
                    if (current.data == null) {
                        if (nulls == null) {
                            nulls = new BitSet(count);
                        }
                        nulls.set(out, out + take);
                    } else {
                        if (hasDict == false) {
                            validateScalarSize("int32", current.data, chunk.rows);
                        }
                        for (int i = 0; i < take; i++) {
                            int row = start + i;
                            if (nullable && current.defs.getShort(row * 2) != 0) {
                                if (nulls == null) {
                                    nulls = new BitSet(count);
                                }
                                nulls.set(out + i);
                            } else if (hasDict) {
                                int key = current.data.getInt(row * 4);
                                if (key < 0 || key >= dictionaryItems) {
                                    throw new IOException("Invalid Lance dictionary index [" + key + "]");
                                }
                                valuesOut[out + i] = fixedDictionary.getInt(key * 4);
                            } else {
                                valuesOut[out + i] = current.data.getInt(row * 4);
                            }
                        }
                    }
                } finally {
                    finishChunkSlice(chunk, start, take);
                }
                out += take;
                first += take;
            }
            if (nulls != null && nulls.cardinality() == count) {
                blocks.adjustBreaker(-preAdjusted);
                transferred = true;
                return blocks.newConstantNullBlock(count);
            }
            IntBlock block = buildIntBlock(valuesOut, nulls, count, preAdjusted, blocks);
            transferred = true;
            return block;
        } finally {
            if (transferred == false) {
                blocks.adjustBreaker(-preAdjusted);
            }
        }
    }

    private Block readLongBlock(long first, int count, BlockFactory blocks) throws IOException {
        long preAdjusted = blocks.preAdjustBreakerForLong(count);
        boolean transferred = false;
        try {
            long[] valuesOut = new long[count];
            BitSet nulls = null;
            int out = 0;
            boolean hasDict = layout.has(4);
            while (out < count) {
                Chunk chunk = advanceToChunk(first);
                int start = LanceInput.count(first - chunk.start, "mini-block row offset");
                ensureChunkLoaded("int64", chunk);
                int take = Math.min(chunk.rows - start, count - out);
                try {
                    DecodedChunk current = cached;
                    if (current.data == null) {
                        if (nulls == null) {
                            nulls = new BitSet(count);
                        }
                        nulls.set(out, out + take);
                    } else {
                        if (hasDict == false) {
                            validateScalarSize("int64", current.data, chunk.rows);
                        }
                        for (int i = 0; i < take; i++) {
                            int row = start + i;
                            if (nullable && current.defs.getShort(row * 2) != 0) {
                                if (nulls == null) {
                                    nulls = new BitSet(count);
                                }
                                nulls.set(out + i);
                            } else if (hasDict) {
                                int key = current.data.getInt(row * 4);
                                if (key < 0 || key >= dictionaryItems) {
                                    throw new IOException("Invalid Lance dictionary index [" + key + "]");
                                }
                                valuesOut[out + i] = fixedDictionary.getLong(key * 8);
                            } else {
                                valuesOut[out + i] = current.data.getLong(row * 8);
                            }
                        }
                    }
                } finally {
                    finishChunkSlice(chunk, start, take);
                }
                out += take;
                first += take;
            }
            if (nulls != null && nulls.cardinality() == count) {
                blocks.adjustBreaker(-preAdjusted);
                transferred = true;
                return blocks.newConstantNullBlock(count);
            }
            Block block = nulls == null
                ? blocks.newLongArrayVector(valuesOut, count, preAdjusted).asBlock()
                : blocks.newLongArrayBlock(valuesOut, count, null, nulls, Block.MvOrdering.UNORDERED, preAdjusted);
            transferred = true;
            return block;
        } finally {
            if (transferred == false) {
                blocks.adjustBreaker(-preAdjusted);
            }
        }
    }

    private Block readDoubleBlock(String type, long first, int count, BlockFactory blocks) throws IOException {
        long preAdjusted = blocks.preAdjustBreakerForDouble(count);
        boolean transferred = false;
        boolean isFloat = "float".equals(type);
        try {
            double[] valuesOut = new double[count];
            BitSet nulls = null;
            int out = 0;
            boolean hasDict = layout.has(4);
            while (out < count) {
                Chunk chunk = advanceToChunk(first);
                int start = LanceInput.count(first - chunk.start, "mini-block row offset");
                ensureChunkLoaded(type, chunk);
                int take = Math.min(chunk.rows - start, count - out);
                try {
                    DecodedChunk current = cached;
                    if (current.data == null) {
                        if (nulls == null) {
                            nulls = new BitSet(count);
                        }
                        nulls.set(out, out + take);
                    } else {
                        if (hasDict == false) {
                            validateScalarSize(type, current.data, chunk.rows);
                        }
                        for (int i = 0; i < take; i++) {
                            int row = start + i;
                            if (nullable && current.defs.getShort(row * 2) != 0) {
                                if (nulls == null) {
                                    nulls = new BitSet(count);
                                }
                                nulls.set(out + i);
                            } else if (hasDict) {
                                int key = current.data.getInt(row * 4);
                                if (key < 0 || key >= dictionaryItems) {
                                    throw new IOException("Invalid Lance dictionary index [" + key + "]");
                                }
                                valuesOut[out + i] = isFloat ? fixedDictionary.getFloat(key * 4) : fixedDictionary.getDouble(key * 8);
                            } else {
                                valuesOut[out + i] = isFloat ? current.data.getFloat(row * 4) : current.data.getDouble(row * 8);
                            }
                        }
                    }
                } finally {
                    finishChunkSlice(chunk, start, take);
                }
                out += take;
                first += take;
            }
            if (nulls != null && nulls.cardinality() == count) {
                blocks.adjustBreaker(-preAdjusted);
                transferred = true;
                return blocks.newConstantNullBlock(count);
            }
            Block block = nulls == null
                ? blocks.newDoubleArrayVector(valuesOut, count, preAdjusted).asBlock()
                : blocks.newDoubleArrayBlock(valuesOut, count, null, nulls, Block.MvOrdering.UNORDERED, preAdjusted);
            transferred = true;
            return block;
        } finally {
            if (transferred == false) {
                blocks.adjustBreaker(-preAdjusted);
            }
        }
    }

    private static IntBlock buildIntBlock(int[] values, @Nullable BitSet nulls, int count, long preAdjusted, BlockFactory blocks) {
        return nulls == null
            ? blocks.newIntArrayVector(values, count, preAdjusted).asBlock()
            : blocks.newIntArrayBlock(values, count, null, nulls, Block.MvOrdering.UNORDERED, preAdjusted);
    }

    private DecodedChunk decodeChunk(String type, int rows, ByteBuffer chunk) throws IOException {
        int header = 2 + (nullable ? 2 : 0);
        int headerSize = header + bufferCount * (large ? 4 : 2);
        if (headerSize > chunk.limit()) {
            throw new IOException("Truncated Lance mini-block header");
        }
        int levelCount = Short.toUnsignedInt(chunk.getShort(0));
        int defSize = nullable ? Short.toUnsignedInt(chunk.getShort(2)) : 0;
        if (nullable && levelCount != rows) {
            throw new IOException("Invalid Lance scalar definition levels");
        }
        int pos = aligned(headerSize);
        ByteBuffer defs = region(chunk, pos, defSize);
        pos += aligned(defSize);
        if (nullable) {
            defs = LanceBitPacking.decode(layout.message(2), defs, 16, rows);
        }
        ByteBuffer[] buffers = new ByteBuffer[bufferCount];
        for (int i = 0; i < bufferCount; i++) {
            long size = large ? Integer.toUnsignedLong(chunk.getInt(header + 4 * i)) : Short.toUnsignedInt(chunk.getShort(header + 2 * i));
            int len = LanceInput.count(size, "mini-block payload");
            buffers[i] = region(chunk, pos, len);
            pos += aligned(len);
        }
        if (pos != chunk.limit()) {
            throw new IOException("Lance mini-block payload does not match its header");
        }
        boolean allNull = nullable;
        for (int i = 0; nullable && i < rows; i++) {
            short level = defs.getShort(2 * i);
            if (level < 0 || level > 1) {
                throw new IOException("Invalid Lance scalar definition level");
            }
            if (level == 0) {
                allNull = false;
            }
        }
        if (allNull) {
            return new DecodedChunk(null, null);
        }
        if (buffers.length != 1) {
            throw new IOException("Unsupported multi-buffer Lance scalar encoding [" + values.variant("value") + "]");
        }
        ByteBuffer data = buffers[0];
        if (layout.has(4)) {
            ensureDictionaryLoaded(type);
            data = LanceBitPacking.decode(values, data, 32, rows);
        } else if ("string".equals(type)) {
            if (values.variant("value") != 2
                || values.message(2).has(2)
                || LanceBitPacking.flatBits(values.message(2).message(1)) != 32
                || data.limit() < (1L + rows) * 4
                || data.getInt(0) != (1L + rows) * 4
                || data.getInt(rows * 4) != data.limit()) {
                throw new IOException("Unsupported or invalid Lance variable-width mini-block");
            }
        } else {
            data = LanceBitPacking.decode(values, data, scalarBits(type), rows);
        }
        return compactIfSparse(nullable ? defs : null, data, chunk.hasArray() ? chunk.array() : null);
    }

    /** If only small slices remain pointing into a much larger raw I/O buffer, compact them so the parent byte[] can be collected. */
    private static DecodedChunk compactIfSparse(@Nullable ByteBuffer defs, ByteBuffer data, @Nullable byte[] rawArray) {
        if (rawArray == null) {
            return new DecodedChunk(defs, data);
        }
        boolean defsSharesRaw = defs != null && defs.hasArray() && defs.array() == rawArray;
        boolean dataSharesRaw = data != null && data.hasArray() && data.array() == rawArray;
        if ((defsSharesRaw || dataSharesRaw) == false) {
            return new DecodedChunk(defs, data);
        }
        long liveBytes = (defsSharesRaw ? defs.limit() : 0L) + (dataSharesRaw ? data.limit() : 0L);
        if (liveBytes * 2 >= rawArray.length) {
            return new DecodedChunk(defs, data);
        }
        return new DecodedChunk(defsSharesRaw ? copySlice(defs) : defs, dataSharesRaw ? copySlice(data) : data);
    }

    private static ByteBuffer copySlice(ByteBuffer slice) {
        byte[] copy = new byte[slice.limit()];
        slice.get(0, copy);
        return ByteBuffer.wrap(copy).order(ByteOrder.LITTLE_ENDIAN);
    }

    private void ensureDictionaryLoaded(String type) throws IOException {
        if (dictionary != null || fixedDictionary != null) {
            return;
        }
        int items = LanceInput.count(layout.number(5), "dictionary item count");
        long rawCharge = HeapFootprint.byteArrayBytes(dictionarySize);
        breaker.addEstimateBytesAndMaybeBreak(rawCharge, "<lance_dictionary_io>");
        long retained;
        try {
            ByteBuffer raw = input.bytes(dictionaryOffset, dictionarySize);
            if ("string".equals(type)) {
                LanceDictionary.Strings decoded = LanceDictionary.read(layout.message(4), raw, items, breaker);
                dictionary = decoded;
                dictionaryItems = items;
                retained = decoded.retainedBytes();
                dictionaryCharged = retained;
            } else {
                int bits = scalarBits(type);
                if (bits != 32 && bits != 64) {
                    throw new IOException("Unsupported Lance fixed-width dictionary type [" + type + "]");
                }
                LanceDictionary.Fixed decoded = LanceDictionary.readFixed(layout.message(4), raw, bits, items, breaker);
                fixedDictionary = decoded.values();
                dictionaryItems = items;
                retained = decoded.retainedBytes();
                dictionaryCharged = retained;
            }
        } finally {
            breaker.addWithoutBreaking(-rawCharge);
        }
        if (pageCacheBudget != null && retained > 0) {
            NodeByteBudget.Hold hold = pageCacheBudget.tryAdmit(retained);
            if (hold != null) {
                dictionaryHold = hold;
                transientDictionary = false;
            } else {
                transientDictionary = true;
                recordTransientFallback();
            }
        } else {
            transientDictionary = false;
        }
    }

    private void decode(String type, int rows, DecodedChunk chunk, int first, int count, LanceColumnSink sink) throws IOException {
        ByteBuffer data = chunk.data;
        if (data == null) {
            for (int i = 0; i < count; i++) {
                sink.appendNull();
            }
            return;
        }
        if (layout.has(4) == false && "string".equals(type) == false) {
            validateScalarSize(type, data, rows);
        }
        for (int i = 0; i < count; i++) {
            int row = first + i;
            if (nullable && chunk.defs.getShort(row * 2) != 0) {
                sink.appendNull();
                continue;
            }
            if (layout.has(4)) {
                int key = data.getInt(row * 4);
                if (key < 0 || key >= dictionaryItems) {
                    throw new IOException("Invalid Lance dictionary index [" + key + "]");
                }
                if (dictionary != null) {
                    if (sink.sharesTermArray()) {
                        sink.appendBytes(dictionary.sharedTerm(key));
                    } else {
                        sink.appendBytes(dictionary.bytes(), dictionary.offset(key), dictionary.length(key));
                    }
                } else {
                    appendScalar(type, fixedDictionary, key, sink);
                }
            } else if ("string".equals(type)) {
                int begin = data.getInt(row * 4);
                int end = data.getInt((row + 1) * 4);
                if (begin < (rows + 1L) * 4 || end < begin || end > data.limit()) {
                    throw new IOException("Invalid Lance UTF-8 mini-block offsets");
                }
                sink.appendBytes(data.array(), data.arrayOffset() + begin, end - begin);
            } else {
                appendScalar(type, data, row, sink);
            }
        }
    }

    private void recordTransientFallback() {
        if (transientFallbacks != null) {
            transientFallbacks.increment();
        }
    }

    private static long retainedChunkBytes(DecodedChunk chunk) {
        byte[] defsArray = chunk.defs == null || chunk.defs.hasArray() == false ? null : chunk.defs.array();
        byte[] dataArray = chunk.data == null || chunk.data.hasArray() == false ? null : chunk.data.array();
        long bytes = defsArray == null ? 0L : HeapFootprint.byteArrayBytes(defsArray.length);
        if (dataArray != null && dataArray != defsArray) {
            bytes += HeapFootprint.byteArrayBytes(dataArray.length);
        }
        return bytes;
    }

    private void releaseTransientState() {
        if (transientChunk) {
            releaseChunk();
        }
        if (transientDictionary) {
            releaseDictionary();
        }
    }

    private void releaseChunk() {
        cached = null;
        transientChunk = false;
        if (chunkHold != null) {
            NodeByteBudget.Hold hold = chunkHold;
            chunkHold = null;
            hold.close();
        }
        if (chunkCharged != 0) {
            long bytes = chunkCharged;
            chunkCharged = 0;
            breaker.addWithoutBreaking(-bytes);
        }
    }

    private void releaseDictionary() {
        dictionary = null;
        fixedDictionary = null;
        externalConstant = null;
        dictionaryItems = 0;
        transientDictionary = false;
        if (cachedDictVector != null) {
            BytesRefVector vec = cachedDictVector;
            cachedDictVector = null;
            Releasables.close(vec);
        }
        if (dictionaryHold != null) {
            NodeByteBudget.Hold hold = dictionaryHold;
            dictionaryHold = null;
            hold.close();
        }
        if (dictionaryCharged != 0) {
            long bytes = dictionaryCharged;
            dictionaryCharged = 0;
            breaker.addWithoutBreaking(-bytes);
        }
    }

    @Override
    public void close() {
        releaseChunk();
        releaseDictionary();
    }

    private static int scalarBits(String type) throws IOException {
        return switch (type) {
            case "bool" -> 1;
            case "int32", "float" -> 32;
            case "int64", "double" -> 64;
            default -> throw new IOException("Unsupported Lance fixed-width scalar [" + type + "]");
        };
    }

    private static void validateScalarSize(String type, ByteBuffer data, int rows) throws IOException {
        int bits = scalarBits(type);
        if (data.limit() != (bits * (long) rows + 7) / 8) {
            throw new IOException("Invalid fixed-width Lance scalar payload size");
        }
    }

    private static void appendScalar(String type, ByteBuffer data, int row, LanceColumnSink sink) throws IOException {
        switch (type) {
            case "bool" -> sink.appendBoolean((data.get(row >>> 3) & (1 << (row & 7))) != 0);
            case "int32" -> sink.appendInt(data.getInt(row * 4));
            case "int64" -> sink.appendLong(data.getLong(row * 8));
            case "float" -> sink.appendDouble(data.getFloat(row * 4));
            case "double" -> sink.appendDouble(data.getDouble(row * 8));
            default -> throw new IOException("Unsupported Lance scalar [" + type + "]");
        }
    }

    private static int aligned(int size) {
        return (size + 7) & ~7;
    }

    private static ByteBuffer region(ByteBuffer data, int start, int size) throws IOException {
        if (start < 0 || size < 0 || start > data.limit() - size) {
            throw new IOException("Invalid Lance mini-block buffer range");
        }
        return data.slice(start, size).order(ByteOrder.LITTLE_ENDIAN);
    }
}
