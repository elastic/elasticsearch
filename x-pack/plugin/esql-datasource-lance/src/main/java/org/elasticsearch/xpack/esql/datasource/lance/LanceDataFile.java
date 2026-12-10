/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** Range reader for the supported Lance column page layouts. */
final class LanceDataFile {
    static final int TAIL_PREFETCH_BYTES = 64 * 1024;

    private final LanceInput input;
    private final CircuitBreaker breaker;
    @Nullable
    private final NodeByteBudget pageCacheBudget;
    @Nullable
    private final LongAdder transientFallbacks;
    private final long length;
    private final long tailStart;
    private final ByteBuffer tail;
    private final long columnTable;
    private final long metadataStart;
    private final int columnCount;
    private final long rows;
    private final boolean structural;
    private final Map<Integer, String> physicalTypes = new HashMap<>();

    LanceDataFile(LanceInput input, int minor, long expectedRows) throws IOException {
        this(input, minor, expectedRows, NoopCircuitBreaker.INSTANCE, TAIL_PREFETCH_BYTES, null, null);
    }

    LanceDataFile(LanceInput input, int minor, long expectedRows, CircuitBreaker breaker) throws IOException {
        this(input, minor, expectedRows, breaker, TAIL_PREFETCH_BYTES, null, null);
    }

    LanceDataFile(LanceInput input, int minor, long expectedRows, CircuitBreaker breaker, int tailPrefetchBytes) throws IOException {
        this(input, minor, expectedRows, breaker, tailPrefetchBytes, null, null);
    }

    LanceDataFile(
        LanceInput input,
        int minor,
        long expectedRows,
        CircuitBreaker breaker,
        @Nullable NodeByteBudget pageCacheBudget,
        @Nullable LongAdder transientFallbacks
    ) throws IOException {
        this(input, minor, expectedRows, breaker, TAIL_PREFETCH_BYTES, pageCacheBudget, transientFallbacks);
    }

    LanceDataFile(
        LanceInput input,
        int minor,
        long expectedRows,
        CircuitBreaker breaker,
        int tailPrefetchBytes,
        @Nullable NodeByteBudget pageCacheBudget,
        @Nullable LongAdder transientFallbacks
    ) throws IOException {
        if (tailPrefetchBytes < 40) {
            throw new IllegalArgumentException("tailPrefetchBytes must be >= 40");
        }
        this.input = input;
        this.breaker = breaker;
        this.pageCacheBudget = pageCacheBudget;
        this.transientFallbacks = transientFallbacks;
        this.length = input.length();
        if (length < 40) {
            throw new IOException("Invalid Lance data file size");
        }
        int tailSize = (int) Math.min(length, tailPrefetchBytes);
        this.tailStart = length - tailSize;
        this.tail = input.bytes(tailStart, tailSize);
        ByteBuffer footer = tailBytes(length - 40, 40);
        LanceInput.magic(footer);
        structural = minor != 0;
        if (footer.getShort(32) != (structural ? 2 : 0) || footer.getShort(34) != (structural ? minor : 3)) {
            throw new IOException("Lance fragment storage version differs from its manifest");
        }
        metadataStart = footer.getLong();
        columnTable = footer.getLong();
        long globalTable = footer.getLong();
        int globalCount = footer.getInt();
        columnCount = footer.getInt();
        if (metadataStart < 0
            || columnCount < 0
            || globalCount < 1
            || columnTable < metadataStart
            || globalTable > length - 40
            || columnCount * 16L != globalTable - columnTable
            || globalCount * 16L != length - 40 - globalTable) {
            throw new IOException("Invalid Lance footer offset tables");
        }
        LanceProto descriptor = metadata(globalTable, 0, columnTable);
        for (LanceProto field : descriptor.message(1).messages(1)) {
            int id = LanceInput.count(field.number(3), "data-file field ID");
            if (physicalTypes.put(id, field.string(5)) != null) {
                throw new IOException("Duplicate field in Lance data-file schema");
            }
        }
        rows = descriptor.number(2);
        if (rows < 0 || rows != expectedRows) {
            throw new IOException("Lance fragment row count differs from its manifest");
        }
    }

    private ByteBuffer tailBytes(long offset, int size) throws IOException {
        if (offset >= tailStart && size >= 0 && offset <= tailStart + tail.limit() - size) {
            return tail.slice(Math.toIntExact(offset - tailStart), size).order(ByteOrder.LITTLE_ENDIAN);
        }
        return input.bytes(offset, size);
    }

    private LanceProto metadata(long entry, long lower, long upper) throws IOException {
        if (entry < 0 || entry > length - 16) {
            throw new IOException("Invalid Lance metadata pointer");
        }
        ByteBuffer pointer = tailBytes(entry, 16);
        long offset = pointer.getLong();
        int size = LanceInput.count(pointer.getLong(), "metadata size");
        if (offset < lower || offset > upper - size || size > 16 * 1024 * 1024) {
            throw new IOException("Invalid Lance metadata range");
        }
        return LanceProto.parse(tailBytes(offset, size));
    }

    Column column(int index, int fieldId, String type) throws IOException {
        if (type.equals(physicalTypes.get(fieldId)) == false) {
            throw new IOException("Lance field type differs between manifest and fragment for field ID [" + fieldId + "]");
        }
        if (index < 0 || index >= columnCount) {
            throw new IOException("Invalid Lance physical column [" + index + "]");
        }
        LanceProto meta = metadata(columnTable + index * 16L, metadataStart, columnTable);
        if (meta.message(1).encoding("lance.encodings.ColumnEncoding").variant("column") != 1) {
            throw new IOException("Unsupported Lance column encoding");
        }
        var pages = new ArrayList<ColumnPage>();
        long written = 0;
        for (LanceProto page : meta.messages(2)) {
            long n = page.number(3);
            if (n <= 0 || n > rows - written || (page.has(5) && page.number(5) != written)) {
                throw new IOException("Invalid Lance column page length or priority");
            }
            List<Long> offsets = page.numbers(1);
            List<Long> sizes = page.numbers(2);
            if (sizes.size() != offsets.size()) {
                throw new IOException("Mismatched Lance page buffer offsets and lengths");
            }
            for (int i = 0; i < sizes.size(); i++) {
                if (sizes.get(i) < 0 || offsets.get(i) < 0 || offsets.get(i) > metadataStart - sizes.get(i)) {
                    throw new IOException("Invalid Lance data buffer extent");
                }
            }
            var encoding = page.message(4).encoding(structural ? "lance.encodings21.PageLayout" : "lance.encodings.ArrayEncoding");
            pages.add(
                new ColumnPage(
                    input,
                    this::tailBytes,
                    structural,
                    breaker,
                    pageCacheBudget,
                    transientFallbacks,
                    written,
                    n,
                    offsets,
                    sizes,
                    encoding
                )
            );
            written += n;
        }
        if (written != rows) {
            throw new IOException("Incomplete Lance column");
        }
        return new Column(type, pages);
    }

    /** Columns advance only forwards and independently because page boundaries can differ across columns. */
    static final class Column implements Closeable {
        private final String type;
        private final List<ColumnPage> pages;
        private int currentPage;

        Column(String type, List<ColumnPage> pages) {
            this.type = type;
            this.pages = pages;
        }

        Object[] read(long first, int count) throws IOException {
            Object[] values = new Object[count];
            read(first, count, LanceColumnSink.objects(values));
            return values;
        }

        void read(long first, int count, LanceColumnSink sink) throws IOException {
            int out = 0;
            while (out < count) {
                advancePastConsumed(first);
                if (currentPage >= pages.size()) {
                    throw new IOException("Read past Lance column end");
                }
                ColumnPage page = pages.get(currentPage);
                int take = (int) Math.min(count - out, page.end() - first);
                page.decode(type, first - page.start, take, sink);
                out += take;
                first += take;
                if (first == page.end()) {
                    evictCurrentPage();
                }
            }
        }

        Block readBlock(long first, int count, BlockFactory blocks) throws IOException {
            if (count == 0) {
                return blocks.newConstantNullBlock(0);
            }
            advancePastConsumed(first);
            if (currentPage >= pages.size()) {
                throw new IOException("Read past Lance column end");
            }
            ColumnPage page = pages.get(currentPage);
            if (first + count <= page.end()) {
                if (page.structuralPage != null) {
                    Block block = page.structuralPage.readBlock(type, first - page.start, count, blocks);
                    if (first + count == page.end()) {
                        evictCurrentPage();
                    }
                    return block;
                }
                if (page.isAllNull20()) {
                    if (first + count == page.end()) {
                        evictCurrentPage();
                    }
                    return blocks.newConstantNullBlock(count);
                }
            }
            ElementType element = elementType(type);
            try (Block.Builder builder = element.newBlockBuilder(count, blocks)) {
                read(first, count, blockSink(element, builder));
                return builder.build();
            }
        }

        private void advancePastConsumed(long first) {
            while (currentPage < pages.size() && first >= pages.get(currentPage).end()) {
                // Drop decoded dictionaries and mini-blocks (and release breaker/budget bytes) as soon as their page is consumed.
                evictCurrentPage();
            }
        }

        private void evictCurrentPage() {
            ColumnPage finished = pages.set(currentPage++, null);
            if (finished != null) {
                finished.close();
            }
        }

        @Override
        public void close() {
            for (int i = currentPage; i < pages.size(); i++) {
                ColumnPage page = pages.set(i, null);
                if (page != null) {
                    page.close();
                }
            }
            currentPage = pages.size();
        }
    }

    static ElementType elementType(String type) {
        return switch (type) {
            case "bool" -> ElementType.BOOLEAN;
            case "int32" -> ElementType.INT;
            case "int64" -> ElementType.LONG;
            case "float", "double" -> ElementType.DOUBLE;
            case "string" -> ElementType.BYTES_REF;
            default -> throw new IllegalArgumentException("Unsupported Lance scalar [" + type + "]");
        };
    }

    static LanceColumnSink blockSink(ElementType element, Block.Builder builder) {
        return switch (element) {
            case BOOLEAN -> new LanceColumnSink() {
                private final BooleanBlock.Builder target = (BooleanBlock.Builder) builder;

                @Override
                public void appendNull() {
                    target.appendNull();
                }

                @Override
                public void appendBoolean(boolean value) {
                    target.appendBoolean(value);
                }
            };
            case INT -> new LanceColumnSink() {
                private final IntBlock.Builder target = (IntBlock.Builder) builder;

                @Override
                public void appendNull() {
                    target.appendNull();
                }

                @Override
                public void appendInt(int value) {
                    target.appendInt(value);
                }
            };
            case LONG -> new LanceColumnSink() {
                private final LongBlock.Builder target = (LongBlock.Builder) builder;

                @Override
                public void appendNull() {
                    target.appendNull();
                }

                @Override
                public void appendLong(long value) {
                    target.appendLong(value);
                }
            };
            case DOUBLE -> new LanceColumnSink() {
                private final DoubleBlock.Builder target = (DoubleBlock.Builder) builder;

                @Override
                public void appendNull() {
                    target.appendNull();
                }

                @Override
                public void appendDouble(double value) {
                    target.appendDouble(value);
                }
            };
            case BYTES_REF -> new LanceColumnSink() {
                private final BytesRefBlock.Builder target = (BytesRefBlock.Builder) builder;
                private final BytesRef scratch = new BytesRef();

                @Override
                public void appendNull() {
                    target.appendNull();
                }

                @Override
                public void appendBytes(byte[] bytes, int offset, int length) {
                    scratch.bytes = bytes;
                    scratch.offset = offset;
                    scratch.length = length;
                    target.appendBytesRef(scratch);
                }
            };
            default -> throw new IllegalArgumentException("Unsupported Lance element [" + element + "]");
        };
    }

    private static final class ColumnPage implements Closeable {
        private final LanceInput input;
        private final long start;
        private final long length;
        private final List<Long> offsets;
        private final List<Long> sizes;
        private final LanceProto encoding;
        private final LanceStructuralPage structuralPage;

        ColumnPage(
            LanceInput input,
            LanceStructuralPage.SliceReader initReader,
            boolean structural,
            CircuitBreaker breaker,
            @Nullable NodeByteBudget pageCacheBudget,
            @Nullable LongAdder transientFallbacks,
            long start,
            long length,
            List<Long> offsets,
            List<Long> sizes,
            LanceProto encoding
        ) throws IOException {
            this.input = input;
            this.start = start;
            this.length = length;
            this.offsets = offsets;
            this.sizes = sizes;
            this.encoding = encoding;
            this.structuralPage = structural
                ? new LanceStructuralPage(input, initReader, length, offsets, sizes, encoding, breaker, pageCacheBudget, transientFallbacks)
                : null;
        }

        long end() {
            return start + length;
        }

        boolean isAllNull20() throws IOException {
            return structuralPage == null && encoding.variant("array") == 2 && encoding.message(2).variant("nullability") == 3;
        }

        @Override
        public void close() {
            if (structuralPage != null) {
                structuralPage.close();
            }
        }

        private record FlatBuffer(int index, int bits) {}

        private FlatBuffer flat(LanceProto array) throws IOException {
            if (array.variant("array") == 2) {
                LanceProto nullable = array.message(2);
                if (nullable.variant("nullability") == 1) {
                    array = nullable.message(1).message(1);
                }
            }
            if (array.variant("array") != 1) {
                throw new IOException("Unsupported Lance array encoding [" + array.variant("array") + "]");
            }
            LanceProto flat = array.message(1);
            LanceProto buffer = flat.message(2);
            if (flat.has(3) || buffer.number(2) != 0) {
                throw new IOException("Unsupported compressed or non-page Lance buffer");
            }
            int index = LanceInput.count(buffer.number(1), "buffer index");
            if (index >= offsets.size()) {
                throw new IOException("Invalid Lance buffer index");
            }
            return new FlatBuffer(index, LanceInput.count(flat.number(1), "bits per value"));
        }

        private ByteBuffer slice(FlatBuffer buffer, long offset, long size) throws IOException {
            if (offset < 0 || size < 0 || offset > sizes.get(buffer.index) - size) {
                throw new IOException("Lance value lies outside its buffer");
            }
            return input.bytes(offsets.get(buffer.index) + offset, LanceInput.count(size, "value range"));
        }

        private ByteBuffer bits(FlatBuffer buffer, long first, int count) throws IOException {
            if (buffer.bits != 1) {
                throw new IOException("Invalid Lance bitmap width");
            }
            return slice(buffer, first >>> 3, ((first & 7) + count + 7L) >>> 3);
        }

        private static boolean bit(ByteBuffer data, long first, int index) {
            int bit = (int) (first & 7) + index;
            return (data.get(bit >>> 3) & (1 << (bit & 7))) != 0;
        }

        void decode(String type, long first, int count, LanceColumnSink sink) throws IOException {
            if (structuralPage != null) {
                structuralPage.read(type, first, count, sink);
                return;
            }
            LanceProto values = encoding;
            ByteBuffer valid = null;
            if (encoding.variant("array") == 2) {
                LanceProto nullable = encoding.message(2);
                switch (nullable.variant("nullability")) {
                    case 1 -> values = nullable.message(1).message(1);
                    case 2 -> {
                        LanceProto some = nullable.message(2);
                        valid = bits(flat(some.message(1)), first, count);
                        values = some.message(2);
                    }
                    case 3 -> {
                        for (int i = 0; i < count; i++) {
                            sink.appendNull();
                        }
                        return;
                    }
                    default -> throw new IOException("Unsupported Lance nullability");
                }
            }
            if ("string".equals(type)) {
                binary(values, valid, first, count, sink);
            } else {
                FlatBuffer buffer = flat(values);
                int expected = switch (type) {
                    case "bool" -> 1;
                    case "int32", "float" -> 32;
                    case "int64", "double" -> 64;
                    default -> throw new IOException("Unsupported Lance scalar [" + type + "]");
                };
                if (expected != buffer.bits) {
                    throw new IOException("Lance physical bit width differs from logical type [" + type + "]");
                }
                ByteBuffer data = expected == 1 ? bits(buffer, first, count) : fixed(buffer, first, count);
                for (int i = 0; i < count; i++) {
                    boolean isNull = valid != null && bit(valid, first, i) == false;
                    switch (type) {
                        case "bool" -> {
                            boolean v = bit(data, first, i);
                            if (isNull) {
                                sink.appendNull();
                            } else {
                                sink.appendBoolean(v);
                            }
                        }
                        case "int32" -> {
                            int v = data.getInt();
                            if (isNull) {
                                sink.appendNull();
                            } else {
                                sink.appendInt(v);
                            }
                        }
                        case "int64" -> {
                            long v = data.getLong();
                            if (isNull) {
                                sink.appendNull();
                            } else {
                                sink.appendLong(v);
                            }
                        }
                        case "float" -> {
                            double v = data.getFloat();
                            if (isNull) {
                                sink.appendNull();
                            } else {
                                sink.appendDouble(v);
                            }
                        }
                        case "double" -> {
                            double v = data.getDouble();
                            if (isNull) {
                                sink.appendNull();
                            } else {
                                sink.appendDouble(v);
                            }
                        }
                        default -> throw new IOException("Unsupported Lance scalar [" + type + "]");
                    }
                }
            }
        }

        private ByteBuffer fixed(FlatBuffer buffer, long first, int count) throws IOException {
            int width = buffer.bits / 8;
            if (first < 0 || first > sizes.get(buffer.index) / width) {
                throw new IOException("Invalid Lance fixed-width offset");
            }
            return slice(buffer, first * width, (long) count * width);
        }

        private void binary(LanceProto values, ByteBuffer valid, long first, int count, LanceColumnSink sink) throws IOException {
            if (values.variant("string") != 6) {
                throw new IOException("Unsupported Lance string encoding [" + values.variant("string") + "]");
            }
            LanceProto binary = values.message(6);
            long adjustment = binary.number(3);
            FlatBuffer indices = flat(binary.message(1));
            FlatBuffer bytes = flat(binary.message(2));
            if ((indices.bits != 64 && indices.bits != 32) || bytes.bits != 8 || adjustment <= 0) {
                throw new IOException("Invalid Lance string buffer layout");
            }
            ByteBuffer index = fixed(indices, first == 0 ? 0 : first - 1, count + (first == 0 ? 0 : 1));
            long previous = first == 0 ? 0 : unadjust(offset(index, indices.bits), adjustment);
            long base = previous;
            int[] lengths = new int[count];
            for (int i = 0; i < count; i++) {
                long raw = offset(index, indices.bits);
                long end = unadjust(raw, adjustment);
                if (end < previous || (raw >= adjustment && previous != end)) {
                    throw new IOException("Invalid Lance string offsets");
                }
                lengths[i] = raw >= adjustment ? -1 : LanceInput.count(end - previous, "string length");
                previous = end;
            }
            ByteBuffer data = slice(bytes, base, previous - base);
            for (int i = 0; i < count; i++) {
                int len = lengths[i];
                if (len < 0) {
                    sink.appendNull();
                } else {
                    int pos = data.position();
                    data.position(pos + len);
                    if (valid != null && bit(valid, first, i) == false) {
                        sink.appendNull();
                    } else {
                        sink.appendBytes(data.array(), data.arrayOffset() + pos, len);
                    }
                }
            }
        }

        private static long offset(ByteBuffer index, int bits) {
            return bits == 64 ? index.getLong() : Integer.toUnsignedLong(index.getInt());
        }

        private static long unadjust(long raw, long adjustment) throws IOException {
            if (raw < 0) {
                throw new IOException("Invalid Lance string offset");
            }
            return raw >= adjustment ? raw - adjustment : raw;
        }
    }
}
