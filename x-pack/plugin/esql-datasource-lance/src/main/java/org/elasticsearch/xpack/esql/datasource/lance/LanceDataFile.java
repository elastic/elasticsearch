/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Range reader for the supported Lance column page layouts. */
final class LanceDataFile {
    private final LanceInput input;
    private final long columnTable;
    private final long metadataStart;
    private final int columnCount;
    private final long rows;
    private final boolean structural;
    private final Map<Integer, String> physicalTypes = new HashMap<>();

    LanceDataFile(LanceInput input, int minor, long expectedRows) throws IOException {
        this.input = input;
        long length = input.length();
        ByteBuffer footer = input.bytes(length - 40, 40);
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

    private LanceProto metadata(long entry, long lower, long upper) throws IOException {
        ByteBuffer pointer = input.bytes(entry, 16);
        long offset = pointer.getLong();
        int size = LanceInput.count(pointer.getLong(), "metadata size");
        if (offset < lower || offset > upper - size) {
            throw new IOException("Invalid Lance metadata range");
        }
        return LanceProto.parse(input.bytes(offset, size));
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
            pages.add(new ColumnPage(written, n, offsets, sizes, encoding));
            written += n;
        }
        if (written != rows) {
            throw new IOException("Incomplete Lance column");
        }
        return new Column(type, pages);
    }

    /** Columns advance only forwards and independently because page boundaries can differ across columns. */
    final class Column {
        private final String type;
        private final List<ColumnPage> pages;
        private int currentPage;

        Column(String type, List<ColumnPage> pages) {
            this.type = type;
            this.pages = pages;
        }

        Object[] read(long first, int count) throws IOException {
            Object[] values = new Object[count];
            int out = 0;
            while (out < count) {
                while (currentPage < pages.size() && first >= pages.get(currentPage).end()) {
                    // Drop decoded dictionaries and mini-blocks as soon as their page is consumed.
                    pages.set(currentPage++, null);
                }
                if (currentPage >= pages.size()) {
                    throw new IOException("Read past Lance column end");
                }
                ColumnPage page = pages.get(currentPage);
                int take = (int) Math.min(count - out, page.end() - first);
                page.decode(type, first - page.start, take, values, out);
                out += take;
                first += take;
            }
            return values;
        }
    }

    private final class ColumnPage {
        private final long start;
        private final long length;
        private final List<Long> offsets;
        private final List<Long> sizes;
        private final LanceProto encoding;
        private final LanceStructuralPage structuralPage;

        ColumnPage(long start, long length, List<Long> offsets, List<Long> sizes, LanceProto encoding) throws IOException {
            this.start = start;
            this.length = length;
            this.offsets = offsets;
            this.sizes = sizes;
            this.encoding = encoding;
            structuralPage = structural ? new LanceStructuralPage(input, length, offsets, sizes, encoding) : null;
        }

        long end() {
            return start + length;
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

        private boolean bit(ByteBuffer data, long first, int index) {
            int bit = (int) (first & 7) + index;
            return (data.get(bit >>> 3) & (1 << (bit & 7))) != 0;
        }

        void decode(String type, long first, int count, Object[] out, int dest) throws IOException {
            if (structuralPage != null) {
                structuralPage.read(type, first, count, out, dest);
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
                        return;
                    }
                    default -> throw new IOException("Unsupported Lance nullability");
                }
            }
            if ("string".equals(type)) {
                binary(values, first, count, out, dest);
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
                    out[dest + i] = switch (type) {
                        case "bool" -> bit(data, first, i);
                        case "int32" -> data.getInt();
                        case "int64" -> data.getLong();
                        case "float" -> (double) data.getFloat();
                        case "double" -> data.getDouble();
                        default -> throw new IOException("Unsupported Lance scalar [" + type + "]");
                    };
                }
            }
            if (valid != null) {
                for (int i = 0; i < count; i++) {
                    if (bit(valid, first, i) == false) {
                        out[dest + i] = null;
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

        private void binary(LanceProto values, long first, int count, Object[] out, int dest) throws IOException {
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
                if (lengths[i] >= 0) {
                    byte[] value = new byte[lengths[i]];
                    data.get(value);
                    out[dest + i] = value;
                }
            }
        }

        private long offset(ByteBuffer index, int bits) {
            return bits == 64 ? index.getLong() : Integer.toUnsignedLong(index.getInt());
        }

        private long unadjust(long raw, long adjustment) throws IOException {
            if (raw < 0) {
                throw new IOException("Invalid Lance string offset");
            }
            return raw >= adjustment ? raw - adjustment : raw;
        }
    }
}
