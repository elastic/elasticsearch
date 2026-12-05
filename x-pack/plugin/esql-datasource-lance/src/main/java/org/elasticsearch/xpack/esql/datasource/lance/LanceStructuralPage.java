/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;

/** Flat scalar leaves of the structural (2.1/2.2) layout. Repetition and definition levels belong to the chunk. */
final class LanceStructuralPage {
    private record Chunk(long start, int rows, long offset, int size) {}

    private record DecodedChunk(ByteBuffer defs, ByteBuffer data) {}

    private final LanceInput input;
    private final LanceProto layout;
    private final LanceProto values;
    private final Chunk[] chunks;
    private final boolean large;
    private final boolean nullable;
    private final int bufferCount;
    private final long dictionaryOffset;
    private final int dictionarySize;
    private byte[][] dictionary;
    private int index;
    private DecodedChunk cached;

    LanceStructuralPage(LanceInput input, long rows, List<Long> offsets, List<Long> sizes, LanceProto page) throws IOException {
        this.input = input;
        int kind = page.variant("page layout");
        if (kind == 2) {
            layout = page.message(2);
            var layers = layout.numbers(5);
            if (offsets.isEmpty() == false
                || layout.has(7)
                || layout.has(8)
                || (layers.equals(List.of(1L)) || layers.equals(List.of(3L))) == false) {
                throw new IOException("Unsupported Lance constant page with levels or external values");
            }
            nullable = layers.equals(List.of(3L));
            if (layout.has(6) == false && nullable == false) {
                throw new IOException("Missing value in non-null Lance constant page");
            }
            values = null;
            chunks = null;
            bufferCount = 0;
            large = false;
            dictionaryOffset = 0;
            dictionarySize = 0;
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
        ByteBuffer table = input.bytes(offsets.getFirst(), tableSize);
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

    void read(String type, long first, int count, Object[] out, int dest) throws IOException {
        if (chunks == null) {
            if (layout.has(6)) {
                ByteBuffer value = layout.bytes(6).asReadOnlyByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
                Object constant = scalar(type, value, 0, 1);
                Arrays.fill(out, dest, dest + count, constant);
            }
            return;
        }
        while (count > 0) {
            Chunk chunk = chunks[index];
            int start = LanceInput.count(first - chunk.start, "mini-block row offset");
            if (start >= chunk.rows) {
                index++;
                cached = null;
                continue;
            }
            if (cached == null) {
                cached = decodeChunk(type, chunk.rows, input.bytes(chunk.offset, chunk.size));
            }
            int take = Math.min(chunk.rows - start, count);
            decode(type, chunk.rows, cached, start, take, out, dest);
            first += take;
            dest += take;
            count -= take;
        }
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
            return new DecodedChunk(defs, null);
        }
        if (buffers.length != 1) {
            throw new IOException("Unsupported multi-buffer Lance scalar encoding [" + values.variant("value") + "]");
        }
        ByteBuffer data = buffers[0];
        if (layout.has(4)) {
            if ("string".equals(type) == false) {
                throw new IOException("Unsupported non-string Lance dictionary");
            }
            if (dictionary == null) {
                dictionary = LanceDictionary.read(
                    layout.message(4),
                    input.bytes(dictionaryOffset, dictionarySize),
                    LanceInput.count(layout.number(5), "dictionary item count")
                );
            }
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
        return new DecodedChunk(defs, data);
    }

    private void decode(String type, int rows, DecodedChunk chunk, int first, int count, Object[] out, int dest) throws IOException {
        ByteBuffer data = chunk.data;
        if (data == null) {
            return;
        }
        for (int i = 0; i < count; i++) {
            int row = first + i;
            if (nullable && chunk.defs.getShort(row * 2) != 0) {
                continue;
            }
            if (layout.has(4)) {
                int key = data.getInt(row * 4);
                if (key < 0 || key >= dictionary.length) {
                    throw new IOException("Invalid Lance dictionary index [" + key + "]");
                }
                out[dest + i] = dictionary[key];
            } else if ("string".equals(type)) {
                int begin = data.getInt(row * 4);
                int end = data.getInt((row + 1) * 4);
                if (begin < (rows + 1L) * 4 || end < begin || end > data.limit()) {
                    throw new IOException("Invalid Lance UTF-8 mini-block offsets");
                }
                byte[] result = new byte[end - begin];
                data.get(begin, result);
                out[dest + i] = result;
            } else {
                out[dest + i] = scalar(type, data, row, rows);
            }
        }
    }

    private static int scalarBits(String type) throws IOException {
        return switch (type) {
            case "bool" -> 1;
            case "int32", "float" -> 32;
            case "int64", "double" -> 64;
            default -> throw new IOException("Unsupported Lance fixed-width scalar [" + type + "]");
        };
    }

    private static Object scalar(String type, ByteBuffer data, int row, int rows) throws IOException {
        int bits = scalarBits(type);
        if (data.limit() != (bits * (long) rows + 7) / 8) {
            throw new IOException("Invalid fixed-width Lance scalar payload size");
        }
        return switch (type) {
            case "bool" -> (data.get(row >>> 3) & (1 << (row & 7))) != 0;
            case "int32" -> data.getInt(row * 4);
            case "int64" -> data.getLong(row * 8);
            case "float" -> (double) data.getFloat(row * 4);
            case "double" -> data.getDouble(row * 8);
            default -> throw new IOException("Unsupported Lance scalar [" + type + "]");
        };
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
