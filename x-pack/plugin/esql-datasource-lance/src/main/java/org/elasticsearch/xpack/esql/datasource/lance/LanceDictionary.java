/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import net.jpountz.lz4.LZ4Exception;

import org.elasticsearch.lz4.ESLZ4Decompressor;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** Reads a page's shared UTF-8 dictionary; nullness is carried by the row's definition level. */
final class LanceDictionary {
    private LanceDictionary() {}

    static byte[][] read(LanceProto encoding, ByteBuffer data, int items) throws IOException {
        if (encoding.variant("dictionary") == 10) {
            LanceProto general = encoding.message(10);
            if (general.message(1).number(1) != 1) {
                throw new IOException("Unsupported Lance dictionary buffer compression");
            }
            data = decompress(data);
            encoding = general.message(3);
        }
        if (encoding.variant("dictionary") != 2
            || encoding.message(2).has(2)
            || LanceBitPacking.flatBits(encoding.message(2).message(1)) != 32) {
            throw new IOException("Unsupported Lance string dictionary encoding");
        }
        // A dictionary uses the block variable-width framing, not the mini-block framing:
        // [32, bytes-start, offsets[items + 1], UTF-8 bytes]. Offsets are relative to bytes-start.
        long expectedStart = (items + 3L) * 4;
        if (items <= 0
            || expectedStart > data.limit()
            || data.getInt(0) != 32
            || data.getInt(4) != expectedStart
            || data.getInt(8) != 0
            || data.getInt(8 + items * 4) != data.limit() - expectedStart) {
            throw new IOException("Invalid Lance dictionary header or offsets");
        }
        byte[][] result = new byte[items][];
        for (int i = 0; i < items; i++) {
            int begin = data.getInt(8 + i * 4);
            int end = data.getInt(12 + i * 4);
            if (begin < 0 || end < begin || end > data.limit() - expectedStart) {
                throw new IOException("Invalid Lance dictionary string offsets");
            }
            result[i] = new byte[end - begin];
            data.get((int) expectedStart + begin, result[i]);
        }
        return result;
    }

    private static ByteBuffer decompress(ByteBuffer data) throws IOException {
        if (data.limit() < 4) {
            throw new IOException("Truncated Lance LZ4 dictionary header");
        }
        int size = data.getInt(0);
        if (size < 0 || size > 16 * 1024 * 1024 || size > (data.limit() - 4L) * 255) {
            throw new IOException("Invalid or oversized Lance LZ4 dictionary");
        }
        ByteBuffer decoded = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        try {
            int consumed = ESLZ4Decompressor.INSTANCE.decompress(data, 4, decoded, 0, size);
            if (consumed != data.limit() - 4) {
                throw new IOException("Invalid Lance LZ4 dictionary payload size");
            }
        } catch (LZ4Exception | IndexOutOfBoundsException e) {
            throw new IOException("Invalid Lance LZ4 dictionary payload", e);
        }
        return decoded;
    }
}
