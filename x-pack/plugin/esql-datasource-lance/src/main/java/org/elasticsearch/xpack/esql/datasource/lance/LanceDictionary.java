/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import net.jpountz.lz4.LZ4Exception;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.lz4.ESLZ4Decompressor;
import org.elasticsearch.xpack.esql.datasources.spi.HeapFootprint;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Reads a page's shared scalar dictionary (UTF-8 strings or 32/64-bit fixed-width values); nullness comes from definition levels.
 * String dictionaries wrap the contiguous UTF-8 byte arena in-place so {@code DirectBytesRefVector} and {@code OrdinalBytesRefBlock}
 * borrow dictionary terms with zero per-term or per-batch byte copies.
 */
final class LanceDictionary {
    static final class Strings {
        private final byte[] bytes;
        private final int[] startOffsets;
        private final int items;
        private final long retainedBytes;
        private byte[][] sharedTerms;

        Strings(byte[] bytes, int[] startOffsets, int items, long retainedBytes) {
            this.bytes = bytes;
            this.startOffsets = startOffsets;
            this.items = items;
            this.retainedBytes = retainedBytes;
        }

        byte[] bytes() {
            return bytes;
        }

        int[] startOffsets() {
            return startOffsets;
        }

        int items() {
            return items;
        }

        long retainedBytes() {
            return retainedBytes;
        }

        int offset(int key) {
            return startOffsets[key];
        }

        int length(int key) {
            return startOffsets[key + 1] - startOffsets[key];
        }

        byte[] sharedTerm(int key) {
            if (sharedTerms == null) {
                sharedTerms = new byte[items][];
            }
            byte[] term = sharedTerms[key];
            if (term == null) {
                term = Arrays.copyOfRange(bytes, startOffsets[key], startOffsets[key + 1]);
                sharedTerms[key] = term;
            }
            return term;
        }

        byte[][] materializeCopies() {
            byte[][] copies = new byte[items][];
            for (int i = 0; i < items; i++) {
                copies[i] = Arrays.copyOfRange(bytes, startOffsets[i], startOffsets[i + 1]);
            }
            return copies;
        }
    }

    record Fixed(ByteBuffer values, long retainedBytes) {}

    private LanceDictionary() {}

    static byte[][] read(LanceProto encoding, ByteBuffer data, int items) throws IOException {
        return read(encoding, data, items, NoopCircuitBreaker.INSTANCE).materializeCopies();
    }

    static Strings read(LanceProto encoding, ByteBuffer data, int items, CircuitBreaker breaker) throws IOException {
        long bufferCharge = 0;
        long offsetsCharge = 0;
        boolean bufferOwnedByResult = false;
        boolean success = false;
        try {
            if (encoding.variant("dictionary") == 10) {
                LanceProto general = encoding.message(10);
                if (general.message(1).number(1) != 1) {
                    throw new IOException("Unsupported Lance dictionary buffer compression");
                }
                int uncompressed = uncompressedLz4Size(data);
                bufferCharge = HeapFootprint.byteArrayBytes(uncompressed);
                breaker.addEstimateBytesAndMaybeBreak(bufferCharge, "<lance_dictionary_lz4>");
                data = decompress(data, uncompressed);
                encoding = general.message(3);
            }
            if (encoding.variant("dictionary") != 2
                || encoding.message(2).has(2)
                || LanceBitPacking.flatBits(encoding.message(2).message(1)) != 32) {
                throw new IOException("Unsupported Lance string dictionary encoding");
            }
            // Block variable-width framing: [32, bytes-start, offsets[items + 1], UTF-8 bytes]. Offsets are relative to bytes-start.
            long expectedStart = (items + 3L) * 4;
            if (items <= 0
                || expectedStart > data.limit()
                || data.getInt(0) != 32
                || data.getInt(4) != expectedStart
                || data.getInt(8) != 0
                || data.getInt(8 + items * 4) != data.limit() - expectedStart) {
                throw new IOException("Invalid Lance dictionary header or offsets");
            }
            int utf8Bytes = Math.toIntExact(data.limit() - expectedStart);
            for (int i = 0; i < items; i++) {
                int begin = data.getInt(8 + i * 4);
                int end = data.getInt(12 + i * 4);
                if (begin < 0 || end < begin || end > utf8Bytes) {
                    throw new IOException("Invalid Lance dictionary string offsets");
                }
            }
            offsetsCharge = RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (items + 1L) * Integer.BYTES);
            breaker.addEstimateBytesAndMaybeBreak(offsetsCharge, "<lance_dictionary_offsets>");
            int[] startOffsets = new int[items + 1];
            byte[] arena;
            int baseOffset;
            // Wrap the backing byte[] directly in-place whenever dense; compact only if a tiny UTF-8 payload sits in a large slice.
            if (data.hasArray() && utf8Bytes * 2 >= data.array().length) {
                arena = data.array();
                baseOffset = data.arrayOffset() + (int) expectedStart;
                if (bufferCharge == 0) {
                    bufferCharge = HeapFootprint.byteArrayBytes(arena.length);
                    breaker.addEstimateBytesAndMaybeBreak(bufferCharge, "<lance_dictionary>");
                }
                bufferOwnedByResult = true;
            } else {
                long compactCharge = HeapFootprint.byteArrayBytes(utf8Bytes);
                breaker.addEstimateBytesAndMaybeBreak(compactCharge, "<lance_dictionary>");
                if (bufferCharge != 0) {
                    breaker.addWithoutBreaking(-bufferCharge);
                }
                bufferCharge = compactCharge;
                bufferOwnedByResult = true;
                arena = new byte[utf8Bytes];
                data.get((int) expectedStart, arena);
                baseOffset = 0;
            }
            for (int i = 0; i <= items; i++) {
                startOffsets[i] = baseOffset + data.getInt(8 + i * 4);
            }
            success = true;
            return new Strings(arena, startOffsets, items, bufferCharge + offsetsCharge);
        } finally {
            if (success == false) {
                if (offsetsCharge != 0) {
                    breaker.addWithoutBreaking(-offsetsCharge);
                }
                if (bufferCharge != 0) {
                    breaker.addWithoutBreaking(-bufferCharge);
                }
            } else if (bufferOwnedByResult == false && bufferCharge != 0) {
                breaker.addWithoutBreaking(-bufferCharge);
            }
        }
    }

    static ByteBuffer readFixed(LanceProto encoding, ByteBuffer data, int bits, int items) throws IOException {
        return readFixed(encoding, data, bits, items, NoopCircuitBreaker.INSTANCE).values();
    }

    static Fixed readFixed(LanceProto encoding, ByteBuffer data, int bits, int items, CircuitBreaker breaker) throws IOException {
        long charged = 0;
        boolean success = false;
        try {
            if (encoding.variant("dictionary") == 10) {
                LanceProto general = encoding.message(10);
                if (general.message(1).number(1) != 1) {
                    throw new IOException("Unsupported Lance dictionary buffer compression");
                }
                int uncompressed = uncompressedLz4Size(data);
                charged = HeapFootprint.byteArrayBytes(uncompressed);
                breaker.addEstimateBytesAndMaybeBreak(charged, "<lance_dictionary>");
                data = decompress(data, uncompressed);
                encoding = general.message(3);
            }
            if ((bits != 32 && bits != 64) || LanceBitPacking.flatBits(encoding) != bits) {
                throw new IOException("Unsupported Lance fixed-width dictionary encoding");
            }
            long expectedBytes = items * (bits / 8L);
            if (items <= 0 || expectedBytes != data.limit()) {
                throw new IOException("Invalid Lance fixed-width dictionary size");
            }
            if (charged == 0) {
                charged = HeapFootprint.byteArrayBytes(expectedBytes);
                breaker.addEstimateBytesAndMaybeBreak(charged, "<lance_dictionary>");
            }
            success = true;
            return new Fixed(data, charged);
        } finally {
            if (success == false && charged != 0) {
                breaker.addWithoutBreaking(-charged);
            }
        }
    }

    private static int uncompressedLz4Size(ByteBuffer data) throws IOException {
        if (data.limit() < 4) {
            throw new IOException("Truncated Lance LZ4 dictionary header");
        }
        int size = data.getInt(0);
        if (size < 0 || size > 16 * 1024 * 1024 || size > (data.limit() - 4L) * 255) {
            throw new IOException("Invalid or oversized Lance LZ4 dictionary");
        }
        return size;
    }

    private static ByteBuffer decompress(ByteBuffer data, int size) throws IOException {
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
