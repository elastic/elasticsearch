/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Corrupt the official writer's payloads to check that malformed encodings fail before returning values. */
public class LanceEncodingTests extends ESTestCase {
    /** Keep the column alive while verifying that a consumed page's dictionary no longer grows retained heap. */
    public void testConsumedPageDictionaryCanBeCollected() throws Exception {
        var file = new LanceDataFile(LanceScanTests.resource("multipage22.lance"), 2, 3072);
        var column = file.column(1, 1, "string");
        WeakReference<byte[]> firstPage = firstDictionaryValue(column);
        Object[] next = column.read(1024, 2);
        assertNull(next[0]);
        assertArrayEquals("page1-1".getBytes(StandardCharsets.UTF_8), (byte[]) next[1]);
        try {
            assertBusy(() -> {
                System.gc();
                assertNull("Consumed page dictionary must be collectable", firstPage.get());
            });
        } finally {
            Reference.reachabilityFence(column);
        }
        assertArrayEquals("page2-1".getBytes(StandardCharsets.UTF_8), (byte[]) column.read(2049, 1)[0]);
    }

    private static WeakReference<byte[]> firstDictionaryValue(LanceDataFile.Column column) throws IOException {
        Object[] first = column.read(0, 5);
        assertNull(first[0]);
        assertArrayEquals("page0-1".getBytes(StandardCharsets.UTF_8), (byte[]) first[1]);
        assertSame("The fixture must exercise a shared dictionary", first[1], first[4]);
        return new WeakReference<>((byte[]) first[1]);
    }

    private record Fixture(byte[] bytes, LanceProto layout, List<Long> offsets, List<Long> sizes, int rows) {
        ByteBuffer buffer(int index) {
            return ByteBuffer.wrap(bytes)
                .slice(Math.toIntExact(offsets.get(index)), Math.toIntExact(sizes.get(index)))
                .order(ByteOrder.LITTLE_ENDIAN);
        }

        ByteBuffer firstValues() {
            ByteBuffer chunk = buffer(1);
            boolean nullable = layout.has(2);
            int header = nullable ? 4 : 2;
            int start = (header + 4 + 7) & ~7;
            if (nullable) {
                start += (Short.toUnsignedInt(chunk.getShort(2)) + 7) & ~7;
            }
            return chunk.slice(start, chunk.getInt(header)).order(ByteOrder.LITTLE_ENDIAN);
        }
    }

    private static Fixture fixture(String dataset, int column) throws IOException {
        String root = dataset + "/";
        var manifest = LanceManifest.open(LanceScanTests.resource(root + "_versions/18446744073709551614.manifest"));
        var fragment = manifest.fragments().getFirst();
        var input = LanceScanTests.resource(root + "data/" + fragment.file());
        byte[] bytes = input.bytes(0, Math.toIntExact(input.length())).array();
        long table = input.bytes(input.length() - 32, 8).getLong();
        ByteBuffer pointer = input.bytes(table + column * 16L, 16);
        long offset = pointer.getLong();
        LanceProto metadata = LanceProto.parse(input.bytes(offset, Math.toIntExact(pointer.getLong())));
        LanceProto page = metadata.messages(2).getFirst();
        return new Fixture(
            bytes,
            page.message(4).encoding("lance.encodings21.PageLayout").message(1),
            page.numbers(1),
            page.numbers(2),
            Math.toIntExact(fragment.rows())
        );
    }

    /** An official sequential-ID block bounds both the bit width and its padded payload. */
    public void testInlineBitPackingRejectsCorruptPayloads() throws Exception {
        var fixture = fixture("large22.lance", 0);
        var encoding = fixture.layout.message(3);
        ByteBuffer payload = fixture.firstValues();
        assertEquals(5, encoding.variant("compression"));
        ByteBuffer decoded = LanceBitPacking.decode(encoding, payload, 64, 1024);
        for (int row = 0; row < 1024; row++) {
            assertEquals(row, decoded.getLong(row * 8));
        }
        for (long width : new long[] { 65, -1, Long.MAX_VALUE }) {
            payload.putLong(0, width);
            assertThrows(IOException.class, () -> LanceBitPacking.decode(encoding, payload, 64, 1024));
        }
        payload.putLong(0, 10);
        for (int delta : new int[] { -1, 1 }) {
            ByteBuffer invalid = ByteBuffer.allocate(payload.limit() + delta).order(ByteOrder.LITTLE_ENDIAN);
            invalid.putLong(0, 10);
            assertThrows(IOException.class, () -> LanceBitPacking.decode(encoding, invalid, 64, 1024));
        }
        assertThrows(IOException.class, () -> LanceBitPacking.decode(encoding, payload, 32, 1024));
        assertThrows(IOException.class, () -> LanceBitPacking.decode(encoding, payload, 64, 1025));
    }

    /** Null markers must decode exactly; a truncated bitmap cannot silently become valid rows. */
    public void testDefinitionLevelsRejectTruncation() throws Exception {
        var fixture = fixture("large22.lance", 1);
        var encoding = fixture.layout.message(2);
        ByteBuffer chunk = fixture.buffer(1);
        int size = Short.toUnsignedInt(chunk.getShort(2));
        ByteBuffer levels = chunk.slice(8, size).order(ByteOrder.LITTLE_ENDIAN);
        ByteBuffer decoded = LanceBitPacking.decode(encoding, levels, 16, 1024);
        for (int row = 0; row < 1024; row++) {
            assertEquals(row % 9 == 0 ? 1 : 0, decoded.getShort(row * 2));
        }
        ByteBuffer truncated = levels.slice(0, size - 1).order(ByteOrder.LITTLE_ENDIAN);
        assertThrows(IOException.class, () -> LanceBitPacking.decode(encoding, truncated, 16, 1024));
    }

    /** Dictionary size prefixes must not cause unbounded allocation or accept truncated compressed bytes. */
    public void testDictionaryRejectsCorruptLz4Payloads() throws Exception {
        var fixture = fixture("large22.lance", 1);
        var encoding = fixture.layout.message(4);
        ByteBuffer data = fixture.buffer(2);
        assertEquals(4, LanceDictionary.read(encoding, data, 4).length);
        for (int size : new int[] { -1, 0, 16 * 1024 * 1024 + 1 }) {
            data.putInt(0, size);
            assertThrows(IOException.class, () -> LanceDictionary.read(encoding, data, 4));
        }
        data.putInt(0, 34);
        for (int size : new int[] { 0, 3, data.limit() - 1 }) {
            ByteBuffer truncated = data.slice(0, size).order(ByteOrder.LITTLE_ENDIAN);
            assertThrows(IOException.class, () -> LanceDictionary.read(encoding, truncated, 4));
        }
        assertThrows(IOException.class, () -> LanceDictionary.read(encoding, data, Integer.MAX_VALUE));
    }

    /** An empty dictionary string is valid, while backwards or out-of-range offsets are not. */
    public void testDictionaryRejectsInvalidOffsets() throws Exception {
        var encoding = fixture("large22.lance", 1).layout.message(4).message(10).message(3);
        ByteBuffer data = ByteBuffer.allocate(22).order(ByteOrder.LITTLE_ENDIAN);
        data.putInt(32).putInt(20).putInt(0).putInt(0).putInt(2).put((byte) 'o').put((byte) 'k');
        assertArrayEquals(new byte[0], LanceDictionary.read(encoding, data, 2)[0]);
        assertArrayEquals(new byte[] { 'o', 'k' }, LanceDictionary.read(encoding, data, 2)[1]);
        for (int offset : new int[] { -1, 3, Integer.MAX_VALUE }) {
            data.putInt(12, offset);
            assertThrows(IOException.class, () -> LanceDictionary.read(encoding, data, 2));
        }
    }

    /** A non-null row referencing outside the dictionary must fail instead of returning another value. */
    public void testDictionaryRejectsInvalidIndex() throws Exception {
        var fixture = fixture("packed22.lance", 3);
        assertEquals(3, fixture.layout.number(5));
        ByteBuffer indices = fixture.firstValues();
        assertEquals(2, indices.getInt(0));
        // Row 1 is non-null. Its low two bits reside in lane 1's first 32-bit word.
        indices.putInt(8, indices.getInt(8) | 3);
        var file = new LanceDataFile(LanceScanTests.memory(fixture.bytes), 2, fixture.rows);
        IOException error = assertThrows(IOException.class, () -> file.column(3, 3, "string").read(0, 2));
        assertTrue(error.getMessage(), error.getMessage().contains("dictionary index"));
    }

    /** Pin the physical encodings so fixture regeneration cannot silently stop exercising the decoder. */
    public void testOfficialFixturesCoverPackedWidthsAndBothLevelTails() throws Exception {
        for (int bits : new int[] { 32, 64 }) {
            var fixture = fixture("packed22.lance", bits == 32 ? 1 : 2);
            ByteBuffer table = fixture.buffer(0);
            ByteBuffer chunks = fixture.buffer(1);
            int offset = 0;
            long[] widths = new long[table.limit() / 4];
            for (int i = 0; i < widths.length; i++) {
                int size = Short.toUnsignedInt(chunks.getShort(offset + 2));
                int payload = offset + 8 + ((size + 7) & ~7);
                widths[i] = bits == 32 ? chunks.getInt(payload) : chunks.getLong(payload);
                offset += ((table.getInt(i * 4) >>> 4) + 1) * 8;
                if (i == widths.length - 1) {
                    assertEquals(128, size);
                }
            }
            assertArrayEquals(new long[] { 0, 11, bits, bits - 1, 13 }, widths);
        }
        var tail = fixture("tail22.lance", 1);
        ByteBuffer table = tail.buffer(0);
        int last = 0;
        for (int i = 0; i < table.limit() - 4; i += 4) {
            last += ((table.getInt(i) >>> 4) + 1) * 8;
        }
        assertEquals(14, Short.toUnsignedInt(tail.buffer(1).getShort(last + 2)));
    }

    /** Numeric dictionaries and external constant strings from PyLance 15 must validate sizes, widths and framing. */
    public void testFixedWidthDictionaryAndExternalConstantRejectCorruption() throws Exception {
        var i64Dict = fixture("dict22.lance", 1);
        var encoding = i64Dict.layout.message(4);
        ByteBuffer raw = i64Dict.buffer(2);
        ByteBuffer decoded = LanceDictionary.readFixed(encoding, raw, 64, 3);
        assertEquals(24, decoded.limit());
        assertEquals(1_000_000_000_000_000L, decoded.getLong(0));
        assertEquals(-1_000_000_000_000_000L, decoded.getLong(8));
        assertThrows(IOException.class, () -> LanceDictionary.readFixed(encoding, raw, 32, 3));
        assertThrows(IOException.class, () -> LanceDictionary.readFixed(encoding, raw, 64, 2));
        assertThrows(IOException.class, () -> LanceDictionary.readFixed(encoding, raw, 64, 0));

        // Corrupt the external constant variable-width framing on column 3 ("const_str").
        var manifest = LanceManifest.open(LanceScanTests.resource("dict22.lance/_versions/18446744073709551614.manifest"));
        var fragment = manifest.fragments().getFirst();
        var input = LanceScanTests.resource("dict22.lance/data/" + fragment.file());
        byte[] bytes = input.bytes(0, Math.toIntExact(input.length())).array().clone();
        long colTable = input.bytes(input.length() - 32, 8).getLong();
        ByteBuffer pointer = input.bytes(colTable + 3 * 16L, 16);
        long metaOffset = pointer.getLong();
        LanceProto meta = LanceProto.parse(input.bytes(metaOffset, Math.toIntExact(pointer.getLong())));
        long constOffset = meta.messages(2).getFirst().numbers(1).getFirst();
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putInt(Math.toIntExact(constOffset + 16), 999);
        var corruptFile = new LanceDataFile(LanceScanTests.memory(bytes), 2, Math.toIntExact(fragment.rows()));
        assertThrows(IOException.class, () -> corruptFile.column(3, 3, "string").read(0, 2));
    }
}
