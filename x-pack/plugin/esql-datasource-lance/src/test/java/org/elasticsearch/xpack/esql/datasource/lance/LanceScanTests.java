/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class LanceScanTests extends ESTestCase {
    static LanceInput resource(String name) throws IOException {
        try (InputStream stream = LanceScanTests.class.getResourceAsStream("/lance/" + name)) {
            if (stream == null) {
                throw new IOException("Missing test fixture [" + name + "]");
            }
            return memory(stream.readAllBytes());
        }
    }

    static LanceInput memory(byte[] bytes) {
        return new LanceInput() {
            public long length() {
                return bytes.length;
            }

            public void read(long position, ByteBuffer target) {
                target.put(bytes, Math.toIntExact(position), target.remaining());
            }
        };
    }

    static LanceManifest version(int version) throws IOException {
        return LanceManifest.open(resource("sample.lance/_versions/" + version + ".manifest"));
    }

    static LanceInput fragment(String name) throws IOException {
        return resource("sample.lance/data/" + name);
    }

    public void testProjectionAcrossFragmentsAndNulls() throws Exception {
        var snapshot = version(2);
        assertEquals(2L, snapshot.version());
        assertEquals(2, snapshot.fragments().size());
        var rows = new ArrayList<List<Object>>();
        try (
            var scan = new LanceScan(
                snapshot,
                LanceScanTests::fragment,
                List.of("model", "seq", "id", "active", "score", "amount", "missing", "_rowPosition"),
                2,
                -1
            )
        ) {
            while (scan.hasNext()) {
                var batch = scan.next();
                assertTrue(batch.rows() <= 2);
                for (int i = 0; i < batch.rows(); i++) {
                    Object[][] c = batch.columns();
                    String model = c[0][i] == null ? null : new String((byte[]) c[0][i], StandardCharsets.UTF_8);
                    rows.add(Arrays.asList(model, c[1][i], c[2][i], c[3][i]));
                    assertEquals(((Integer) c[1][i]) * 0.5, (double) c[4][i], 0.0);
                    assertEquals(((Integer) c[1][i]) * 0.25, (double) c[5][i], 0.0);
                    assertNull(c[6][i]);
                    assertEquals(rows.size() - 1L, c[7][i]);
                }
            }
        }
        assertEquals(
            List.of(
                List.of("v1", 1, 10L, true),
                Arrays.asList(null, 2, null, false),
                Arrays.asList("", 3, 12L, null),
                List.of("中文", 4, 13L, true),
                Arrays.asList("v1", 5, 14L, null),
                List.of("v2", 6, 15L, true),
                List.of("v2", 7, 16L, false)
            ),
            rows
        );
    }

    public void testPinnedSnapshotAndCountWithoutOpeningData() throws Exception {
        for (int version = 1; version <= 2; version++) {
            try (var scan = new LanceScan(version(version), name -> { throw new AssertionError(name); }, List.of(), 3, -1)) {
                int count = 0;
                while (scan.hasNext()) {
                    var batch = scan.next();
                    assertEquals(0, batch.columns().length);
                    count += batch.rows();
                }
                assertEquals(version == 1 ? 4 : 7, count);
            }
        }
        var empty = LanceManifest.open(resource("empty.manifest"));
        try (var scan = new LanceScan(empty, name -> { throw new AssertionError(name); }, List.of("id"), 1, -1)) {
            assertFalse(scan.hasNext());
        }
    }

    public void testLimitAndClosedScanDoNotReadNextFragment() throws Exception {
        var opened = new AtomicInteger();
        try (var scan = new LanceScan(version(2), name -> {
            opened.incrementAndGet();
            return fragment(name);
        }, List.of("id"), 100, 1)) {
            assertArrayEquals(new Object[] { 10L }, scan.next().columns()[0]);
            assertFalse(scan.hasNext());
            assertEquals(1, opened.get());
        }
    }

    public void testColumnsWithDifferentPhysicalPageBoundaries() throws Exception {
        var file = new LanceDataFile(resource("multipage.lance"), 0, 24);
        var ids = file.column(0, 0, "int32");
        var labels = file.column(1, 1, "string");
        var flags = file.column(2, 2, "bool");
        assertThrows(IOException.class, () -> file.column(0, 0, "float"));
        for (int first = 0; first < 24; first += 7) {
            int count = Math.min(7, 24 - first);
            Object[] id = ids.read(first, count);
            Object[] label = labels.read(first, count);
            Object[] flag = flags.read(first, count);
            for (int i = 0; i < count; i++) {
                int value = first + i;
                assertEquals(value, id[i]);
                assertArrayEquals(("item" + value).getBytes(StandardCharsets.UTF_8), (byte[]) label[i]);
                assertEquals(Arrays.asList(true, false, null, true).get(value % 4), flag[i]);
            }
        }
    }

    public void testStructuralScalarsAndNulls() throws Exception {
        checkStructural("v21.lance", "1.manifest");
    }

    public void testDefaultFormatWrittenByLance15() throws Exception {
        checkStructural("v22.lance", "18446744073709551614.manifest");
    }

    private void checkStructural(String dataset, String fileName) throws Exception {
        var manifest = LanceManifest.open(resource(dataset + "/_versions/" + fileName));
        var models = new ArrayList<String>();
        var ids = new ArrayList<Object>();
        var active = new ArrayList<Object>();
        try (
            var scan = new LanceScan(
                manifest,
                file -> resource(dataset + "/data/" + file),
                List.of("model", "id", "seq", "active", "missing", "score", "amount"),
                3,
                -1
            )
        ) {
            while (scan.hasNext()) {
                var batch = scan.next();
                for (int i = 0; i < batch.rows(); i++) {
                    Object[][] c = batch.columns();
                    models.add(c[0][i] == null ? null : new String((byte[]) c[0][i], StandardCharsets.UTF_8));
                    ids.add(c[1][i]);
                    active.add(c[3][i]);
                    assertEquals(models.size(), c[2][i]);
                    assertNull(c[4][i]);
                    assertEquals(models.size() * 0.5, (double) c[5][i], 0.0);
                    assertEquals(models.size() * 0.25, (double) c[6][i], 0.0);
                }
            }
        }
        assertEquals(Arrays.asList("v1", null, "", "中文"), models);
        assertEquals(Arrays.asList(10L, null, 12L, 13L), ids);
        assertEquals(Arrays.asList(true, false, null, true), active);
    }

    /** Batch boundaries must not change the values or nulls in the default writer's compressed pages. */
    public void testMultiChunkBitPackingAndDictionaryProjection() throws Exception {
        String root = "large22.lance/";
        var manifest = LanceManifest.open(resource(root + "_versions/18446744073709551614.manifest"));
        LanceScan.OpenFile open = file -> resource(root + "data/" + file);
        for (int batchSize : List.of(1, 319, 1024, 1031, 4096)) {
            long seen = 0;
            int nulls = 0;
            try (var scan = new LanceScan(manifest, open, List.of("model", "id", "tag", "wide"), batchSize, -1)) {
                while (scan.hasNext()) {
                    var batch = scan.next();
                    for (int row = 0; row < batch.rows(); row++, seen++) {
                        assertEquals(seen, batch.columns()[1][row]);
                        assertEquals(17, batch.columns()[2][row]);
                        assertEquals((seen + 1) * 0x9e3779b97f4a7c15L, batch.columns()[3][row]);
                        if (seen % 9 == 0) {
                            assertNull(batch.columns()[0][row]);
                            nulls++;
                        } else {
                            assertArrayEquals(("m" + seen % 3).getBytes(StandardCharsets.UTF_8), (byte[]) batch.columns()[0][row]);
                        }
                    }
                }
            }
            assertEquals(8192, seen);
            assertEquals(911, nulls);
        }
    }

    public void testRejectUnsupportedDataInsteadOfReturningRows() throws Exception {
        assertThrows(IOException.class, () -> LanceManifest.open(resource("deleted.manifest")));
        assertThrows(IOException.class, () -> new LanceScan(version(1), LanceScanTests::fragment, List.of("embedding"), 16, -1));
        assertThrows(IOException.class, () -> LanceManifest.open(memory(new byte[40])));
        assertThrows(IOException.class, () -> LanceManifest.open(memory(new byte[1])));
    }

    /** Exercise the official writer's signed boundaries and partial blocks alongside nullable UTF-8 dictionaries. */
    public void testPackedSignedValuesAndDictionaryTails() throws Exception {
        for (String dataset : List.of("packed22.lance", "tail22.lance")) {
            var manifest = LanceManifest.open(resource(dataset + "/_versions/18446744073709551614.manifest"));
            int seen = 0;
            try (
                var scan = new LanceScan(
                    manifest,
                    file -> resource(dataset + "/data/" + file),
                    List.of("model", "i64", "i32", "id"),
                    randomFrom(17, 319, 1023, 2049),
                    -1
                )
            ) {
                while (scan.hasNext()) {
                    var batch = scan.next();
                    for (int row = 0; row < batch.rows(); row++, seen++) {
                        assertEquals((long) seen, batch.columns()[3][row]);
                        assertEquals(seen % 17 == 0 ? null : (Integer) (int) packedValue(seen, 32), batch.columns()[2][row]);
                        assertEquals(seen % 19 == 0 ? null : (Long) packedValue(seen, 64), batch.columns()[1][row]);
                        if (seen % 9 == 0) {
                            assertNull(batch.columns()[0][row]);
                        } else {
                            assertArrayEquals(
                                List.of("", "中文", "m2").get(seen % 3).getBytes(StandardCharsets.UTF_8),
                                (byte[]) batch.columns()[0][row]
                            );
                        }
                    }
                }
            }
            assertEquals(dataset.equals("packed22.lance") ? 4293 : 4103, seen);
        }
    }

    private static long packedValue(int row, int bits) {
        return switch (row / 1024) {
            case 0 -> 0;
            case 1, 4 -> row;
            case 2 -> row % 1024 == 0 ? -(1L << (bits - 1)) : -row;
            case 3 -> (1L << (bits - 2)) + row;
            default -> throw new AssertionError(row);
        };
    }

    /** PyLance 15 default writer encodes low-cardinality int64/double as LZ4 dictionaries and constant strings externally. */
    public void testNumericDictionariesExternalConstantStringsAndLiteralStarColumn() throws Exception {
        String root = "dict22.lance/";
        var manifest = LanceManifest.open(resource(root + "_versions/18446744073709551614.manifest"));
        for (int batchSize : List.of(1, 257, 1024, 2048)) {
            int seen = 0;
            try (
                var scan = new LanceScan(
                    manifest,
                    file -> resource(root + "data/" + file),
                    List.of("*", "i64_dict", "f64_dict", "const_str", "const_empty"),
                    batchSize,
                    -1
                )
            ) {
                while (scan.hasNext()) {
                    var batch = scan.next();
                    for (int row = 0; row < batch.rows(); row++, seen++) {
                        assertEquals(seen, batch.columns()[0][row]);
                        if (seen % 3 == 2) {
                            assertNull(batch.columns()[1][row]);
                            assertNull(batch.columns()[2][row]);
                        } else {
                            assertEquals(seen % 3 == 0 ? 1_000_000_000_000_000L : -1_000_000_000_000_000L, batch.columns()[1][row]);
                            assertEquals(seen % 3 == 0 ? 3.14 : -2.71, (double) batch.columns()[2][row], 0.0);
                        }
                        assertArrayEquals("prod-中文".getBytes(StandardCharsets.UTF_8), (byte[]) batch.columns()[3][row]);
                        assertArrayEquals(new byte[0], (byte[]) batch.columns()[4][row]);
                    }
                }
            }
            assertEquals(1200, seen);
        }
    }

    /** Opening a fragment within the 64 KiB tail window must coalesce footer and column metadata into one read. */
    public void testDataFileTailPrefetchCoalescesMetadataAndFallsBackCleanly() throws Exception {
        var manifest = LanceManifest.open(resource("dict22.lance/_versions/18446744073709551614.manifest"));
        var fragment = manifest.fragments().getFirst();
        LanceInput delegate = resource("dict22.lance/data/" + fragment.file());
        var reads = new AtomicInteger();
        LanceInput counting = new LanceInput() {
            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public void read(long offset, ByteBuffer destination) throws IOException {
                reads.incrementAndGet();
                delegate.read(offset, destination);
            }
        };

        var coalesced = new LanceDataFile(counting, fragment.minor(), fragment.rows());
        var starCol = coalesced.column(0, 0, "int32");
        var dictCol = coalesced.column(1, 1, "int64");
        assertEquals("64 KiB tail window covers the entire small file metadata in 1 read", 1, reads.get());
        assertEquals(0, starCol.read(0, 1)[0]);
        assertEquals(1_000_000_000_000_000L, dictCol.read(0, 1)[0]);

        reads.set(0);
        var tinyWindow = new LanceDataFile(
            counting,
            fragment.minor(),
            fragment.rows(),
            org.elasticsearch.common.breaker.NoopCircuitBreaker.INSTANCE,
            40
        );
        var fallbackCol = tinyWindow.column(1, 1, "int64");
        assertTrue("40-byte tail window must fall back to range reads for descriptors outside the tail", reads.get() > 1);
        assertEquals(-1_000_000_000_000_000L, fallbackCol.read(1, 1)[0]);
    }
}
