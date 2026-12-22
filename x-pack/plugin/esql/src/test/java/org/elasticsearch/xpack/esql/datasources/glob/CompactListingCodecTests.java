/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FileSetFingerprint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tests for {@link CompactListingCodec}: chunked lossless round-trips for both compact listing
 * representations, typed {@link PartitionMetadata} sidecars, unsupported-variant rejection,
 * corruption handling, decode-budget enforcement, and 100k-entry streaming scratch bounds.
 */
public class CompactListingCodecTests extends ESTestCase {

    private static final long DEFAULT_BUDGET = 64L * 1024L * 1024L;

    public void testRoundTripDictionaryWithTinyChunksAndRichMetadata() throws Exception {
        String base = "s3://bucket/data/";
        String pattern = "s3://bucket/data/" + "**" + "/*.parquet";
        String[] tokens = { "year=2026", "r\u00e9gion=\u4e2d\u56fd", "part-\uD83D\uDE00-0", "lone-\uD800-end" };
        short[] pathTokens = { 0, 1, 2, 0, 1, 3, 0, 2 };
        int[] pathStarts = { 0, 3, 6, 8 };
        long[] sizes = { 101L, 202L, 303L };
        long[] mtimes = { 1_700_000_001L, 1_700_000_002L, 1_700_000_003L };
        List<StorageEntry> rawEntries = List.of(
            entry("a", "0123456789abcdef0123456789abcdef"),
            entry("b", "\"0123456789AbCdEf0123456789aBcDeF\""),
            entry("c", "opaque-gen-1234567890")
        );
        ListingVersions versions = ListingVersions.from(rawEntries);
        PartitionMetadata pm = buildTypedPartitionMetadata(3, null, 2);
        FileSetFingerprint fp = new FileSetFingerprint(0x1122334455667788L, 0x99AABBCCDDEEFF00L);
        List<String> warnings = List.of("warn-1", "non-ascii-\u03b1\u03b2\u03b3");

        DictionaryFileList original = new DictionaryFileList(
            base,
            tokens,
            pathTokens,
            pathStarts,
            sizes,
            mtimes,
            versions,
            ".parquet",
            pattern,
            pm,
            3,
            fp,
            warnings
        );

        byte[] encoded = encodeWithScratch(original, 16);
        assertEquals(CompactListingCodec.computeEncodedLength(original), encoded.length);
        CompactListingCodec.DecodeBudget budget = new CompactListingCodec.DecodeBudget(DEFAULT_BUDGET);
        FileList decoded = decodeWithTinyChunks(encoded, 100, budget, 16, 3);

        assertTrue(decoded instanceof DictionaryFileList);
        assertEquals(0L, budget.inProgressBytes());
        assertListingEquals(original, decoded);
        assertEquals(pm, decoded.partitionMetadata());
        assertEquals(pm.hashCode(), decoded.partitionMetadata().hashCode());
    }

    public void testRoundTripDirectoryGroupedBothMtimeModesAndSharedPartitionRows() throws Exception {
        String base = "s3://bucket/hive/";
        String[] groupDirs = { "dt=2026-01-01/", "dt=2026-01-02/" };
        short[] fileGroups = { 0, 0, 1, 1 };
        long[] sizes = { 10L, 20L, 30L, 40L };
        String[] leaves = { "f0", "f1", "f2", "f3" };
        List<StorageEntry> rawEntries = List.of(
            entry("a", "0123456789ABCDEF0123456789ABCDEF"),
            entry("b", null),
            entry("c", "\"0123456789abcdef0123456789abcdef\""),
            entry("d", "")
        );
        ListingVersions versions = ListingVersions.from(rawEntries);
        int[] fileToRow = { 0, 0, 1, 1 };
        PartitionMetadata sharedPm = buildTypedPartitionMetadata(4, fileToRow, -1);
        assertTrue(sharedPm.hasFileToRow());

        // Group mtimes
        DirectoryGroupedFileList groupedMtimes = new DirectoryGroupedFileList(
            base,
            groupDirs,
            fileGroups,
            sizes,
            null,
            new long[] { 1000L, 2000L },
            leaves,
            versions,
            ".parquet",
            "s3://bucket/hive/" + "**" + "/*.parquet",
            sharedPm,
            4,
            new FileSetFingerprint(1L, 2L),
            List.of()
        );
        byte[] encodedGrouped = encodeWithScratch(groupedMtimes, 16);
        assertEquals(CompactListingCodec.computeEncodedLength(groupedMtimes), encodedGrouped.length);
        FileList decodedGrouped = decodeWithTinyChunks(encodedGrouped, 10, new CompactListingCodec.DecodeBudget(DEFAULT_BUDGET), 16, 5);
        assertTrue(decodedGrouped instanceof DirectoryGroupedFileList);
        assertTrue(((DirectoryGroupedFileList) decodedGrouped).hasGroupMtimes());
        assertListingEquals(groupedMtimes, decodedGrouped);
        assertTrue(decodedGrouped.partitionMetadata().hasFileToRow());
        assertEquals(2, decodedGrouped.partitionMetadata().rowCount());
        assertEquals(sharedPm, decodedGrouped.partitionMetadata());
        assertEquals(sharedPm.hashCode(), decodedGrouped.partitionMetadata().hashCode());

        // Per-file mtimes + raw ListingVersions fallback + EMPTY PartitionMetadata + null fingerprint
        ListingVersions rawVersions = ListingVersions.from(
            List.of(entry("a", "gen-1"), entry("b", "gen-2"), entry("c", "0x8DBE"), entry("d", null))
        );
        assertFalse(rawVersions.isPacked());
        DirectoryGroupedFileList fileMtimes = new DirectoryGroupedFileList(
            base,
            groupDirs,
            fileGroups,
            sizes,
            new long[] { 1L, 2L, 3L, 4L },
            null,
            leaves,
            rawVersions,
            null,
            null,
            PartitionMetadata.EMPTY,
            4,
            null,
            List.of("w")
        );
        byte[] encodedFile = encodeWithScratch(fileMtimes, 16);
        FileList decodedFile = decodeWithTinyChunks(encodedFile, 10, new CompactListingCodec.DecodeBudget(DEFAULT_BUDGET), 16, 2);
        assertTrue(decodedFile instanceof DirectoryGroupedFileList);
        assertFalse(((DirectoryGroupedFileList) decodedFile).hasGroupMtimes());
        assertSame(PartitionMetadata.EMPTY, decodedFile.partitionMetadata());
        assertNull(decodedFile.fileSetFingerprint());
        assertListingEquals(fileMtimes, decodedFile);
    }

    public void testRejectsUnsupportedListsAndSidecars() {
        StorageEntry e1 = new StorageEntry(StoragePath.of("s3://bucket/a.parquet"), 10, Instant.EPOCH);
        // Raw GenericFileList
        assertFalse(CompactListingCodec.supportsEncoding(new GenericFileList(List.of(e1), null)));
        // Truncated GenericFileList
        assertFalse(CompactListingCodec.supportsEncoding(new GenericFileList(List.of(e1), null, null, List.of(), true, false)));
        // Inference-anchor GenericFileList
        assertFalse(CompactListingCodec.supportsEncoding(new GenericFileList(List.of(e1), null, null, List.of(), false, true)));

        // Path-indexed PartitionMetadata must skip SSD admission for the whole listing (never discard sidecar)
        Map<String, DataType> cols = Map.of("p", DataType.KEYWORD);
        PartitionMetadata pathIndexed = new PartitionMetadata(cols, Map.of(e1.path(), Map.of("p", "v1")));
        assertTrue(pathIndexed.hasPathIndex());
        DictionaryFileList withPathIndex = new DictionaryFileList(
            "s3://bucket/",
            new String[] { "a" },
            new short[] { 0 },
            new int[] { 0, 1 },
            new long[] { 10L },
            new long[] { 0L },
            null,
            ".parquet",
            null,
            pathIndexed,
            1,
            null,
            List.of()
        );
        assertFalse(CompactListingCodec.supportsEncoding(withPathIndex));
        assertEquals(-1, CompactListingCodec.computeEncodedLength(withPathIndex));
        assertSame(pathIndexed, withPathIndex.partitionMetadata());

        // Unsupported scalar type must skip SSD admission for the whole listing
        PartitionMetadata badScalar = PartitionMetadata.columnar(cols, new Object[][] { new Object[] { BigInteger.TEN } }, 1);
        DictionaryFileList withBadScalar = new DictionaryFileList(
            "s3://bucket/",
            new String[] { "a" },
            new short[] { 0 },
            new int[] { 0, 1 },
            new long[] { 10L },
            new long[] { 0L },
            null,
            ".parquet",
            null,
            badScalar,
            1,
            null,
            List.of()
        );
        assertFalse(CompactListingCodec.supportsEncoding(withBadScalar));
        assertEquals(-1, CompactListingCodec.computeEncodedLength(withBadScalar));
    }

    public void testCorruptPayloadsFailClosedAndReleaseBudget() throws Exception {
        DictionaryFileList original = new DictionaryFileList(
            "s3://bucket/",
            new String[] { "dir", "file" },
            new short[] { 0, 1 },
            new int[] { 0, 2 },
            new long[] { 10L },
            new long[] { 20L },
            ListingVersions.from(List.of(entry("a", "0123456789abcdef0123456789abcdef"))),
            ".parquet",
            "s3://bucket/*/*",
            null,
            1,
            null,
            List.of()
        );
        byte[] valid = encodeWithScratch(original, CompactListingCodec.DEFAULT_SCRATCH_BYTES);
        CompactListingCodec.DecodeBudget budget = new CompactListingCodec.DecodeBudget(DEFAULT_BUDGET);

        // Bad magic
        byte[] badMagic = valid.clone();
        badMagic[0] ^= 0x5A;
        expectDecodeFailure(badMagic, 10, budget);

        // Bad version
        byte[] badVersion = valid.clone();
        badVersion[5] = 99;
        expectDecodeFailure(badVersion, 10, budget);

        // Bad kind
        byte[] badKind = valid.clone();
        badKind[6] = 77;
        expectDecodeFailure(badKind, 10, budget);

        // Truncated payload
        byte[] truncated = new byte[valid.length - 1];
        System.arraycopy(valid, 0, truncated, 0, truncated.length);
        expectThrows(EOFException.class, () -> decodeWithTinyChunks(truncated, 10, budget, 16, 4));
        assertEquals(0L, budget.inProgressBytes());

        // Trailing bytes
        byte[] trailing = new byte[valid.length + 1];
        System.arraycopy(valid, 0, trailing, 0, valid.length);
        expectDecodeFailure(trailing, 10, budget);

        // fileCount exceeds maxDiscoveredFiles
        expectDecodeFailure(valid, 0, budget);

        // Corrupt final pathStart offset (last int before sizes/mtimes/versions)
        int tailFromVersions = 1 + 4 + 1 + 16 + 4 + 4; // mode + len + tag + md5 + opaqueCnt + mixedCnt
        int finalStartOffset = valid.length - tailFromVersions - 16 - 4;
        byte[] badFinalOffset = valid.clone();
        badFinalOffset[finalStartOffset + 3] = 1; // 1 != pathTokenCount (2)
        expectDecodeFailure(badFinalOffset, 10, budget);

        // Corrupt ListingVersions tag byte
        int tagOffset = valid.length - (1 + 16 + 4 + 4);
        byte[] badTag = valid.clone();
        badTag[tagOffset] = 42;
        expectDecodeFailure(badTag, 10, budget);

        // Tight DecodeBudget rejects without leaking
        CompactListingCodec.DecodeBudget tinyBudget = new CompactListingCodec.DecodeBudget(4L);
        expectDecodeFailure(valid, 10, tinyBudget);
        assertEquals(0L, tinyBudget.inProgressBytes());
    }

    public void test100kEntriesStreamWithBoundedScratch() throws Exception {
        int n = 100_000;
        String[] tokens = { "dir", "file" };
        short[] pathTokens = new short[n * 2];
        int[] pathStarts = new int[n + 1];
        long[] sizes = new long[n];
        long[] mtimes = new long[n];
        List<StorageEntry> entries = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            pathTokens[i * 2] = 0;
            pathTokens[i * 2 + 1] = 1;
            pathStarts[i] = i * 2;
            sizes[i] = i + 1L;
            mtimes[i] = 1_700_000_000L + i;
            String hex = String.format(java.util.Locale.ROOT, "%032x", i);
            entries.add(new StorageEntry(StoragePath.of("s3://b/dir/file"), sizes[i], Instant.ofEpochMilli(mtimes[i]), hex));
        }
        pathStarts[n] = n * 2;
        ListingVersions versions = ListingVersions.from(entries);
        assertTrue(versions.isPacked());
        DictionaryFileList large = new DictionaryFileList(
            "s3://b/",
            tokens,
            pathTokens,
            pathStarts,
            sizes,
            mtimes,
            versions,
            ".parquet",
            "s3://b/*/*",
            null,
            n,
            new FileSetFingerprint(7L, 8L),
            List.of()
        );

        int expectedLen = CompactListingCodec.computeEncodedLength(large);
        assertTrue(expectedLen > CompactListingCodec.DEFAULT_SCRATCH_BYTES * 16);

        int[] maxWriteChunk = { 0 };
        ByteArrayOutputStream out = new ByteArrayOutputStream(expectedLen);
        CompactListingCodec.writeTo(large, (src, off, len) -> {
            maxWriteChunk[0] = Math.max(maxWriteChunk[0], len);
            out.write(src, off, len);
        });
        assertTrue("write scratch exceeded 64 KiB: " + maxWriteChunk[0], maxWriteChunk[0] <= CompactListingCodec.DEFAULT_SCRATCH_BYTES);
        byte[] encoded = out.toByteArray();
        assertEquals(expectedLen, encoded.length);

        int[] maxReadChunk = { 0 };
        int[] cursor = { 0 };
        CompactListingCodec.DecodeBudget budget = new CompactListingCodec.DecodeBudget(DEFAULT_BUDGET);
        FileList decoded = CompactListingCodec.readFrom((dst, off, len) -> {
            maxReadChunk[0] = Math.max(maxReadChunk[0], len);
            int remaining = encoded.length - cursor[0];
            if (remaining <= 0) {
                return -1;
            }
            int copy = Math.min(remaining, len);
            System.arraycopy(encoded, cursor[0], dst, off, copy);
            cursor[0] += copy;
            return copy;
        }, encoded.length, n, budget);
        assertTrue("read scratch exceeded 64 KiB: " + maxReadChunk[0], maxReadChunk[0] <= CompactListingCodec.DEFAULT_SCRATCH_BYTES);
        assertEquals(0L, budget.inProgressBytes());
        assertEquals(n, decoded.fileCount());
        assertEquals(large.version(0), decoded.version(0));
        assertEquals(large.version(n - 1), decoded.version(n - 1));
        assertEquals(large.fileSetFingerprint(), decoded.fileSetFingerprint());
    }

    private static PartitionMetadata buildTypedPartitionMetadata(int fileCount, int[] fileToRow, int templateDepth) {
        int rowCount = fileToRow == null ? fileCount : 2;
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("k", DataType.KEYWORD);
        cols.put("i", DataType.INTEGER);
        cols.put("l", DataType.LONG);
        cols.put("u", DataType.UNSIGNED_LONG);
        cols.put("d", DataType.DOUBLE);
        cols.put("b", DataType.BOOLEAN);
        Object[][] values = new Object[cols.size()][rowCount];
        for (int r = 0; r < rowCount; r++) {
            values[0][r] = r == 0 ? null : "val-\u00e9-" + r;
            values[1][r] = r == 1 ? null : Integer.valueOf(42 + r);
            values[2][r] = Long.valueOf(-9_000_000_000L + r);
            values[3][r] = Long.valueOf(Long.MIN_VALUE + r); // sign-flipped unsigned_long representation
            values[4][r] = r == 0 ? Double.valueOf(-0.0d) : Double.valueOf(Double.NaN);
            values[5][r] = Boolean.valueOf(r % 2 == 0);
        }
        return PartitionMetadata.fromColumnar(cols, values, rowCount, fileCount, fileToRow, templateDepth);
    }

    private static StorageEntry entry(String name, String version) {
        return new StorageEntry(StoragePath.of("s3://bucket/" + name), 1L, Instant.EPOCH, version);
    }

    public void testTightDecodeBudgetRejectsShortStringsAndNumericCellsAndReleases() throws Exception {
        String base = "s3://bucket/data/";
        String pattern = base + "*.parquet";
        String ext = ".parquet";
        String[] tokens = { "part-0.parquet" };
        short[] pathTokens = { 0 };
        int[] pathStarts = { 0, 1 };
        long[] sizes = { 10L };
        long[] mtimes = { 1_700_000_000L };
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("s", DataType.KEYWORD);
        cols.put("i", DataType.INTEGER);
        cols.put("l", DataType.LONG);
        cols.put("d", DataType.DOUBLE);
        Object[][] values = new Object[][] {
            new Object[] { "abcdefgh" },
            new Object[] { Integer.valueOf(7) },
            new Object[] { Long.valueOf(99L) },
            new Object[] { Double.valueOf(1.5d) }
        };
        PartitionMetadata pm = PartitionMetadata.fromColumnar(cols, values, 1, 1, null, 4);
        DictionaryFileList list = new DictionaryFileList(
            base,
            tokens,
            pathTokens,
            pathStarts,
            sizes,
            mtimes,
            null,
            ext,
            pattern,
            pm,
            1,
            null,
            List.of()
        );
        byte[] encoded = encodeWithScratch(list, 32);

        // Allow header strings, both column maps + columnNames[], column/type strings, valuesByColumn,
        // and the string cell, stopping specifically at the first boxed numeric cell (Integer: 16B).
        long exactBeforeNumericBox = stringReserve(base)
            + stringReserve(pattern)
            + stringReserve(ext)
            + (192L + 4L * 200L)
            + stringReserve("s")
            + stringReserve(DataType.KEYWORD.typeName())
            + stringReserve("i")
            + stringReserve(DataType.INTEGER.typeName())
            + stringReserve("l")
            + stringReserve(DataType.LONG.typeName())
            + stringReserve("d")
            + stringReserve(DataType.DOUBLE.typeName())
            + (16L + 4L * 24L + 4L * 8L)
            + stringReserve("abcdefgh");
        CompactListingCodec.DecodeBudget numericBudget = new CompactListingCodec.DecodeBudget(exactBeforeNumericBox);
        IOException numericEx = expectThrows(IOException.class, () -> decodeWithTinyChunks(encoded, 10, numericBudget, 32, 7));
        assertTrue(
            "expected refusal on Integer box (16B), got: " + numericEx.getMessage(),
            numericEx.getMessage().contains("requested [16] bytes")
        );
        assertEquals(0L, numericBudget.inProgressBytes());

        CompactListingCodec.DecodeBudget generous = new CompactListingCodec.DecodeBudget(DEFAULT_BUDGET);
        FileList decoded = decodeWithTinyChunks(encoded, 10, generous, 32, 7);
        assertListingEquals(list, decoded);
        assertEquals(0L, generous.inProgressBytes());
    }

    public void testDecodeBudgetCoversWidePartitionSchemaMapsAndColumnNames() throws Exception {
        int colCount = 64;
        String base = "s3://bucket/data/";
        String pattern = base + "*.parquet";
        String ext = ".parquet";
        String[] tokens = { "part-0.parquet" };
        short[] pathTokens = { 0 };
        int[] pathStarts = { 0, 1 };
        long[] sizes = { 10L };
        long[] mtimes = { 1_700_000_000L };
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        Object[][] values = new Object[colCount][1];
        for (int c = 0; c < colCount; c++) {
            cols.put("c" + c, DataType.KEYWORD);
            values[c][0] = null;
        }
        PartitionMetadata pm = PartitionMetadata.fromColumnar(cols, values, 1, 1, null, 4);
        DictionaryFileList list = new DictionaryFileList(
            base,
            tokens,
            pathTokens,
            pathStarts,
            sizes,
            mtimes,
            null,
            ext,
            pattern,
            pm,
            1,
            null,
            List.of()
        );
        byte[] encoded = encodeWithScratch(list, 32);

        // Allow header strings plus the old single-map 64 B/column estimate, proving refusal occurs
        // on the wide-schema reserve covering both LinkedHashMaps, wrapper, and columnNames[].
        long headerReserve = stringReserve(base) + stringReserve(pattern) + stringReserve(ext);
        long oldSingleMapBudget = headerReserve + 16L + colCount * 64L;
        long expectedWideMapReserve = 192L + colCount * 200L;
        CompactListingCodec.DecodeBudget wideBudget = new CompactListingCodec.DecodeBudget(oldSingleMapBudget);
        IOException wideEx = expectThrows(IOException.class, () -> decodeWithTinyChunks(encoded, 10, wideBudget, 32, 7));
        assertTrue(
            "expected refusal on wide partition map reserve (" + expectedWideMapReserve + "B), got: " + wideEx.getMessage(),
            wideEx.getMessage().contains("requested [" + expectedWideMapReserve + "] bytes")
        );
        assertEquals(0L, wideBudget.inProgressBytes());

        CompactListingCodec.DecodeBudget generous = new CompactListingCodec.DecodeBudget(DEFAULT_BUDGET);
        FileList decoded = decodeWithTinyChunks(encoded, 10, generous, 32, 7);
        assertListingEquals(list, decoded);
        assertEquals(0L, generous.inProgressBytes());
    }

    private static long stringReserve(String s) {
        return s.isEmpty() ? 0L : 56L + s.length() * 4L;
    }

    private static byte[] encodeWithScratch(FileList list, int scratchBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CompactListingCodec.writeTo(list, out::write, scratchBytes);
        return out.toByteArray();
    }

    private static FileList decodeWithTinyChunks(
        byte[] data,
        int maxFiles,
        CompactListingCodec.DecodeBudget budget,
        int scratchBytes,
        int chunkBytes
    ) throws IOException {
        int[] cursor = { 0 };
        CompactListingCodec.ByteSource source = (dst, off, len) -> {
            int rem = data.length - cursor[0];
            if (rem <= 0) {
                return -1;
            }
            int copy = Math.min(Math.min(len, chunkBytes), rem);
            System.arraycopy(data, cursor[0], dst, off, copy);
            cursor[0] += copy;
            return copy;
        };
        return CompactListingCodec.readFrom(source, data.length, maxFiles, budget, scratchBytes);
    }

    private static void expectDecodeFailure(byte[] data, int maxFiles, CompactListingCodec.DecodeBudget budget) {
        expectThrows(IOException.class, () -> decodeWithTinyChunks(data, maxFiles, budget, 16, 3));
        assertEquals(0L, budget.inProgressBytes());
    }

    private static void assertListingEquals(FileList expected, FileList actual) {
        assertEquals(expected.fileCount(), actual.fileCount());
        assertEquals(expected.originalPattern(), actual.originalPattern());
        assertEquals(expected.fileSetFingerprint(), actual.fileSetFingerprint());
        assertEquals(expected.listingWarnings(), actual.listingWarnings());
        for (int i = 0; i < expected.fileCount(); i++) {
            assertEquals(expected.path(i), actual.path(i));
            assertEquals(expected.size(i), actual.size(i));
            assertEquals(expected.lastModifiedMillis(i), actual.lastModifiedMillis(i));
            assertEquals(expected.version(i), actual.version(i));
        }
        PartitionMetadata ep = expected.partitionMetadata();
        PartitionMetadata ap = actual.partitionMetadata();
        if (ep == null) {
            assertNull(ap);
        } else {
            assertEquals(ep.partitionColumns(), ap.partitionColumns());
            assertEquals(ep.templateDepth(), ap.templateDepth());
            assertEquals(ep.fileCount(), ap.fileCount());
            assertEquals(ep.rowCount(), ap.rowCount());
            for (int f = 0; f < ep.fileCount(); f++) {
                for (int c = 0; c < ep.partitionColumns().size(); c++) {
                    Object ev = ep.getValueAt(f, c);
                    Object av = ap.getValueAt(f, c);
                    if (ev instanceof Double ed && av instanceof Double ad) {
                        assertEquals(Double.doubleToRawLongBits(ed), Double.doubleToRawLongBits(ad));
                    } else {
                        assertEquals(ev, av);
                    }
                    if (ev != null) {
                        assertSame(ev.getClass(), av.getClass());
                    }
                }
            }
        }
    }
}
