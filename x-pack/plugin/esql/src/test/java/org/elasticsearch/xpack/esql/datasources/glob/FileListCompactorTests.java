/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.HivePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.WarningSinks;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.hamcrest.Matchers;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Round-trip characterization of {@link FileListCompactor}.
 * <p>
 * Compaction re-encodes a listing to save memory; it must not change what the listing <em>means</em>.
 * The single invariant asserted throughout is that a compacted list is indistinguishable from the raw
 * list it came from — same file count, and for every index the same path, size and modification time.
 * The listed object key is the only thing that identifies an object in the store, so a representation
 * that cannot replay it exactly produces reads against keys that do not exist.
 * <p>
 * Fixtures route through the real {@link HivePartitionDetector} rather than hand-building
 * {@link PartitionMetadata}: hand-built metadata carries the on-disk value spelling verbatim and so
 * cannot exercise the typing and percent-decoding that the detector applies.
 */
public class FileListCompactorTests extends ESTestCase {

    /**
     * Builds a raw listing the way production does — entries first, then partition detection over
     * those entries. Passes {@code null} metadata when nothing was detected, matching
     * {@link GlobExpander}'s behaviour when hive partitioning is off or finds no partitions.
     */
    private static GenericFileList listOf(String pattern, String... keys) {
        return listOf(WarningSinks.FAILING, pattern, keys);
    }

    private static GenericFileList listOf(Consumer<String> warningSink, String pattern, String... keys) {
        return listOfWithVersions(warningSink, pattern, null, keys);
    }

    /**
     * As {@link #listOf(Consumer, String, String...)}, but every file carries its own version, as an object store's
     * listing does: {@code etag-<index>} for the file at that index, so a lost or swapped version shows at once.
     */
    private static GenericFileList versionedListOf(String pattern, String... keys) {
        return listOfWithVersions(WarningSinks.FAILING, pattern, "etag-", keys);
    }

    private static GenericFileList listOfWithVersions(Consumer<String> warningSink, String pattern, String versionPrefix, String... keys) {
        Instant mtime = Instant.ofEpochMilli(1_700_000_000_000L);
        List<StorageEntry> entries = new ArrayList<>(keys.length);
        for (int i = 0; i < keys.length; i++) {
            String version = versionPrefix == null ? null : versionPrefix + i;
            entries.add(new StorageEntry(StoragePath.of(keys[i]), 100L * (i + 1), mtime, version));
        }
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(entries, warningSink);
        return new GenericFileList(entries, pattern, pm == null || pm.isEmpty() ? null : pm);
    }

    /** Asserts the compacted list replays the raw listing exactly, and returns it for further pinning. */
    private static FileList assertRoundTrip(String basePath, GenericFileList raw) {
        FileList compact = FileListCompactor.compact(basePath, raw);
        assertEquals("file count", raw.fileCount(), compact.fileCount());
        for (int i = 0; i < raw.fileCount(); i++) {
            assertEquals("path at " + i, raw.path(i).toString(), compact.path(i).toString());
            assertEquals("size at " + i, raw.size(i), compact.size(i));
            assertEquals("mtime at " + i, raw.lastModifiedMillis(i), compact.lastModifiedMillis(i));
            assertEquals("version at " + i, raw.version(i), compact.version(i));
        }
        assertEquals("exclusion warnings", raw.listingWarnings(), compact.listingWarnings());
        PartitionMetadata rawPm = raw.partitionMetadata();
        PartitionMetadata compactPm = compact.partitionMetadata();
        if (rawPm != null && rawPm.isEmpty() == false) {
            assertNotNull(compactPm);
            assertFalse(compactPm.isEmpty());
            assertEquals(rawPm.partitionColumns(), compactPm.partitionColumns());
            for (int i = 0; i < raw.fileCount(); i++) {
                for (String col : rawPm.partitionColumns().keySet()) {
                    assertEquals(
                        "partition [" + col + "] at " + i,
                        rawPm.getValue(i, raw.path(i), col),
                        compactPm.getValue(i, compact.path(i), col)
                    );
                }
            }
            if (compact != raw && directoriesRepeat(raw)) {
                assertThat(
                    "shared rows follow directories, including a dictionary listing",
                    compactPm.rowCount(),
                    Matchers.lessThan(compactPm.fileCount())
                );
            }
        }
        return compact;
    }

    /** True when at least two listed files share a parent directory, so grouping can shrink the row count. */
    private static boolean directoriesRepeat(GenericFileList raw) {
        Set<String> parents = new HashSet<>();
        for (int i = 0; i < raw.fileCount(); i++) {
            StoragePath parent = raw.path(i).parentDirectory();
            String key = parent == null ? "" : parent.toString();
            if (parents.add(key) == false) {
                return true;
            }
        }
        return false;
    }

    private static void assertPathsDistinct(FileList list) {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < list.fileCount(); i++) {
            String path = list.path(i).toString();
            assertTrue("duplicate reconstructed path [" + path + "] at index " + i, seen.add(path));
        }
    }

    // ------------------------------------------------------------------
    // Partition columns embedded in the pattern prefix
    // ------------------------------------------------------------------

    /**
     * The reported failure: a pattern prefix containing {@code key=value} segments is the standard AWS
     * S3 log layout. Those segments live in the base path AND are claimed as partition columns, so a
     * reconstruction that appends partition columns to the base emits them twice.
     */
    public void testPrefixEmbeddedPartitionColumns() {
        String base = "s3://b/env=prod/year=2024/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "month=06/part-0.parquet", base + "month=12/part-0.parquet"));
    }

    // ------------------------------------------------------------------
    // Value spelling — the detector types and decodes, reconstruction must not re-spell
    // ------------------------------------------------------------------

    /** Zero-padded month directories are the Hive writer convention; typing to an integer drops the pad. */
    public void testZeroPaddedPartitionValue() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "month=06/a.parquet", base + "month=06/b.parquet"));
    }

    /** Percent-escaped directory names are decoded on the way in and must be re-escaped on the way out. */
    public void testPercentEscapedPartitionValue() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "ts=a%3Ab/k=a%20b/f.parquet"));
    }

    /** Scientific notation types to a double, whose toString is a different string. */
    public void testScientificNotationPartitionValue() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "x=1e5/f.parquet"));
    }

    /**
     * {@code x=2.50} is a partition column. The trailing zero keeps it a keyword, so the folder name round-trips
     * instead of being reprinted as {@code 2.5}.
     */
    public void testDottedPartitionValueRoundTrips() {
        String base = "s3://b/data/";
        FileList compact = assertRoundTrip(base, listOf(base + "**/*.parquet", base + "x=2.50/f.parquet"));
        assertEquals(DataType.KEYWORD, compact.partitionMetadata().partitionColumns().get("x"));
    }

    /** Boolean casing is normalized by typing. */
    public void testBooleanPartitionValueCasing() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "flag=True/f.parquet"));
    }

    /**
     * Two directories whose values type to the same object must stay two directories. Grouping on the
     * typed value collapses them and reconstructs both files under one spelling.
     */
    public void testMixedValueSpellingDoesNotCollapse() {
        String base = "s3://b/data/";
        FileList compact = assertRoundTrip(base, listOf(base + "**/*.parquet", base + "month=06/a.parquet", base + "month=6/b.parquet"));
        assertPathsDistinct(compact);
    }

    /** A partition key colliding with a metadata name surfaces renamed; the directory on disk did not. */
    public void testReservedPartitionKeyKeepsOnDiskName() {
        String base = "s3://b/data/";
        List<String> warnings = new ArrayList<>();
        assertRoundTrip(base, listOf(warnings::add, base + "**/*.parquet", base + "_index=foo/f.parquet"));
        assertEquals(
            List.of(
                "Partition keys named like a metadata column are renamed to [_partition.<key>]",
                "partition key [_index] is named [_partition._index]"
            ),
            warnings
        );
    }

    /** The Hive null sentinel is a real directory name and must survive verbatim. */
    public void testHiveDefaultPartitionSentinel() {
        String base = "s3://b/data/";
        assertRoundTrip(
            base,
            listOf(base + "**/*.parquet", base + "year=__HIVE_DEFAULT_PARTITION__/f.parquet", base + "year=2024/f.parquet")
        );
    }

    // ------------------------------------------------------------------
    // Directory structure — not every directory is a partition
    // ------------------------------------------------------------------

    /**
     * Real CloudTrail layouts interleave partition directories with plain ones. A reconstruction built
     * only from partition columns cannot re-emit the plain directories, so distinct objects collapse
     * onto a single key.
     */
    public void testNonPartitionDirectoriesSurvive() {
        String base = "s3://b/data/";
        FileList compact = assertRoundTrip(
            base,
            listOf(base + "**/*.parquet", base + "year=2024/batch-01/f.parquet", base + "year=2024/batch-02/f.parquet")
        );
        assertPathsDistinct(compact);
    }

    /**
     * A listing sorted by key interleaves a subdirectory's files between its parent's files. Any encoding
     * that stores files grouped by directory in contiguous ranges permutes them relative to the listing.
     */
    public void testInterleavedDirectoriesKeepListingOrder() {
        String base = "s3://b/d/";
        FileList compact = assertRoundTrip(
            base,
            listOf(base + "**/*.parquet", base + "x=1/a.parquet", base + "x=1/b-01/f.parquet", base + "x=1/z.parquet")
        );
        assertThat(compact, Matchers.instanceOf(DirectoryGroupedFileList.class));
    }

    /** The cross-file key check is order-insensitive, so a listing may mix directory orders. */
    public void testMixedDirectoryOrder() {
        String base = "s3://b/d/";
        FileList compact = assertRoundTrip(base, listOf(base + "**/*.parquet", base + "a=1/b=2/f1.parquet", base + "b=2/a=1/f2.parquet"));
        assertPathsDistinct(compact);
    }

    // ------------------------------------------------------------------
    // Base path that is not a prefix of the listed keys
    // ------------------------------------------------------------------

    /**
     * A comma-separated resource has no glob metacharacter, so the pattern prefix is the whole comma
     * string. No listed key starts with it, and an encoding that prepends the base regardless produces
     * a key built from the entire resource specification.
     */
    public void testCommaSeparatedResourceBaseMismatch() {
        String base = "s3://b/x.parquet,s3://b/y.parquet/";
        GenericFileList raw = listOf("s3://b/x.parquet,s3://b/y.parquet", "s3://b/x.parquet", "s3://b/y.parquet");
        // No encoding can reconstruct these keys from this base, so the guard falls all the way to raw.
        assertSame(raw, FileListCompactor.compact(base, raw));
    }

    /** Same defect on the hive rail: a base unrelated to the listed keys must not be prepended. */
    public void testAlienBaseWithPartitionsIsNotPrepended() {
        String base = "s3://other/data/";
        GenericFileList raw = listOf("s3://b/*" + "*/*.parquet", "s3://b/year=2024/f.parquet", "s3://b/year=2025/f.parquet");
        assertSame(raw, FileListCompactor.compact(base, raw));
    }

    // ------------------------------------------------------------------
    // Shared-extension factoring and edges
    // ------------------------------------------------------------------

    /** A leaf with an interior dot yields a compound shared extension. */
    public void testDottedLeafNames() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "year=2024/a.b.parquet", base + "year=2024/c.b.parquet"));
    }

    /** A hidden file alongside a normal one disables extension sharing. */
    public void testHiddenFileDisablesSharedExtension() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "year=2024/.hidden", base + "year=2024/f.parquet"));
    }

    /** Single-file listings skip fingerprinting; the path must still replay. */
    public void testSingleFileListing() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "**/*.parquet", base + "month=06/f.parquet"));
    }

    /** An empty listing is returned unchanged regardless of base normalization. */
    public void testEmptyListingReturnedUnchanged() {
        GenericFileList raw = listOf("s3://b/data/*" + "*/*.parquet");
        assertSame(raw, FileListCompactor.compact("s3://b/data", raw));
    }

    /** A base without a trailing slash is normalized before stripping. */
    public void testBaseWithoutTrailingSlash() {
        assertRoundTrip(
            "s3://b/data",
            listOf("s3://b/data/*" + "*/*.parquet", "s3://b/data/month=06/f.parquet", "s3://b/data/month=12/f.parquet")
        );
    }

    // ------------------------------------------------------------------
    // Encoding selected by measured size
    // ------------------------------------------------------------------

    /**
     * A classic layout with many files per partition directory and unique leaf names favours the
     * directory-grouped encoding: the directory string is shared by every file in it, so the per-file
     * cost is a single group index, whereas the dictionary must also store a segment index per directory
     * level per file.
     */
    public void testManyFilesPerDirectoryPicksDirectoryGrouped() {
        String base = "s3://b/data/";
        List<String> keys = new ArrayList<>();
        int fileId = 0;
        for (int year = 2023; year <= 2024; year++) {
            for (int month = 1; month <= 12; month++) {
                for (int part = 0; part < 20; part++) {
                    keys.add(base + "year=" + year + "/month=" + month + "/part-" + (fileId++) + ".parquet");
                }
            }
        }
        FileList compact = assertRoundTrip(base, listOf(base + "**/*.parquet", keys.toArray(new String[0])));
        assertThat(compact, Matchers.instanceOf(DirectoryGroupedFileList.class));
    }

    /**
     * A layout with one file per deeply-nested directory favours the dictionary encoding: whole
     * directory strings share nothing, while the segment dictionary shares the repeated year/month
     * tokens across every file.
     */
    public void testOneFilePerDirectoryPicksDictionary() {
        String base = "s3://b/data/";
        List<String> keys = new ArrayList<>();
        for (int month = 1; month <= 12; month++) {
            for (int day = 1; day <= 28; day++) {
                keys.add(base + "year=2024/month=" + month + "/day=" + day + "/data.parquet");
            }
        }
        FileList compact = assertRoundTrip(base, listOf(base + "**/*.parquet", keys.toArray(new String[0])));
        assertThat(compact, Matchers.instanceOf(DictionaryFileList.class));
        assertEquals(compact.fileCount(), compact.partitionMetadata().rowCount());
    }

    /**
     * Each file's object version survives the directory-grouped encoding: versions are unique per object, so grouping
     * must keep one per file rather than one per directory, or a rewritten file would be read under its neighbour's
     * version.
     */
    public void testVersionsSurviveDirectoryGroupedEncoding() {
        String base = "s3://b/data/";
        List<String> keys = new ArrayList<>();
        int fileId = 0;
        for (int year = 2023; year <= 2024; year++) {
            for (int month = 1; month <= 12; month++) {
                for (int part = 0; part < 20; part++) {
                    keys.add(base + "year=" + year + "/month=" + month + "/part-" + (fileId++) + ".parquet");
                }
            }
        }
        FileList compact = assertRoundTrip(base, versionedListOf(base + "**/*.parquet", keys.toArray(new String[0])));
        assertThat(compact, Matchers.instanceOf(DirectoryGroupedFileList.class));
        assertEquals("etag-0", compact.version(0));
        assertEquals("etag-" + (keys.size() - 1), compact.version(keys.size() - 1));
    }

    /** Each file's object version survives the dictionary encoding, which is the one a deep layout picks. */
    public void testVersionsSurviveDictionaryEncoding() {
        String base = "s3://b/data/";
        List<String> keys = new ArrayList<>();
        for (int month = 1; month <= 12; month++) {
            for (int day = 1; day <= 28; day++) {
                keys.add(base + "year=2024/month=" + month + "/day=" + day + "/data.parquet");
            }
        }
        FileList compact = assertRoundTrip(base, versionedListOf(base + "**/*.parquet", keys.toArray(new String[0])));
        assertThat(compact, Matchers.instanceOf(DictionaryFileList.class));
        assertEquals("etag-" + (keys.size() - 1), compact.version(keys.size() - 1));
    }

    /** A listing whose store reported no versions compacts to a listing with none, and no encoding invents one. */
    public void testUnversionedListingStaysUnversioned() {
        String base = "s3://b/data/";
        List<String> keys = new ArrayList<>();
        for (int month = 1; month <= 12; month++) {
            for (int day = 1; day <= 28; day++) {
                keys.add(base + "year=2024/month=" + month + "/day=" + day + "/data.parquet");
            }
        }
        FileList compact = assertRoundTrip(base, listOf(base + "**/*.parquet", keys.toArray(new String[0])));
        for (int i = 0; i < compact.fileCount(); i++) {
            assertNull("no version at " + i, compact.version(i));
        }
    }

    // ------------------------------------------------------------------
    // Modification-time fidelity (uniform vs per-file)
    // ------------------------------------------------------------------

    /**
     * Files in one directory sharing a modification time exercise the group-collapsed {@code groupMtimes}
     * path; the reconstructed mtime must still equal the listed one.
     */
    public void testUniformMtimesWithinDirectory() {
        String base = "s3://b/data/";
        long mtime = 1_700_000_000_000L;
        GenericFileList raw = listOfMtimes(
            base + "*" + "*/*.parquet",
            new String[] { base + "month=06/a.parquet", base + "month=06/b.parquet" },
            new long[] { mtime, mtime }
        );
        FileList compact = assertRoundTrip(base, raw);
        assertThat(compact, Matchers.instanceOf(DirectoryGroupedFileList.class));
    }

    /**
     * Files in one directory with differing modification times force the per-file mtime array rather than
     * the group collapse; every file's mtime must survive.
     */
    public void testNonUniformMtimesWithinDirectory() {
        String base = "s3://b/data/";
        GenericFileList raw = listOfMtimes(
            base + "*" + "*/*.parquet",
            new String[] { base + "month=06/a.parquet", base + "month=06/b.parquet" },
            new long[] { 1_700_000_000_000L, 1_700_000_050_000L }
        );
        FileList compact = assertRoundTrip(base, raw);
        assertThat(compact, Matchers.instanceOf(DirectoryGroupedFileList.class));
    }

    // ------------------------------------------------------------------
    // Overflow and non-partitioned fall-through
    // ------------------------------------------------------------------

    /**
     * More distinct directories than the group index can hold: the directory-grouped encoding overflows
     * to {@code null}, the dictionary's token table overflows too, and the raw list is returned unchanged.
     */
    public void testDirectoryCountOverflowFallsBackToRaw() {
        String base = "s3://b/data/";
        String[] keys = new String[65536];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = base + "p=" + i + "/f.parquet";
        }
        GenericFileList raw = listOf(base + "*" + "*/*.parquet", keys);
        assertSame(raw, FileListCompactor.compact(base, raw));
    }

    /**
     * Flat files with no partition directories carry no partition metadata, so only the dictionary
     * encoding is built; it must round-trip a leaf that sits directly under the base.
     */
    public void testFlatNonPartitionedListingUsesDictionary() {
        String base = "s3://b/data/";
        FileList compact = assertRoundTrip(base, listOf(base + "*.parquet", base + "a.parquet", base + "b.parquet"));
        assertThat(compact, Matchers.instanceOf(DictionaryFileList.class));
    }

    /** Compaction must copy listing notices onto the compact encoding. */
    public void testCompactPreservesListingWarnings() {
        String base = "s3://b/data/";
        String warning = "partition key [_index] is named [_partition._index]";
        GenericFileList raw = new GenericFileList(
            List.of(
                new StorageEntry(StoragePath.of(base + "a.parquet"), 100L, Instant.EPOCH),
                new StorageEntry(StoragePath.of(base + "b.parquet"), 200L, Instant.EPOCH)
            ),
            base + "*.parquet",
            null,
            List.of(warning)
        );
        FileList compact = assertRoundTrip(base, raw);
        assertThat(compact, Matchers.not(Matchers.instanceOf(GenericFileList.class)));
        assertEquals(List.of(warning), compact.listingWarnings());
    }

    /**
     * Many uniquely-named files in a handful of directories: the dictionary's token table overflows on
     * the distinct leaf names while the directory-grouped encoding (a per-file leaf array, no leaf
     * dictionary) fits — so the grouped encoding is kept even though the dictionary candidate is absent.
     */
    public void testDictionaryOverflowKeepsDirectoryGrouped() {
        String base = "s3://b/data/";
        String[] keys = new String[65536];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = base + "p=" + (i % 2) + "/file-" + i + ".parquet";
        }
        FileList compact = assertRoundTrip(base, listOf(base + "*" + "*/*.parquet", keys));
        assertThat(compact, Matchers.instanceOf(DirectoryGroupedFileList.class));
    }

    // ------------------------------------------------------------------
    // Additional layout fidelity
    // ------------------------------------------------------------------

    /** A percent-escaped sequence in the leaf name (not just a directory) must survive verbatim. */
    public void testPercentEscapedLeafName() {
        String base = "s3://b/data/";
        assertRoundTrip(base, listOf(base + "*" + "*/*.parquet", base + "month=06/a%20b.parquet"));
    }

    /** Three partition levels with many files per leaf directory round-trip through the grouped encoding. */
    public void testThreeLevelPartitionsRoundTrip() {
        String base = "s3://b/data/";
        List<String> keys = new ArrayList<>();
        int fileId = 0;
        for (int day = 1; day <= 3; day++) {
            for (int part = 0; part < 5; part++) {
                keys.add(base + "year=2024/month=06/day=0" + day + "/part-" + (fileId++) + ".parquet");
            }
        }
        assertRoundTrip(base, listOf(base + "**/*.parquet", keys.toArray(new String[0])));
    }

    /**
     * Partition value arrays are planning memory. {@link FileList#estimatedBytes()} stays the listing-cache
     * weight and does not grow with them; {@link FileList#planningBytes()} adds
     * {@link PartitionMetadata#planningBytes()}.
     */
    public void testPlanningBytesAddsPartitionMetadataOnGroupedList() {
        String base = "s3://b/d/";
        GenericFileList raw = listOf(base + "**/*.parquet", base + "year=2024/f1.parquet", base + "year=2024/f2.parquet");
        FileList grouped = FileListCompactor.compact(base, raw);
        assertThat(grouped, Matchers.instanceOf(DirectoryGroupedFileList.class));
        assertFalse(grouped.partitionMetadata().isEmpty());
        // Two files under the same directory share one value row after DGF compaction.
        assertEquals(2, grouped.partitionMetadata().fileCount());
        assertEquals(1, grouped.partitionMetadata().rowCount());
        assertEquals(grouped.estimatedBytes() + grouped.partitionMetadata().planningBytes(), grouped.planningBytes());

        // Same entries with and without partition metadata: estimatedBytes is the listing-cache weight and
        // must not grow when the partition map is attached. planningBytes adds the columnar estimate.
        GenericFileList without = new GenericFileList(raw.files(), raw.originalPattern(), PartitionMetadata.EMPTY);
        GenericFileList with = new GenericFileList(raw.files(), raw.originalPattern(), grouped.partitionMetadata());
        assertEquals(without.estimatedBytes(), with.estimatedBytes());
        assertEquals(without.estimatedBytes(), without.planningBytes());
        assertEquals(with.estimatedBytes() + with.partitionMetadata().planningBytes(), with.planningBytes());
        assertThat(with.planningBytes(), Matchers.greaterThan(with.estimatedBytes()));
    }

    /** Values are looked up by listing position, so metadata covering a different file count must not be attached. */
    public void testListingRejectsMisalignedPartitionMetadata() {
        String base = "s3://b/d/";
        GenericFileList raw = listOf(base + "**/*.parquet", base + "year=2024/f1.parquet", base + "year=2025/f2.parquet");
        PartitionMetadata twoFiles = raw.partitionMetadata();
        List<StorageEntry> oneFile = List.of(raw.files().get(0));
        expectThrows(AssertionError.class, () -> new GenericFileList(oneFile, raw.originalPattern(), twoFiles));
    }

    /** Empty partition metadata adds nothing on top of {@link FileList#estimatedBytes()}. */
    public void testPlanningBytesIgnoresEmptyPartitionMetadata() {
        StorageEntry file = new StorageEntry(StoragePath.of("s3://b/f.parquet"), 100L, Instant.EPOCH);
        GenericFileList emptyMetadata = new GenericFileList(List.of(file), "s3://b/*.parquet", PartitionMetadata.EMPTY);
        assertTrue(emptyMetadata.partitionMetadata().isEmpty());
        assertEquals(emptyMetadata.estimatedBytes(), emptyMetadata.planningBytes());

        GenericFileList noMetadata = new GenericFileList(List.of(file), "s3://b/*.parquet", null);
        assertNull(noMetadata.partitionMetadata());
        assertEquals(noMetadata.estimatedBytes(), noMetadata.planningBytes());
    }

    /**
     * Builds a raw listing with an explicit modification time per file, to drive the uniform / non-uniform
     * modification-time branches deterministically.
     */
    private static GenericFileList listOfMtimes(String pattern, String[] keys, long[] mtimesMillis) {
        List<StorageEntry> entries = new ArrayList<>(keys.length);
        for (int i = 0; i < keys.length; i++) {
            entries.add(new StorageEntry(StoragePath.of(keys[i]), 100L * (i + 1), Instant.ofEpochMilli(mtimesMillis[i])));
        }
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(entries, WarningSinks.FAILING);
        return new GenericFileList(entries, pattern, pm == null || pm.isEmpty() ? null : pm);
    }

    /**
     * Neither compacted encoding carries the truncation flag, and the check keeping a bounded listing out of the
     * shared listing cache reads exactly that flag, so a truncated list must come back uncompacted and unchanged.
     */
    public void testCompactRefusesATruncatedListing() {
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            entries.add(new StorageEntry(StoragePath.of("s3://b/year=2024/f-" + i + ".parquet"), 100L, Instant.EPOCH));
        }
        String pattern = "s3://b/*" + "*/*.parquet";
        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(entries, WarningSinks.FAILING);
        GenericFileList truncated = new GenericFileList(entries, pattern, pm, List.of(), true);
        GenericFileList complete = new GenericFileList(entries, pattern, pm, List.of(), false);

        assertSame("a truncated listing must not be compacted", truncated, FileListCompactor.compact("s3://b/", truncated));
        assertTrue(FileListCompactor.compact("s3://b/", truncated).isTruncated());
        assertFalse("the same listing untruncated is the control", FileListCompactor.compact("s3://b/", complete).isTruncated());
    }

    // ------------------------------------------------------------------
    // Compact binary MD5 versions (ListingVersions)
    // ------------------------------------------------------------------

    private static List<String> allVersionEdgeCases() {
        return List.of(
            "0123456789abcdef0123456789abcdef", // lowercase unquoted
            "\"0123456789abcdef0123456789abcdef\"", // lowercase quoted
            "0123456789ABCDEF0123456789ABCDEF", // uppercase unquoted
            "\"0123456789ABCDEF0123456789ABCDEF\"", // uppercase quoted
            "AbCdEf0123456789aBcDeF0123456789", // mixed-case unquoted (bit 0 upper)
            "\"aBcDeF01234567890123456789abcdeF\"", // mixed-case quoted (bit 31 upper)
            "00000000000000000000000000000000", // all-zero unquoted
            "\"12345678901234567890123456789012\"", // digits-only quoted
            "", // empty string
            "0123456789abcdef0123456789abcdef-5", // S3 multipart unquoted
            "\"0123456789abcdef0123456789abcdef-5\"", // S3 multipart quoted
            "W/\"0123456789abcdef0123456789abcdef\"", // weak ETag
            "1B2M2Y8AsgTpgAmY7PhCfg==", // base64 ETag
            "1700000000000123", // GCS decimal generation
            "\"0x8DC123456789ABC\"", // Azure quoted hex ETag
            "\"0123456789abcdef0123456789abcdef", // mismatched leading quote
            "0123456789abcdef0123456789abcdef\"", // mismatched trailing quote
            "0123456789abcdef0123456789abcde\uFF41", // fullwidth 'ａ' lookalike
            "0123456789abcdef0123456789abcde\uFF10", // fullwidth '０' lookalike
            "0123456789abcdef0123456789abcde\uFF21", // fullwidth 'Ａ' lookalike
            "0123456789abcdef0123456789abcde\u0660" // Arabic-Indic '٠' lookalike
        );
    }

    private static List<StorageEntry> entriesWithVersions(String base, boolean partitioned, List<String> versions) {
        Instant mtime = Instant.ofEpochMilli(1_700_000_000_000L);
        List<StorageEntry> entries = new ArrayList<>(versions.size());
        for (int i = 0; i < versions.size(); i++) {
            String path = partitioned
                ? base + "year=2024/month=0" + (1 + (i % 2)) + "/part-" + i + ".parquet"
                : base + "year=2024/month=" + (1 + (i / 1)) + "/day=" + (1 + (i % 28)) + "/data.parquet";
            entries.add(new StorageEntry(StoragePath.of(path), 100L + i, mtime, versions.get(i)));
        }
        return entries;
    }

    public void testAllVersionSpellingsRoundTripInBothCompactEncodings() {
        List<String> versions = new ArrayList<>();
        versions.add(null);
        versions.addAll(allVersionEdgeCases());
        // Pad with dense lowercase MD5 entries so the packed layout wins over raw String[].
        for (int i = 0; i < 64; i++) {
            versions.add(String.format(Locale.ROOT, "%032x", i + 1));
        }

        String base = "s3://b/data/";
        // 1. Directory-grouped encoding
        List<StorageEntry> groupedEntries = entriesWithVersions(base, true, versions);
        PartitionMetadata groupedPm = HivePartitionDetector.INSTANCE.detect(groupedEntries, WarningSinks.FAILING);
        GenericFileList groupedRaw = new GenericFileList(groupedEntries, base + "**/*.parquet", groupedPm);
        FileList grouped = assertRoundTrip(base, groupedRaw);
        assertThat(grouped, Matchers.instanceOf(DirectoryGroupedFileList.class));
        assertEquals(groupedRaw.fileSetFingerprint(), grouped.fileSetFingerprint());

        // 2. Dictionary encoding (one file per unique directory)
        List<StorageEntry> dictEntries = entriesWithVersions(base, false, versions);
        PartitionMetadata dictPm = HivePartitionDetector.INSTANCE.detect(dictEntries, WarningSinks.FAILING);
        GenericFileList dictRaw = new GenericFileList(dictEntries, base + "**/*.parquet", dictPm);
        FileList dict = assertRoundTrip(base, dictRaw);
        assertThat(dict, Matchers.instanceOf(DictionaryFileList.class));
        assertEquals(dictRaw.fileSetFingerprint(), dict.fileSetFingerprint());

        // Packed layout should activate for both and allocate fresh strings (never memoized/interned).
        ListingVersions lv = ListingVersions.from(groupedEntries);
        assertNotNull(lv);
        assertTrue(lv.isPacked());
        assertTrue(lv.hasOpaqueExceptions());
        assertTrue(lv.hasMixedCaseExceptions());
        assertTrue(lv.matches(groupedEntries));
        assertNotSame(lv.version(1), lv.version(1));
        assertEquals(versions.get(1), lv.version(1));
        // Null stays null.
        assertNull(lv.version(0));
        // Verify exact packed weight including sparse opaque and mixed-case arrays.
        long expectedOpaqueStrBytes = 0;
        for (int i = 0; i < lv.opaqueCount(); i++) {
            expectedOpaqueStrBytes += RamUsageEstimator.sizeOf(lv.opaqueValueAt(i));
        }
        int n = versions.size();
        long expectedPacked = RamUsageEstimator.shallowSizeOfInstance(ListingVersions.class) + RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) n
        ) + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) n * ListingVersions.MD5_BYTES)
            + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) lv.opaqueCount() * Integer.BYTES)
            + RamUsageEstimator.alignObjectSize(
                RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) lv.opaqueCount() * RamUsageEstimator.NUM_BYTES_OBJECT_REF
            ) + expectedOpaqueStrBytes + RamUsageEstimator.alignObjectSize(
                RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) lv.mixedCount() * Integer.BYTES
            ) + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) lv.mixedCount() * Integer.BYTES);
        assertEquals(expectedPacked, lv.ramBytesUsed());
    }

    public void testDense100kMd5SizingAndPlanningBytes() {
        int count = 100_000;
        String base = "s3://b/data/";
        Instant mtime = Instant.ofEpochMilli(1_700_000_000_000L);
        List<StorageEntry> versionedEntries = new ArrayList<>(count);
        List<StorageEntry> unversionedEntries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String path = base + "year=2024/month=0" + (1 + (i % 9)) + "/part-" + i + ".parquet";
            String etag = String.format(Locale.ROOT, "%032x", i);
            versionedEntries.add(new StorageEntry(StoragePath.of(path), 100L + i, mtime, etag));
            unversionedEntries.add(new StorageEntry(StoragePath.of(path), 100L + i, mtime, null));
        }

        ListingVersions packed = ListingVersions.from(versionedEntries);
        assertNotNull(packed);
        assertTrue(packed.isPacked());
        assertFalse(packed.hasOpaqueExceptions());
        assertFalse(packed.hasMixedCaseExceptions());
        long expectedArrays = RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) count) + RamUsageEstimator
            .alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) count * ListingVersions.MD5_BYTES);
        long expectedTotal = RamUsageEstimator.shallowSizeOfInstance(ListingVersions.class) + expectedArrays;
        assertEquals(expectedTotal, packed.ramBytesUsed());
        // Verify spot round-trip including non-interned reconstruction.
        for (int idx : new int[] { 0, 1, 42, 50_000, count - 1 }) {
            String expected = versionedEntries.get(idx).version();
            String first = packed.version(idx);
            String second = packed.version(idx);
            assertEquals(expected, first);
            assertEquals(expected, second);
            assertNotSame(first, second);
        }

        // All-null versions produce null helper and zero version weight.
        assertNull(ListingVersions.from(unversionedEntries));

        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(versionedEntries, WarningSinks.FAILING);
        GenericFileList rawVersioned = new GenericFileList(versionedEntries, base + "**/*.parquet", pm);
        GenericFileList rawUnversioned = new GenericFileList(unversionedEntries, base + "**/*.parquet", pm);
        FileList compactVersioned = FileListCompactor.compact(base, rawVersioned);
        FileList compactUnversioned = FileListCompactor.compact(base, rawUnversioned);
        assertThat(compactVersioned, Matchers.instanceOf(DirectoryGroupedFileList.class));
        assertThat(compactUnversioned, Matchers.instanceOf(DirectoryGroupedFileList.class));
        assertEquals(compactUnversioned.fileSetFingerprint(), compactVersioned.fileSetFingerprint());
        assertEquals(packed.ramBytesUsed(), compactVersioned.estimatedBytes() - compactUnversioned.estimatedBytes());
        assertEquals(
            compactVersioned.partitionMetadata().planningBytes(),
            compactVersioned.planningBytes() - compactVersioned.estimatedBytes()
        );
        // Resolver planning floor charge matches raw listing per-entry floor and dominates compact planningBytes.
        long floorCharge = count * FileList.LISTING_BYTES_PER_ENTRY;
        assertEquals(floorCharge, Math.max(floorCharge, compactVersioned.planningBytes()));
        assertEquals(rawVersioned.estimatedBytes(), floorCharge + 64L);
    }

    public void testOpaqueDominatedAndAllOpaqueFallBackToRaw() {
        String base = "s3://b/data/";
        List<String> allOpaque = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            allOpaque.add("1700000000000" + i);
        }
        List<StorageEntry> allOpaqueEntries = entriesWithVersions(base, true, allOpaque);
        ListingVersions rawAllOpaque = ListingVersions.from(allOpaqueEntries);
        assertNotNull(rawAllOpaque);
        assertFalse("all-opaque must fall back to raw String[]", rawAllOpaque.isPacked());
        assertTrue(rawAllOpaque.matches(allOpaqueEntries));
        long expectedRawAllOpaque = RamUsageEstimator.shallowSizeOfInstance(ListingVersions.class) + RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) allOpaque.size() * RamUsageEstimator.NUM_BYTES_OBJECT_REF
        );
        for (String s : allOpaque) {
            expectedRawAllOpaque += RamUsageEstimator.sizeOf(s);
        }
        assertEquals(expectedRawAllOpaque, rawAllOpaque.ramBytesUsed());
        for (int i = 0; i < allOpaque.size(); i++) {
            assertEquals(allOpaque.get(i), rawAllOpaque.version(i));
        }

        // Opaque-dominated mix (90% multipart opaque, 10% MD5) must also fall back to raw String[].
        List<String> mostlyOpaque = new ArrayList<>();
        for (int i = 0; i < 90; i++) {
            mostlyOpaque.add(String.format(Locale.ROOT, "%032x-%d", i, i));
        }
        for (int i = 0; i < 10; i++) {
            mostlyOpaque.add(String.format(Locale.ROOT, "%032x", i));
        }
        List<StorageEntry> mostlyOpaqueEntries = entriesWithVersions(base, true, mostlyOpaque);
        ListingVersions rawMostlyOpaque = ListingVersions.from(mostlyOpaqueEntries);
        assertNotNull(rawMostlyOpaque);
        assertFalse("opaque-dominated mix must fall back to raw String[]", rawMostlyOpaque.isPacked());
        for (int i = 0; i < mostlyOpaque.size(); i++) {
            assertEquals(mostlyOpaque.get(i), rawMostlyOpaque.version(i));
        }
    }
}
