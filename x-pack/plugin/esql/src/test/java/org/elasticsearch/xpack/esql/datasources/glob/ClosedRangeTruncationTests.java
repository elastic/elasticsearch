/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.PartitionConfig;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.Operator;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import static org.elasticsearch.xpack.esql.datasources.glob.GlobExpander.doExpandGlob;

/**
 * {@code expand} accepts a bounded glob with filter hints. These tests call
 * {@link GlobExpander#doExpandGlob} to inspect the one pass a bounded listing gets.
 */
public class ClosedRangeTruncationTests extends ESTestCase {

    private static final PartitionFilterHint YEAR_2025 = new PartitionFilterHint("year", Operator.EQUALS, List.of(2025));

    /**
     * Closed-range (value-filter) rejects do not consume {@code maxFiles}. Ten out-of-range years with
     * bound 3 drain the whole listing and keep one schema anchor instead of a truncated empty set. A bare
     * {@code *} level binds {@code year} the same way.
     */
    public void testClosedRangeOnTruncatedListingStaysTruncatedWhenEmpty() throws IOException {
        for (String glob : List.of("s3://bucket/data/year=*/*.parquet", "s3://bucket/data/*/*.parquet")) {
            FileList result = expandClosedRange(glob);
            assertEquals(1, result.fileCount());
            assertTrue(result.isInferenceAnchor());
            assertFalse(result.isTruncated());
        }
    }

    /**
     * A glob with no bare {@code *} level and no {@code key=} segment does not bind {@code year} in the drain;
     * the closed-range post-filter drops the out-of-range files afterwards. They do not consume {@code maxFiles}
     * either: the drain sets each full batch aside and reads on, so the miss is conclusive and one schema anchor
     * is kept instead of a truncated empty set nothing would list again.
     */
    public void testClosedRangePostFilterRejectsDoNotConsumeTheBound() throws IOException {
        FileList result = expandClosedRange("s3://bucket/data/y*/*.parquet");
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertFalse(result.isTruncated());
    }

    /**
     * A value prune that is not proven puts the dropped files back in listing order and only up to the bound, so
     * the listing is the front an unpruned one returns. {@code region} is an integer over the one kept file and a
     * keyword over all three, so {@code year == 2025} is not trusted; the bounded listing must not answer to a
     * discovery cap of two for the files past its bound.
     */
    public void testUntrustedPruneOnBoundedListingPutsBackOnlyUpToTheBound() throws IOException {
        for (String glob : List.of("s3://bucket/data/year=*/region=*/*.parquet", "s3://bucket/data/*/*/*.parquet")) {
            assertPutBackStopsAtTheBound(glob, "year=2024/region=us/a", "year=2024/region=us/b", "year=2025/region=01/c");
        }
    }

    /** A provider with no key-order guarantee keeps its own order when an untrusted prune is put back. */
    public void testUntrustedPrunePutsBackInProviderOrder() throws IOException {
        String glob = "s3://bucket/data/*/*/*.parquet";
        List<StorageEntry> entries = List.of(
            entry("s3://bucket/data/year=2024/region=us/z.parquet"),
            entry("s3://bucket/data/year=2025/region=01/a.parquet"),
            entry("s3://bucket/data/year=2024/region=us/b.parquet")
        );
        FileList result = expand(glob, entries, List.of(YEAR_2025), 2, 2);
        assertFiles(glob, entries.subList(0, 2), result);
        assertTrue(result.isTruncated());
    }

    /** Same when the prune kept nothing: the stray {@code us} folder voids detection, so no anchor is proven. */
    public void testUntrustedAllPrunedBoundedListingPutsBackOnlyUpToTheBound() throws IOException {
        assertPutBackStopsAtTheBound("s3://bucket/data/*/*/*.parquet", "year=2024/region=us/a", "year=2024/region=us/b", "year=2024/us/c");
    }

    /**
     * A dropped file the {@code _file.size} hint rejects takes no slot of the put-back and does not truncate it:
     * only {@code b} (kept) and {@code c} (dropped) are of size 100, so a bound of two holds the whole listing.
     */
    public void testUntrustedPutBackSkipsFilesTheFileHintsDrop() throws IOException {
        String glob = "s3://bucket/data/*/*/*.parquet";
        List<StorageEntry> entries = List.of(
            entry("s3://bucket/data/year=2024/region=us/a.parquet", 1),
            entry("s3://bucket/data/year=2025/region=01/b.parquet"),
            entry("s3://bucket/data/year=2026/region=us/c.parquet"),
            entry("s3://bucket/data/year=2027/region=us/d.parquet", 1)
        );
        PartitionFilterHint size = new PartitionFilterHint("_file.size", Operator.GREATER_THAN_OR_EQUAL, List.of(100L));
        List<PartitionFilterHint> hints = List.of(YEAR_2025, size);

        FileList whole = expand(glob, entries, hints, 2, 2);
        assertFiles(glob, entries.subList(1, 3), whole);
        assertFalse(whole.isTruncated());

        FileList bounded = expand(glob, entries, hints, 2, 1);
        assertFiles(glob, entries.subList(1, 2), bounded);
        assertTrue(bounded.isTruncated());
    }

    private static void assertPutBackStopsAtTheBound(String glob, String... files) throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (String file : files) {
            entries.add(entry("s3://bucket/data/" + file + ".parquet"));
        }
        for (int bound = 1; bound < files.length; bound++) {
            FileList result = expand(glob, entries, List.of(YEAR_2025), 2, bound);
            assertFiles(glob, entries.subList(0, bound), result);
            assertTrue(glob, result.isTruncated());
        }
        FileList all = expand(glob, entries, List.of(YEAR_2025), files.length, files.length);
        assertFiles(glob, entries, all);
        assertFalse("the bound left nothing out", all.isTruncated());
    }

    private static void assertFiles(String message, List<StorageEntry> expected, FileList result) {
        assertEquals(message, expected.size(), result.fileCount());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(message, expected.get(i).path().toString(), result.path(i).toString());
        }
    }

    private static FileList expandClosedRange(String glob) throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int year = 1990; year < 2000; year++) {
            entries.add(entry("s3://bucket/data/year=" + year + "/a.parquet"));
        }
        List<PartitionFilterHint> hints = List.of(
            new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(2024)),
            new PartitionFilterHint("year", Operator.LESS_THAN_OR_EQUAL, List.of(2026))
        );
        return expand(glob, entries, hints, Integer.MAX_VALUE, 3);
    }

    private static StorageEntry entry(String path) {
        return entry(path, 100);
    }

    private static StorageEntry entry(String path, long length) {
        return new StorageEntry(StoragePath.of(path), length, Instant.EPOCH);
    }

    private static FileList expand(
        String glob,
        List<StorageEntry> entries,
        List<PartitionFilterHint> hints,
        int maxDiscovered,
        int maxFiles
    ) throws IOException {
        return doExpandGlob(
            glob,
            new FixedListing(entries),
            hints,
            PartitionConfig.fromConfig(Map.of()),
            maxDiscovered,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ExclusionConfig.fromConfig(Map.of()).compile(),
            FileOrderConfig.DEFAULT,
            new ListingExtents(maxFiles),
            PlanningMemory.NONE
        );
    }

    private static final class FixedListing implements StorageProvider {
        private final List<StorageEntry> entries;

        private FixedListing(List<StorageEntry> entries) {
            this.entries = entries;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            Iterator<StorageEntry> it = entries.iterator();
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    if (it.hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null;
        }

        @Override
        public boolean exists(StoragePath path) {
            return false;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }
}
