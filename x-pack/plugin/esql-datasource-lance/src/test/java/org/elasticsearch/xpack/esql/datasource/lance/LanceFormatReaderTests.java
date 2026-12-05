/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.LoadFromPageEvaluator;
import org.elasticsearch.compute.operator.FilterOperator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.http.local.LocalStorageProvider;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class LanceFormatReaderTests extends ESTestCase {

    public void testEsFilterOnProjectedLanceBlocks() throws Exception {
        Path dataset = Files.createDirectory(createTempDir().resolve("sample.lance"));
        Path versions = Files.createDirectory(dataset.resolve("_versions"));
        Path data = Files.createDirectory(dataset.resolve("data"));
        copy("sample.lance/_versions/1.manifest", versions.resolve("1.manifest"));
        for (var fragment : LanceScanTests.version(2).fragments()) {
            copy("sample.lance/data/" + fragment.file(), data.resolve(fragment.file()));
        }
        try (var storage = new LocalStorageProvider()) {
            StoragePath root = StoragePath.of(dataset.toUri().toString());
            StoragePath old = LanceSnapshots.resolve(root, storage, Map.of(), () -> {});
            copy("sample.lance/_versions/2.manifest", versions.resolve("2.manifest"));
            StoragePath latest = LanceSnapshots.resolve(root, storage, Map.of(), () -> {});
            assertEquals(old, LanceSnapshots.resolve(root, storage, Map.of("lance_version", 1), () -> {}));
            assertThrows(IOException.class, () -> LanceSnapshots.resolve(root, storage, Map.of("lance_version", 3), () -> {}));
            assertEquals("1.manifest", old.objectName());
            assertEquals("2.manifest", latest.objectName());

            var blocks = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, storage::newObject);
            for (StoragePath pin : List.of(old, latest)) {
                var object = storage.newObject(pin);
                try (Closeable closeObject = object::close) {
                    assertEquals(pin.equals(old) ? 1 : 2, reader.discoverSplitRanges(object).size());
                }
                List<Integer> selected = new ArrayList<>();
                try (
                    var pages = reader.read(storage.newObject(pin), FormatReadContext.of(List.of("active", "seq"), 2));
                    var filter = new FilterOperator(new LoadFromPageEvaluator.Factory(0).get(null))
                ) {
                    while (pages.hasNext()) {
                        filter.addInput(pages.next());
                        Page out = filter.getOutput();
                        if (out != null) {
                            try {
                                IntBlock seq = out.getBlock(1);
                                for (int i = 0; i < out.getPositionCount(); i++) {
                                    selected.add(seq.getInt(seq.getFirstValueIndex(i)));
                                }
                            } finally {
                                out.releaseBlocks();
                            }
                        }
                    }
                }
                assertEquals(pin.equals(old) ? List.of(1, 4) : List.of(1, 4, 6), selected);
            }
        }
    }

    /** Independent splits may execute out of order but must keep snapshot-wide row positions and nullable values. */
    public void testFragmentSplitsOpenOnlyTheirDataAndPreserveRowPositions() throws Exception {
        Path dataset = sample();
        try (var storage = new LocalStorageProvider()) {
            var opened = new ArrayList<String>();
            var blocks = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, path -> {
                opened.add(path.objectName());
                return storage.newObject(path);
            });
            var object = storage.newObject(StoragePath.of(dataset.resolve("_versions/2.manifest").toUri().toString()));
            try (Closeable closeObject = object::close) {
                var ranges = reader.discoverSplitRanges(object);
                assertEquals(2, ranges.size());
                assertTrue(ranges.getFirst().offset() + ranges.getFirst().length() <= ranges.getLast().offset());
                var seq = new ArrayList<Integer>();
                for (int split : List.of(1, 0)) {
                    var range = ranges.get(split);
                    var context = new RangeReadContext(
                        List.of("seq", "_rowPosition", "id"),
                        2,
                        range.offset(),
                        range.offset() + range.length(),
                        List.of(),
                        ErrorPolicy.STRICT
                    );
                    try (var pages = reader.readRange(object, context)) {
                        while (pages.hasNext()) {
                            Page page = pages.next();
                            try {
                                IntBlock values = page.getBlock(0);
                                LongBlock positions = page.getBlock(1);
                                LongBlock ids = page.getBlock(2);
                                for (int row = 0; row < page.getPositionCount(); row++) {
                                    int value = values.getInt(values.getFirstValueIndex(row));
                                    seq.add(value);
                                    assertEquals(value - 1L, positions.getLong(positions.getFirstValueIndex(row)));
                                    assertEquals(value == 2, ids.isNull(row));
                                    if (value != 2) {
                                        assertEquals(value + 9L, ids.getLong(ids.getFirstValueIndex(row)));
                                    }
                                }
                            } finally {
                                page.releaseBlocks();
                            }
                        }
                    }
                    assertEquals(2 - split, opened.size());
                    assertEquals(LanceScanTests.version(2).fragments().get(split).file(), opened.getLast());
                }
                assertEquals(List.of(5, 6, 7, 1, 2, 3, 4), seq);
            }
        }
    }

    public void testRangeCountsLimitsAndInvalidBoundaries() throws Exception {
        Path dataset = sample();
        try (var storage = new LocalStorageProvider()) {
            var reader = new LanceFormatReader(null, path -> { throw new AssertionError("Count must not open " + path); });
            var object = storage.newObject(StoragePath.of(dataset.resolve("_versions/2.manifest").toUri().toString()));
            try (Closeable closeObject = object::close) {
                var ranges = reader.discoverSplitRanges(object);
                for (int split = 0; split < ranges.size(); split++) {
                    var range = ranges.get(split);
                    for (int limit : List.of(-1, 0, 1)) {
                        var context = new RangeReadContext(
                            List.of(),
                            2,
                            range.offset(),
                            range.offset() + range.length(),
                            List.of(),
                            ErrorPolicy.STRICT,
                            null,
                            limit
                        );
                        int count = 0;
                        try (var pages = reader.readRange(object, context)) {
                            while (pages.hasNext()) {
                                Page page = pages.next();
                                assertEquals(0, page.getBlockCount());
                                count += page.getPositionCount();
                                page.releaseBlocks();
                            }
                        }
                        assertEquals(limit == -1 ? (split == 0 ? 4 : 3) : limit, count);
                    }
                }
                long start = ranges.getFirst().offset();
                long end = start + ranges.getFirst().length();
                for (long[] bounds : List.of(
                    new long[] { -1, end },
                    new long[] { end, start },
                    new long[] { 0, object.length() + 1 },
                    new long[] { start + 1, end },
                    new long[] { start, end - 1 }
                )) {
                    assertThrows(
                        IOException.class,
                        () -> reader.readRange(
                            object,
                            new RangeReadContext(List.of(), 2, bounds[0], bounds[1], List.of(), ErrorPolicy.STRICT)
                        )
                    );
                }
            }
        }
    }

    public void testSplitDiscoveryRejectsDeletesAndAcceptsEmptySnapshot() throws Exception {
        Path versions = Files.createDirectories(createTempDir().resolve("_versions"));
        copy("deleted.manifest", versions.resolve("3.manifest"));
        copy("empty.manifest", versions.resolve("1.manifest"));
        try (var storage = new LocalStorageProvider()) {
            var reader = new LanceFormatReader(null, storage::newObject);
            var deleted = storage.newObject(StoragePath.of(versions.resolve("3.manifest").toUri().toString()));
            var empty = storage.newObject(StoragePath.of(versions.resolve("1.manifest").toUri().toString()));
            try (Closeable closeDeleted = deleted::close; Closeable closeEmpty = empty::close) {
                assertThrows(IOException.class, () -> reader.discoverSplitRanges(deleted));
                assertTrue(reader.discoverSplitRanges(empty).isEmpty());
                try (
                    var pages = reader.readRange(
                        empty,
                        new RangeReadContext(List.of(), 2, 0, empty.length(), List.of(), ErrorPolicy.STRICT)
                    )
                ) {
                    assertFalse(pages.hasNext());
                }
            }
        }
    }

    private Path sample() throws IOException {
        Path dataset = Files.createDirectory(createTempDir().resolve("sample.lance"));
        Path versions = Files.createDirectory(dataset.resolve("_versions"));
        Path data = Files.createDirectory(dataset.resolve("data"));
        copy("sample.lance/_versions/2.manifest", versions.resolve("2.manifest"));
        for (var fragment : LanceScanTests.version(2).fragments()) {
            copy("sample.lance/data/" + fragment.file(), data.resolve(fragment.file()));
        }
        return dataset;
    }

    public void testInvertedVersionNamesAndNoWildcardScans() throws Exception {
        Path dataset = Files.createDirectory(createTempDir().resolve("v2.lance"));
        Path versions = Files.createDirectory(dataset.resolve("_versions"));
        copy("sample.lance/_versions/1.manifest", versions.resolve("18446744073709551614.manifest"));
        copy("sample.lance/_versions/2.manifest", versions.resolve("18446744073709551613.manifest"));
        Files.createFile(versions.resolve("inprogress.manifest"));
        try (var storage = new LocalStorageProvider()) {
            StoragePath root = StoragePath.of(dataset.toUri().toString());
            StoragePath selected = LanceSnapshots.resolve(root, storage, Map.of(), () -> {});
            assertEquals(2L, LanceSnapshots.version(selected));
            assertThrows(
                IOException.class,
                () -> LanceSnapshots.resolve(root.appendPath("_versions/*.manifest"), storage, Map.of(), () -> {})
            );
        }
    }

    /** Blob-store listings can include descendants even when the caller asks for immediate children. */
    public void testSnapshotSelectionIgnoresNestedManifests() throws Exception {
        Path dataset = sample();
        Path versions = dataset.resolve("_versions");
        copy("sample.lance/_versions/1.manifest", versions.resolve("1.manifest"));
        Path archive = Files.createDirectory(versions.resolve("archive"));
        copy("deleted.manifest", archive.resolve("3.manifest"));
        copy("sample.lance/_versions/2.manifest", archive.resolve("18446744073709551613.manifest"));
        var local = new LocalStorageProvider();
        try (var storage = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return local;
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                // Reuse real files while reproducing S3StorageProvider's recursive prefix listing contract.
                return local.listObjects(prefix, true);
            }

            @Override
            public void close() throws IOException {
                local.close();
            }
        }) {
            String path = StoragePath.ofLocalPath(dataset).path();
            for (String uri : List.of("file://" + path + "/", "file://localhost" + path + "/", "file://" + path + "//")) {
                StoragePath root = StoragePath.of(uri);
                assertEquals(root.appendPath("_versions/2.manifest"), LanceSnapshots.resolve(root, storage, Map.of(), () -> {}));
                assertEquals(
                    root.appendPath("_versions/1.manifest"),
                    LanceSnapshots.resolve(root, storage, Map.of("lance_version", 1), () -> {})
                );
                assertThrows(IOException.class, () -> LanceSnapshots.resolve(root, storage, Map.of("lance_version", 3), () -> {}));
            }
        }
    }

    private static void copy(String fixture, Path target) throws IOException {
        try (InputStream stream = LanceFormatReaderTests.class.getResourceAsStream("/lance/" + fixture)) {
            if (stream == null) {
                throw new IOException("Missing fixture [" + fixture + "]");
            }
            Files.copy(stream, target);
        }
    }
}
