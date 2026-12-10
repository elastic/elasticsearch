/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ConstantNullBlock;
import org.elasticsearch.compute.data.DirectBytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.LoadFromPageEvaluator;
import org.elasticsearch.compute.operator.FilterOperator;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.http.local.LocalStorageProvider;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.NodeByteBudgetService;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.ParsedFooterCache;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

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
            var observedLengths = new ArrayList<Long>();
            var blocks = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, (path, knownLength) -> {
                opened.add(path.objectName());
                observedLengths.add(knownLength);
                return knownLength >= 0 ? storage.newObject(path, knownLength) : storage.newObject(path);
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
                    assertTrue(observedLengths.getLast() >= 40L);
                }
                assertEquals(List.of(5, 6, 7, 1, 2, 3, 4), seq);
            }
        }
    }

    public void testRangeCountsLimitsAndInvalidBoundaries() throws Exception {
        Path dataset = sample();
        try (var storage = new LocalStorageProvider()) {
            var reader = new LanceFormatReader(null, (path, knownLength) -> { throw new AssertionError("Count must not open " + path); });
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

    public void testParsedManifestCacheSharesAcrossSplitsAndInvalidatesOnVersionChange() throws Exception {
        Path dataset = sample();
        try (var storage = new LocalStorageProvider()) {
            var cache = new ParsedFooterCache<LanceManifest>(1024 * 1024, TimeValue.timeValueMinutes(5), LanceManifest::estimatedBytes);
            var reads = new AtomicInteger();
            var blocks = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, storage::newObject, cache);

            StorageObject raw = storage.newObject(StoragePath.of(dataset.resolve("_versions/2.manifest").toUri().toString()));
            try (Closeable closeRaw = raw::close) {
                StorageObject v1Obj = countingVersionedObject(raw, "etag-1", reads);
                assertNull(reader.cachedSplitRanges(v1Obj));
                assertEquals(8, reader.metadata(v1Obj).schema().size());
                int readsAfterFirstLoad = reads.get();
                assertEquals("Manifest should open in a single coalesced tail read", 1, readsAfterFirstLoad);

                var cachedRanges = reader.cachedSplitRanges(v1Obj);
                assertNotNull(cachedRanges);
                assertEquals(2, cachedRanges.size());
                assertEquals(readsAfterFirstLoad, reads.get());

                assertEquals(cachedRanges, reader.discoverSplitRanges(v1Obj));
                assertEquals(readsAfterFirstLoad, reads.get());

                for (var range : cachedRanges) {
                    var ctx = new RangeReadContext(
                        List.of("seq"),
                        2,
                        range.offset(),
                        range.offset() + range.length(),
                        List.of(),
                        ErrorPolicy.STRICT
                    );
                    try (var pages = reader.readRange(v1Obj, ctx)) {
                        while (pages.hasNext()) {
                            pages.next().releaseBlocks();
                        }
                    }
                }
                assertEquals("Subsequent split discovery and range reads must reuse the cached manifest", readsAfterFirstLoad, reads.get());

                StorageObject changedVersion = countingVersionedObject(raw, "etag-2", reads);
                assertNull(reader.cachedSplitRanges(changedVersion));
                assertEquals(2, reader.discoverSplitRanges(changedVersion).size());
                assertEquals(readsAfterFirstLoad + 1, reads.get());
            }
        }
    }

    public void testCircuitBreakerTracksRetainedDictionariesAndTripsWhenExceeded() throws Exception {
        Path dataset = Files.createDirectory(createTempDir().resolve("large22.lance"));
        Path versions = Files.createDirectory(dataset.resolve("_versions"));
        Path data = Files.createDirectory(dataset.resolve("data"));
        copy("large22.lance/_versions/18446744073709551614.manifest", versions.resolve("18446744073709551614.manifest"));
        var manifest = LanceManifest.open(LanceScanTests.resource("large22.lance/_versions/18446744073709551614.manifest"));
        for (var fragment : manifest.fragments()) {
            copy("large22.lance/data/" + fragment.file(), data.resolve(fragment.file()));
        }
        try (var storage = new LocalStorageProvider()) {
            StoragePath manifestPath = StoragePath.of(versions.resolve("18446744073709551614.manifest").toUri().toString());
            var tracking = new TrackingCircuitBreaker();
            var blocks = new BlockFactory(tracking, BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, storage::newObject);
            try (var pages = reader.read(storage.newObject(manifestPath), FormatReadContext.of(List.of("model", "id"), 256))) {
                assertTrue(pages.hasNext());
                pages.next().releaseBlocks();
                assertTrue("Active page dictionary and chunk should stay charged until closed or consumed", tracking.getUsed() > 0);
            }
            assertTrue(tracking.wasCalled());
            assertTrue(tracking.peak() > 0);
            assertEquals("All breaker charges must be released on scan completion/close", 0L, tracking.getUsed());

            var tight = new TrackingCircuitBreaker(32L);
            var tightReader = new LanceFormatReader(new BlockFactory(tight, BigArrays.NON_RECYCLING_INSTANCE), storage::newObject);
            assertThrows(CircuitBreakingException.class, () -> {
                try (var pages = tightReader.read(storage.newObject(manifestPath), FormatReadContext.of(List.of("model", "id"), 256))) {
                    while (pages.hasNext()) {
                        pages.next().releaseBlocks();
                    }
                }
            });
            assertEquals("Tripped scan must leave zero leaked bytes on the breaker", 0L, tight.getUsed());
        }
    }

    public void testFragmentSizeMismatchFailsExplicitly() throws Exception {
        Path dataset = sample();
        try (var storage = new LocalStorageProvider()) {
            var blocks = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);
            AtomicLong badSize = new AtomicLong();
            var reader = new LanceFormatReader(blocks, (path, knownLength) -> {
                badSize.set(knownLength);
                StorageObject delegate = storage.newObject(path);
                return new StorageObject() {
                    @Override
                    public StorageIdentity storageIdentity() {
                        return delegate.storageIdentity();
                    }

                    @Override
                    public InputStream newStream(long position, long length) throws IOException {
                        return delegate.newStream(position, length);
                    }

                    @Override
                    public long length() throws IOException {
                        return delegate.length() + 8;
                    }

                    @Override
                    public Instant lastModified() throws IOException {
                        return delegate.lastModified();
                    }

                    @Override
                    public boolean exists() throws IOException {
                        return delegate.exists();
                    }

                    @Override
                    public StoragePath path() {
                        return delegate.path();
                    }

                    @Override
                    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                        delegate.attachMetrics(metrics, scheme);
                    }
                };
            });
            StorageObject manifest = storage.newObject(StoragePath.of(dataset.resolve("_versions/2.manifest").toUri().toString()));
            try (Closeable closeManifest = manifest::close) {
                RuntimeException error = assertThrows(RuntimeException.class, () -> {
                    try (var pages = reader.read(manifest, FormatReadContext.of(List.of("seq"), 2))) {
                        pages.next().releaseBlocks();
                    }
                });
                assertTrue(badSize.get() >= 40L);
                assertNotNull(error.getCause());
                assertTrue(error.getCause().getMessage().contains("size differs"));
            }
        }
    }

    /**
     * M-2: Dense string dictionaries emit zero-copy OrdinalBytesRefBlocks over one shared DirectBytesRefVector,
     * constant/all-null pages emit O(1) ConstantBlocks, non-null UTF-8 mini-blocks emit DirectBytesRefVectors
     * (compacted when sliced), and blocks survive out-of-order iterator close without leaking breaker bytes.
     */
    public void testZeroCopyOrdinalConstantAndDirectBlocksAndOutOfOrderClose() throws Exception {
        Path largeDir = stageFixture("large22.lance", "18446744073709551614.manifest");
        Path dictDir = stageFixture("dict22.lance", "18446744073709551614.manifest");
        Path v22Dir = stageFixture("v22.lance", "18446744073709551614.manifest");
        try (var storage = new LocalStorageProvider()) {
            var tracking = new TrackingCircuitBreaker();
            var blocks = new BlockFactory(tracking, BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, storage::newObject);

            StoragePath largeManifest = StoragePath.of(largeDir.resolve("_versions/18446744073709551614.manifest").toUri().toString());
            Page first;
            Page second;
            try (var pages = reader.read(storage.newObject(largeManifest), FormatReadContext.of(List.of("model", "id"), 256))) {
                first = pages.next();
                second = pages.next();
                assertTrue(first.getBlock(0) instanceof OrdinalBytesRefBlock);
                assertTrue(second.getBlock(0) instanceof OrdinalBytesRefBlock);
                OrdinalBytesRefBlock ord1 = (OrdinalBytesRefBlock) first.getBlock(0);
                OrdinalBytesRefBlock ord2 = (OrdinalBytesRefBlock) second.getBlock(0);
                assertTrue(ord1.getDictionaryVector() instanceof DirectBytesRefVector);
                assertSame(
                    "Batches on the same page must share one DirectBytesRefVector",
                    ord1.getDictionaryVector(),
                    ord2.getDictionaryVector()
                );
            }
            // Out-of-order close: the page iterator (and LanceStructuralPage) is already closed; blocks must still read and release
            // cleanly.
            assertTrue("Shared DirectBytesRefVector must remain breaker-charged until blocks close", tracking.getUsed() > 0);
            try {
                BytesRef scratch = new BytesRef();
                for (int batch = 0; batch < 2; batch++) {
                    Page page = batch == 0 ? first : second;
                    BytesRefBlock models = page.getBlock(0);
                    LongBlock ids = page.getBlock(1);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        int global = batch * 256 + i;
                        assertEquals(global, ids.getLong(i));
                        if (global % 9 == 0) {
                            assertTrue(models.isNull(i));
                        } else {
                            assertFalse(models.isNull(i));
                            assertEquals("m" + (global % 3), models.getBytesRef(models.getFirstValueIndex(i), scratch).utf8ToString());
                        }
                    }
                }
            } finally {
                first.releaseBlocks();
                second.releaseBlocks();
            }
            assertEquals(0L, tracking.getUsed());

            // Constant string pages (external and inline empty) and all-null pages emit O(1) ConstantBlocks.
            StoragePath dictManifest = StoragePath.of(dictDir.resolve("_versions/18446744073709551614.manifest").toUri().toString());
            try (
                var pages = reader.read(
                    storage.newObject(dictManifest),
                    FormatReadContext.of(List.of("const_str", "const_empty", "i64_dict"), 512)
                )
            ) {
                Page page = pages.next();
                try {
                    BytesRef scratch = new BytesRef();
                    BytesRefBlock constStr = page.getBlock(0);
                    BytesRefBlock constEmpty = page.getBlock(1);
                    assertNotNull(constStr.asVector());
                    assertNotNull(constEmpty.asVector());
                    assertTrue(constStr.asVector().isConstant());
                    assertTrue(constEmpty.asVector().isConstant());
                    assertEquals("prod-中文", constStr.getBytesRef(constStr.getFirstValueIndex(500), scratch).utf8ToString());
                    assertEquals("", constEmpty.getBytesRef(constEmpty.getFirstValueIndex(500), scratch).utf8ToString());
                } finally {
                    page.releaseBlocks();
                }
            }
            StoragePath v22Manifest = StoragePath.of(v22Dir.resolve("_versions/18446744073709551614.manifest").toUri().toString());
            try (var pages = reader.read(storage.newObject(v22Manifest), FormatReadContext.of(List.of("missing"), 16))) {
                Page page = pages.next();
                try {
                    assertTrue(page.getBlock(0) instanceof ConstantNullBlock);
                    assertTrue(page.getBlock(0).areAllValuesNull());
                } finally {
                    page.releaseBlocks();
                }
            }

            // v22.lance model=["v1", null, "", "中文"] is a 4-row 2.2 variable-width UTF-8 mini-block:
            // batchSize=1 exercises DirectBytesRefVector slice compaction on rows 0,2,3 and ConstantNullBlock on row 1;
            // batchSize=2 exercises mixed-null fallback on [0..2) and DirectBytesRefVector slice compaction on [2..4).
            for (int batchSize : List.of(1, 2)) {
                var collected = new ArrayList<String>();
                int directVectorBatches = 0;
                int constantNullBatches = 0;
                try (var pages = reader.read(storage.newObject(v22Manifest), FormatReadContext.of(List.of("model"), batchSize))) {
                    BytesRef scratch = new BytesRef();
                    while (pages.hasNext()) {
                        Page page = pages.next();
                        try {
                            BytesRefBlock models = page.getBlock(0);
                            if (models.asVector() instanceof DirectBytesRefVector) {
                                directVectorBatches++;
                            } else if (models instanceof ConstantNullBlock) {
                                constantNullBatches++;
                            }
                            for (int i = 0; i < page.getPositionCount(); i++) {
                                collected.add(
                                    models.isNull(i) ? null : models.getBytesRef(models.getFirstValueIndex(i), scratch).utf8ToString()
                                );
                            }
                        } finally {
                            page.releaseBlocks();
                        }
                    }
                }
                assertEquals(Arrays.asList("v1", null, "", "中文"), collected);
                assertEquals(batchSize == 1 ? 3 : 1, directVectorBatches);
                assertEquals(batchSize == 1 ? 1 : 0, constantNullBatches);
            }
            assertEquals(0L, tracking.getUsed());
        }
    }

    /**
     * M-4: Retained dictionaries and mini-blocks are admitted lazily through NodeByteBudget; when the node budget
     * is saturated, decoding degrades losslessly to batch-scoped transient buffers without evicting ParsedFooterCache.
     */
    public void testDynamicPageCacheBudgetFallsBackLosslesslyWithoutManifestCacheCliff() throws Exception {
        Path largeDir = stageFixture("large22.lance", "18446744073709551614.manifest");
        Path dictDir = stageFixture("dict22.lance", "18446744073709551614.manifest");
        try (var storage = new LocalStorageProvider()) {
            StoragePath largePath = StoragePath.of(largeDir.resolve("_versions/18446744073709551614.manifest").toUri().toString());
            StoragePath dictPath = StoragePath.of(dictDir.resolve("_versions/18446744073709551614.manifest").toUri().toString());

            // Branch A: generous node budget admits and retains page dictionaries/chunks across batches, then releases to 0.
            var generousBudget = new NodeByteBudgetService(1024 * 1024);
            var generousBreaker = new TrackingCircuitBreaker();
            var generousReader = new LanceFormatReader(
                new BlockFactory(generousBreaker, BigArrays.NON_RECYCLING_INSTANCE),
                storage::newObject,
                null,
                generousBudget
            );
            try (var pages = generousReader.read(storage.newObject(largePath), FormatReadContext.of(List.of("model", "id"), 256))) {
                Page page = pages.next();
                assertTrue(page.getBlock(0) instanceof OrdinalBytesRefBlock);
                page.releaseBlocks();
                assertTrue(generousBudget.used() > 0);
            }
            assertEquals(0L, generousReader.transientFallbacks());
            assertTrue(generousBudget.peakUsed() > 0);
            assertEquals(0L, generousBudget.used());
            assertEquals(0L, generousBreaker.getUsed());

            // Branch B: tiny (16 B) node budget refuses cache admission -> lossless transient fallback, zero cache-clear cliff.
            var tinyBudget = new NodeByteBudgetService(16);
            var footerCache = new ParsedFooterCache<LanceManifest>(
                1024 * 1024,
                TimeValue.timeValueMinutes(5),
                LanceManifest::estimatedBytes
            );
            var manifestReads = new AtomicInteger();
            var tightBreaker = new TrackingCircuitBreaker();
            var fallbackReader = new LanceFormatReader(
                new BlockFactory(tightBreaker, BigArrays.NON_RECYCLING_INSTANCE),
                storage::newObject,
                footerCache,
                tinyBudget
            );

            StorageObject rawLarge = storage.newObject(largePath);
            try (Closeable closeRaw = rawLarge::close) {
                StorageObject versionedLarge = countingVersionedObject(rawLarge, "etag-large-v1", manifestReads);
                assertEquals(4, fallbackReader.metadata(versionedLarge).schema().size());
                assertNotNull(fallbackReader.cachedSplitRanges(versionedLarge));

                int totalRows = 0;
                int nullModels = 0;
                BytesRef scratch = new BytesRef();
                try (var pages = fallbackReader.read(versionedLarge, FormatReadContext.of(List.of("model", "id"), 256))) {
                    while (pages.hasNext()) {
                        Page page = pages.next();
                        try {
                            assertEquals(
                                "Transient fallback must never exceed or occupy the full node cache budget",
                                0L,
                                tinyBudget.used()
                            );
                            BytesRefBlock models = page.getBlock(0);
                            LongBlock ids = page.getBlock(1);
                            for (int i = 0; i < page.getPositionCount(); i++) {
                                int row = totalRows + i;
                                assertEquals(row, ids.getLong(i));
                                if (models.isNull(i)) {
                                    assertEquals(0, row % 9);
                                    nullModels++;
                                } else {
                                    assertEquals("m" + (row % 3), models.getBytesRef(models.getFirstValueIndex(i), scratch).utf8ToString());
                                }
                            }
                            totalRows += page.getPositionCount();
                        } finally {
                            page.releaseBlocks();
                        }
                    }
                }
                assertEquals(8192, totalRows);
                assertEquals(911, nullModels);
                assertTrue(fallbackReader.transientFallbacks() > 0);
                assertNotNull(
                    "ParsedFooterCache must survive page-budget pressure without a clear-all cliff",
                    fallbackReader.cachedSplitRanges(versionedLarge)
                );
            }

            // Also verify external constant strings and numeric dictionaries under the 16 B budget.
            int dictRows = 0;
            int dictNulls = 0;
            try (
                var pages = fallbackReader.read(
                    storage.newObject(dictPath),
                    FormatReadContext.of(List.of("const_str", "i64_dict", "f64_dict", "*"), 200)
                )
            ) {
                BytesRef scratch = new BytesRef();
                while (pages.hasNext()) {
                    Page page = pages.next();
                    try {
                        BytesRefBlock constStr = page.getBlock(0);
                        LongBlock i64 = page.getBlock(1);
                        DoubleBlock f64 = page.getBlock(2);
                        IntBlock star = page.getBlock(3);
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            int row = dictRows + i;
                            assertEquals("prod-中文", constStr.getBytesRef(constStr.getFirstValueIndex(i), scratch).utf8ToString());
                            assertEquals(row, star.getInt(i));
                            if (row % 3 == 2) {
                                assertTrue(i64.isNull(i));
                                assertTrue(f64.isNull(i));
                                dictNulls++;
                            } else {
                                assertEquals(row % 3 == 0 ? 1_000_000_000_000_000L : -1_000_000_000_000_000L, i64.getLong(i));
                                assertEquals(row % 3 == 0 ? 3.14 : -2.71, f64.getDouble(i), 0.0);
                            }
                        }
                        dictRows += page.getPositionCount();
                    } finally {
                        page.releaseBlocks();
                    }
                }
            }
            assertEquals(1200, dictRows);
            assertEquals(400, dictNulls);
            assertEquals(0L, tinyBudget.peakUsed());
            assertEquals(0L, tinyBudget.used());
            assertEquals(0L, tightBreaker.getUsed());
        }
    }

    /**
     * T-1: metadataAsync and discoverSplitRangesAsync coalesce cold loads into one non-blocking readBytesAsync,
     * complete warm cache hits inline with zero I/O and zero executor hops, and chain one exact range read when
     * the manifest starts earlier than the 64 KiB tail window.
     */
    public void testNativeAsyncMetadataAndSplitDiscoveryCoalesceInlineWarmHitAndLargeOffset() throws Exception {
        byte[] manifestBytes;
        try (InputStream stream = LanceFormatReaderTests.class.getResourceAsStream("/lance/sample.lance/_versions/2.manifest")) {
            assertNotNull(stream);
            manifestBytes = stream.readAllBytes();
        }
        var cache = new ParsedFooterCache<LanceManifest>(1024 * 1024, TimeValue.timeValueMinutes(5), LanceManifest::estimatedBytes);
        var breaker = new TrackingCircuitBreaker();
        var blocks = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        var reader = new LanceFormatReader(blocks, null, cache);

        var pending = new ArrayDeque<Runnable>();
        var asyncGets = new AtomicInteger();
        var waiterHops = new AtomicInteger();
        Executor countingDirect = task -> {
            waiterHops.incrementAndGet();
            task.run();
        };
        StorageIdentity identity = new StorageIdentity() {};
        StoragePath manifestPath = StoragePath.of("s3://bucket/sample.lance/_versions/2.manifest");
        StorageObject asyncOnly = asyncOnlyManifestObject(identity, manifestPath, "etag-v2", manifestBytes, asyncGets, pending);

        var meta1 = new AtomicReference<SourceMetadata>();
        var meta2 = new AtomicReference<SourceMetadata>();
        var splits1 = new AtomicReference<List<RangeAwareFormatReader.SplitRange>>();
        var splits2 = new AtomicReference<List<RangeAwareFormatReader.SplitRange>>();
        var failure = new AtomicReference<Exception>();

        reader.metadataAsync(asyncOnly, countingDirect, ActionListener.wrap(meta1::set, failure::set));
        reader.discoverSplitRangesAsync(asyncOnly, countingDirect, ActionListener.wrap(splits1::set, failure::set));
        reader.metadataAsync(asyncOnly, countingDirect, ActionListener.wrap(meta2::set, failure::set));
        reader.discoverSplitRangesAsync(asyncOnly, countingDirect, ActionListener.wrap(splits2::set, failure::set));

        assertEquals("Four concurrent callers on one key must coalesce into one async tail GET", 1, asyncGets.get());
        while (pending.isEmpty() == false) {
            pending.removeFirst().run();
        }
        assertNull(failure.get());
        assertEquals(8, meta1.get().schema().size());
        assertEquals(8, meta2.get().schema().size());
        assertEquals(2, splits1.get().size());
        assertEquals(splits1.get(), splits2.get());
        assertEquals(0L, breaker.getUsed());

        // Warm hit: zero storage reads and zero executor submissions.
        waiterHops.set(0);
        var warmMeta = new AtomicReference<SourceMetadata>();
        var warmSplits = new AtomicReference<List<RangeAwareFormatReader.SplitRange>>();
        reader.metadataAsync(asyncOnly, countingDirect, ActionListener.wrap(warmMeta::set, failure::set));
        reader.discoverSplitRangesAsync(asyncOnly, countingDirect, ActionListener.wrap(warmSplits::set, failure::set));
        assertNull(failure.get());
        assertEquals(1, asyncGets.get());
        assertEquals("Warm ParsedFooterCache hits must complete inline with zero executor hops", 0, waiterHops.get());
        assertEquals(8, warmMeta.get().schema().size());
        assertEquals(splits1.get(), warmSplits.get());

        // Manifest starting before the 64 KiB tail window chains a second exact async range read without sync fallback.
        int padBytes = 80_000;
        int prefixAndBodyLen = manifestBytes.length - 16;
        byte[] padded = new byte[manifestBytes.length + padBytes];
        System.arraycopy(manifestBytes, 0, padded, 0, prefixAndBodyLen);
        System.arraycopy(manifestBytes, prefixAndBodyLen, padded, prefixAndBodyLen + padBytes, 16);

        var largeGets = new AtomicInteger();
        StorageObject paddedAsync = asyncOnlyManifestObject(
            identity,
            StoragePath.of("s3://bucket/padded.lance/_versions/2.manifest"),
            "etag-padded",
            padded,
            largeGets,
            pending
        );
        var paddedSplits = new AtomicReference<List<RangeAwareFormatReader.SplitRange>>();
        reader.discoverSplitRangesAsync(paddedAsync, Runnable::run, ActionListener.wrap(paddedSplits::set, failure::set));
        while (pending.isEmpty() == false) {
            pending.removeFirst().run();
        }
        assertNull(failure.get());
        assertEquals("Large-offset manifest must complete in 2 async GETs (64 KiB tail + exact body)", 2, largeGets.get());
        assertEquals(2, paddedSplits.get().size());
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * T-4: Flipping StorageRetryCancellation aborts active scans and async manifest discovery immediately,
     * closes the in-flight StorageObject without touching subsequent fragments, and leaves zero leaked bytes.
     */
    public void testPromptCancellationAbortsScanClosesActiveObjectAndReleasesBudgets() throws Exception {
        Path dataset = stageFixture("fragmented22.lance", "18446744073709551613.manifest");
        try (var storage = new LocalStorageProvider()) {
            var openedFragments = new AtomicInteger();
            var closedFragments = new AtomicInteger();
            var breaker = new TrackingCircuitBreaker();
            var budget = new NodeByteBudgetService(1024 * 1024);
            var blocks = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
            var reader = new LanceFormatReader(blocks, (path, knownLength) -> {
                openedFragments.incrementAndGet();
                StorageObject delegate = knownLength >= 0 ? storage.newObject(path, knownLength) : storage.newObject(path);
                return new StorageObject() {
                    @Override
                    public StorageIdentity storageIdentity() {
                        return delegate.storageIdentity();
                    }

                    @Override
                    public InputStream newStream(long position, long length) throws IOException {
                        return delegate.newStream(position, length);
                    }

                    @Override
                    public int readBytes(long position, ByteBuffer target) throws IOException {
                        return delegate.readBytes(position, target);
                    }

                    @Override
                    public long length() throws IOException {
                        return delegate.length();
                    }

                    @Override
                    public long knownLength() {
                        return delegate.knownLength();
                    }

                    @Override
                    public Instant lastModified() throws IOException {
                        return delegate.lastModified();
                    }

                    @Override
                    public boolean exists() throws IOException {
                        return delegate.exists();
                    }

                    @Override
                    public StoragePath path() {
                        return delegate.path();
                    }

                    @Override
                    public void close() throws IOException {
                        closedFragments.incrementAndGet();
                        delegate.close();
                    }

                    @Override
                    public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                        delegate.attachMetrics(metrics, scheme);
                    }
                };
            }, null, budget);

            var cancelled = new AtomicBoolean(false);
            StoragePath manifestPath = StoragePath.of(dataset.resolve("_versions/18446744073709551613.manifest").toUri().toString());
            StorageRetryCancellation.runWithCancellation(cancelled::get, () -> {
                try (var pages = reader.read(storage.newObject(manifestPath), FormatReadContext.of(List.of("model", "id"), 256))) {
                    Page first = pages.next();
                    first.releaseBlocks();
                    assertEquals(1, openedFragments.get());
                    assertTrue(budget.used() > 0);
                    assertTrue(breaker.getUsed() > 0);

                    cancelled.set(true);
                    assertThrows(TaskCancelledException.class, pages::next);
                    assertEquals("Remaining 7 fragments must never be opened after cancellation", 1, openedFragments.get());
                    assertEquals("Active fragment StorageObject must be closed immediately on cancel", 1, closedFragments.get());
                    assertEquals(0L, budget.used());
                    assertEquals(0L, breaker.getUsed());
                }
            });

            // Async manifest discovery also aborts immediately when cancelled.
            var manifestClosed = new AtomicInteger();
            var asyncGets = new AtomicInteger();
            StorageObject cancellableManifest = new StorageObject() {
                private final StorageIdentity id = new StorageIdentity() {};

                @Override
                public StorageIdentity storageIdentity() {
                    return id;
                }

                @Override
                public InputStream newStream(long position, long length) {
                    throw new AssertionError("Cancelled object must not open streams");
                }

                @Override
                public void readBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor executor,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    asyncGets.incrementAndGet();
                    listener.onFailure(new IllegalStateException("Cancelled discovery must not issue async GET"));
                }

                @Override
                public long length() {
                    return 128L;
                }

                @Override
                public long knownLength() {
                    return 128L;
                }

                @Override
                public Instant lastModified() {
                    return null;
                }

                @Override
                public boolean exists() {
                    return true;
                }

                @Override
                public StoragePath path() {
                    return StoragePath.of("s3://bucket/table.lance/_versions/1.manifest");
                }

                @Override
                public void close() {
                    manifestClosed.incrementAndGet();
                }

                @Override
                public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}
            };
            StorageRetryCancellation.runWithCancellation(() -> true, () -> {
                var asyncFailure = new AtomicReference<Exception>();
                reader.discoverSplitRangesAsync(
                    cancellableManifest,
                    Runnable::run,
                    ActionListener.wrap(r -> fail("Expected TaskCancelledException"), asyncFailure::set)
                );
                assertTrue(asyncFailure.get() instanceof TaskCancelledException);
                assertEquals(0, asyncGets.get());
                assertEquals(1, manifestClosed.get());
            });
            assertEquals(0L, breaker.getUsed());
        }
    }

    private Path stageFixture(String datasetName, String manifestName) throws IOException {
        Path dataset = Files.createDirectory(createTempDir().resolve(datasetName));
        Path versions = Files.createDirectory(dataset.resolve("_versions"));
        Path data = Files.createDirectory(dataset.resolve("data"));
        String manifestFixture = datasetName + "/_versions/" + manifestName;
        copy(manifestFixture, versions.resolve(manifestName));
        var manifest = LanceManifest.open(LanceScanTests.resource(manifestFixture));
        for (var fragment : manifest.fragments()) {
            copy(datasetName + "/data/" + fragment.file(), data.resolve(fragment.file()));
        }
        return dataset;
    }

    private static StorageObject asyncOnlyManifestObject(
        StorageIdentity identity,
        StoragePath path,
        String version,
        byte[] bytes,
        AtomicInteger asyncGets,
        ArrayDeque<Runnable> queue
    ) {
        return new StorageObject() {
            @Override
            public StorageIdentity storageIdentity() {
                return identity;
            }

            @Override
            public String version() {
                return version;
            }

            @Override
            public long knownLength() {
                return bytes.length;
            }

            @Override
            public long length() {
                return bytes.length;
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("Async metadata/split discovery must not invoke blocking newStream");
            }

            @Override
            public int readBytes(long position, ByteBuffer target) {
                throw new AssertionError("Async metadata/split discovery must not invoke blocking readBytes");
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncGets.incrementAndGet();
                final DirectReadBuffer drb;
                try {
                    drb = factory.allocateWritableWindow(Math.toIntExact(length));
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
                queue.addLast(() -> {
                    int start = Math.toIntExact(position);
                    int count = Math.min(Math.toIntExact(length), Math.max(0, bytes.length - start));
                    drb.buffer().put(bytes, start, count);
                    drb.buffer().position(0).limit(count);
                    listener.onResponse(drb);
                });
            }

            @Override
            public Instant lastModified() {
                return null;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}
        };
    }

    private static StorageObject countingVersionedObject(StorageObject delegate, String version, AtomicInteger reads) {
        StorageIdentity identity = new StorageIdentity() {};
        return new StorageObject() {
            @Override
            public StorageIdentity storageIdentity() {
                return identity;
            }

            @Override
            public String version() {
                return version;
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                reads.incrementAndGet();
                return delegate.newStream(position, length);
            }

            @Override
            public int readBytes(long position, ByteBuffer target) throws IOException {
                reads.incrementAndGet();
                return delegate.readBytes(position, target);
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                delegate.attachMetrics(metrics, scheme);
            }
        };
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
