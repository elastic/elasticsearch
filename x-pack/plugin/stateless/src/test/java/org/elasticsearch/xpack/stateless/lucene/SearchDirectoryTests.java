/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.lucene;

import org.apache.logging.log4j.Level;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.blobcache.BlobCacheMetrics;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.blobcache.shared.DefaultEvictionPolicy;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.index.store.ThreadLocalDirectoryMetricHolder;
import org.elasticsearch.node.NodeRoleSettings;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.cache.SearchCommitPrefetcherDynamicSettings;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cache.TimestampCapturingEvictionPolicy;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReader;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.cache.reader.MutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.engine.StatelessReaderHeapBreaker;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.blobcache.BlobCacheUtils.toIntBytes;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.MINIMAL_CACHE_TIMESTAMP;
import static org.elasticsearch.blobcache.shared.SharedBlobCacheService.UNKNOWN_TIMESTAMP;
import static org.elasticsearch.test.MockLog.assertThatLogger;
import static org.elasticsearch.xpack.stateless.commits.BlobLocationTestUtils.createBlobLocation;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;

public class SearchDirectoryTests extends ESTestCase {

    @Override
    public String[] tmpPaths() {
        // cache requires a single data path
        return new String[] { createTempDir().toAbsolutePath().toString() };
    }

    private FakeStatelessNode createFakeStatelessNode(ByteSizeValue regionSize, ByteSizeValue cacheSize) throws IOException {
        return createFakeStatelessNode(regionSize, cacheSize, false, false);
    }

    private FakeStatelessNode createFakeStatelessNode(ByteSizeValue regionSize, ByteSizeValue cacheSize, Settings additionalNodeSettings)
        throws IOException {
        return createFakeStatelessNode(regionSize, cacheSize, false, false, IndexVersion.current(), additionalNodeSettings);
    }

    private FakeStatelessNode createFakeStatelessNode(
        ByteSizeValue regionSize,
        ByteSizeValue cacheSize,
        boolean hasTimestampField,
        boolean timestampBackfillEnabled
    ) throws IOException {
        return createFakeStatelessNode(regionSize, cacheSize, hasTimestampField, timestampBackfillEnabled, IndexVersion.current());
    }

    private FakeStatelessNode createFakeStatelessNode(
        ByteSizeValue regionSize,
        ByteSizeValue cacheSize,
        boolean hasTimestampField,
        boolean timestampBackfillEnabled,
        IndexVersion creationVersion
    ) throws IOException {
        return createFakeStatelessNode(regionSize, cacheSize, hasTimestampField, timestampBackfillEnabled, creationVersion, Settings.EMPTY);
    }

    private FakeStatelessNode createFakeStatelessNode(
        ByteSizeValue regionSize,
        ByteSizeValue cacheSize,
        boolean hasTimestampField,
        boolean timestampBackfillEnabled,
        IndexVersion creationVersion,
        Settings additionalNodeSettings
    ) throws IOException {
        return createFakeStatelessNode(regionSize, cacheSize, originalCacheBlobReader -> new CacheBlobReader() {
            @Override
            public ByteRange getRange(long position, int length, long remainingFileLength) {
                var start = BlobCacheUtils.toPageAlignedSize(Math.max(position - SharedBytes.PAGE_SIZE + 1L, 0L));
                var end = BlobCacheUtils.toPageAlignedSize(position + length);
                return ByteRange.of(start, end);
            }

            @Override
            public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                originalCacheBlobReader.getRangeInputStream(position, length, listener);
            }
        },
            originalBlobContainer -> originalBlobContainer,
            hasTimestampField,
            timestampBackfillEnabled,
            creationVersion,
            additionalNodeSettings
        );
    }

    private FakeStatelessNode createFakeStatelessNode(
        ByteSizeValue regionSize,
        ByteSizeValue cacheSize,
        Function<CacheBlobReader, CacheBlobReader> objectStoreCacheBlobReaderWrapper,
        Function<BlobContainer, BlobContainer> blobContainerWrapper,
        boolean hasTimestampField,
        boolean timestampBackfillEnabled,
        IndexVersion creationVersion
    ) throws IOException {
        return createFakeStatelessNode(
            regionSize,
            cacheSize,
            objectStoreCacheBlobReaderWrapper,
            blobContainerWrapper,
            hasTimestampField,
            timestampBackfillEnabled,
            creationVersion,
            Settings.EMPTY
        );
    }

    private FakeStatelessNode createFakeStatelessNode(
        ByteSizeValue regionSize,
        ByteSizeValue cacheSize,
        Function<CacheBlobReader, CacheBlobReader> objectStoreCacheBlobReaderWrapper,
        Function<BlobContainer, BlobContainer> blobContainerWrapper,
        boolean hasTimestampField,
        boolean timestampBackfillEnabled,
        IndexVersion creationVersion,
        Settings additionalNodeSettings
    ) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {

            @Override
            protected Settings nodeSettings() {
                var settings = Settings.builder()
                    .put(super.nodeSettings())
                    .put(NodeRoleSettings.NODE_ROLES_SETTING.getKey(), DiscoveryNodeRole.SEARCH_ROLE.roleName())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
                    .put(additionalNodeSettings);
                return settings.build();
            }

            @Override
            protected SearchDirectory createSearchDirectory(
                StatelessSharedBlobCacheService sharedCacheService,
                ShardId shardId,
                CacheBlobReaderService cacheBlobReaderService,
                MutableObjectStoreUploadTracker objectStoreUploadTracker
            ) {
                var customCacheBlobReaderService = new CacheBlobReaderService(
                    nodeSettings,
                    sharedCacheService,
                    client,
                    threadPool,
                    TestUtils.unmeteredFillCacheMemoryPressure(nodeSettings, threadPool)
                ) {
                    @Override
                    protected CacheBlobReader getObjectStoreCacheBlobReader(
                        BlobContainer blobContainer,
                        String blobName,
                        long cacheRangeSize,
                        Executor fetchExecutor
                    ) {
                        var originalCacheBlobReader = super.getObjectStoreCacheBlobReader(
                            blobContainer,
                            blobName,
                            cacheRangeSize,
                            fetchExecutor
                        );
                        return objectStoreCacheBlobReaderWrapper.apply(originalCacheBlobReader);
                    }
                };
                return new SearchDirectory(
                    sharedCacheService,
                    customCacheBlobReaderService,
                    MutableObjectStoreUploadTracker.ALWAYS_UPLOADED,
                    shardId,
                    hasTimestampField,
                    creationVersion
                );
            }

            @Override
            protected StatelessSharedBlobCacheService createCacheService(
                NodeEnvironment nodeEnvironment,
                Settings settings,
                ThreadPool threadPool,
                MeterRegistry MeterRegistry
            ) {
                if (timestampBackfillEnabled) {
                    return new StatelessSharedBlobCacheService(
                        nodeEnvironment,
                        settings,
                        clusterSettings,
                        threadPool,
                        BlobCacheMetrics.NOOP,
                        new DefaultEvictionPolicy<FileCacheKey>() {
                            @Override
                            public boolean hasRegionTimestampProtection() {
                                return true;
                            }
                        },
                        System::nanoTime,
                        threadPool.executor(StatelessThreadPools.SHARD_READ_THREAD_POOL),
                        new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
                    ) {
                        @Override
                        protected boolean assertOffsetsWithinFileLength(long offset, long length, long fileLength) {
                            // this test tries to read beyond the file length
                            return true;
                        }
                    };
                }
                StatelessSharedBlobCacheService statelessSharedBlobCacheService = new StatelessSharedBlobCacheService(
                    nodeEnvironment,
                    settings,
                    threadPool,
                    BlobCacheMetrics.NOOP,
                    clusterService,
                    indicesService,
                    new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
                ) {
                    @Override
                    protected boolean assertOffsetsWithinFileLength(long offset, long length, long fileLength) {
                        // this test tries to read beyond the file length
                        return true;
                    }
                };
                return statelessSharedBlobCacheService;
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return blobContainerWrapper.apply(innerContainer);
            }
        };
    }

    /**
     * Test that BlobCacheIndexInput can be read from the cache while the blob in object store keeps growing in size.
     *
     * <p>In production, the batched compound commits are expanded in cache by appending compound commits. For simplicity, this test appends
     * Lucene files instead.
     */
    public void testExpandingCacheRegions() throws Exception {
        var regionSize = ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE * randomLongBetween(1L, 4L)); // regions are 4kb..16kb
        var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L); // 100 regions

        logger.debug("--> using cache size [{}] with region size [{}]", cacheSize, regionSize);
        try (var node = createFakeStatelessNode(regionSize, cacheSize)) {
            final var primaryTerm = randomLongBetween(1L, 10L);
            final var indexDirectory = IndexDirectory.unwrapDirectory(node.indexingStore.directory());
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            final var blobContainer = searchDirectory.getBlobContainer(primaryTerm);
            final int minFileSize = CodecUtil.footerLength();

            final String blobName = BccBlob.blobNameFromGeneration(1L);
            long blobLength = 0L;
            long generation = 0L;

            final var files = new ArrayList<ChecksummedFile>();
            StatelessSharedBlobCacheService.CacheFile previousCacheFile = null;
            ChecksummedFile previousFile = null;
            IndexInput previousInput = null;
            long previousBlobLength = 0L;

            final int cacheSizeInBytes = toIntBytes(cacheSize.getBytes());
            final long regionSizeInBytes = regionSize.getBytes();

            // This test tries to avoid evictions by not fully writing the cache and leaves at least 1 free region:
            // this is important because we use tryRead() later to check that a region has been expanded.
            while (blobLength <= cacheSizeInBytes - regionSizeInBytes * 2) {
                // always leave a region free in cache
                int fileLength = randomIntBetween(minFileSize, toIntBytes(cacheSizeInBytes - regionSizeInBytes - blobLength));
                var fileName = randomIdentifier();
                var fileOffset = blobLength;

                logger.debug("--> write file [{}] of length [{}]", fileName, fileLength);
                try (var output = indexDirectory.createOutput(fileName, IOContext.DEFAULT)) {
                    byte[] randomBytes = randomByteArrayOfLength(fileLength - minFileSize);
                    output.writeBytes(randomBytes, randomBytes.length);
                    CodecUtil.writeFooter(output);
                }

                logger.debug("--> compute checksum of file [{}]", fileName);
                long fileChecksum;
                try (var input = indexDirectory.openInput(fileName, IOContext.DEFAULT)) {
                    fileChecksum = CodecUtil.retrieveChecksum(input);
                }

                final var fileLengthPlusPadding = BlobCacheUtils.toPageAlignedSize(fileLength);
                blobLength += fileLengthPlusPadding;

                logger.debug(
                    "--> add file [{}] of length [{}] to blob [{}] of length [{}] at offset [{}]",
                    fileName,
                    fileLength,
                    blobName,
                    blobLength,
                    fileOffset
                );

                var file = new ChecksummedFile(fileName, fileLength, fileOffset, fileChecksum, blobLength);
                files.add(file);

                logger.debug("--> now overwrite blob with [{}] files in object store", files.size());
                var stream = new ChecksummedFilesInputStream(node.indexingShardPath.resolveIndex(), List.copyOf(files));
                blobContainer.writeBlob(OperationPurpose.INDICES, blobName, stream, blobLength, false);
                assertThat(stream.bytesRead, equalTo(blobLength));

                logger.debug("--> update commit with file [{}]", fileName);
                // bypass index directory so that files remain on disk and can be read again by ChecksumedFilesInputStream
                searchDirectory.updateCommit(
                    new StatelessCompoundCommit(
                        node.shardId,
                        new PrimaryTermAndGeneration(primaryTerm, generation),
                        1L,
                        node.node.getId(),
                        files.stream()
                            .collect(
                                Collectors.toUnmodifiableMap(
                                    ChecksummedFile::fileName,
                                    f -> createBlobLocation(primaryTerm, 1L, f.fileOffset, f.fileLength)
                                )
                            ),
                        blobLength,
                        files.stream().map(ChecksummedFile::fileName).collect(Collectors.toSet()),
                        0L,
                        InternalFilesReplicatedRanges.EMPTY,
                        Map.of(),
                        null
                    )
                );
                generation += 1L;

                if (previousCacheFile != null && randomBoolean()) {
                    assertBusyCacheFile(previousCacheFile, previousFile, blobName, previousBlobLength);
                }

                logger.debug("--> open file [{}] from cache", fileName);
                var input = searchDirectory.openInput(file.fileName(), IOContext.DEFAULT);
                assertThat(input, instanceOf(BlobCacheIndexInput.class));

                logger.debug("--> now fully read file [{}] from cache and verify its checksum", file.fileName());
                CodecUtil.checksumEntireFile(input);
                assertThat(CodecUtil.retrieveChecksum(input), equalTo(file.fileChecksum()));

                logger.debug("--> verify cache file");
                var cacheFile = BlobStoreCacheDirectoryTestUtils.getCacheFile((BlobCacheIndexInput) input);
                assertBusyCacheFile(cacheFile, file, blobName, blobLength);

                if (previousFile != null) {
                    try {
                        ByteBuffer buffer = ByteBuffer.allocate(1);
                        logger.debug("--> verify previous file [{}] checksum again from cache", previousFile.fileName());
                        CodecUtil.checksumEntireFile(previousInput);
                        assertThat(CodecUtil.retrieveChecksum(previousInput), equalTo(previousFile.fileChecksum()));

                        logger.debug("--> verify previous cache file");
                        assertBusyCacheFile(previousCacheFile, previousFile, blobName, blobLength);

                        var length = BlobCacheUtils.toPageAlignedSize(previousFile.fileOffset() + previousFile.fileLength());
                        assertThat(length, equalTo(file.fileOffset()));
                        assertThat(length, lessThan(blobLength));

                        logger.debug("--> verify that previous cache file ending region has been expanded");
                        assertTrue(
                            "Data is available beyond previous cache file's length",
                            previousCacheFile.tryRead(buffer, previousCacheFile.getLength())
                        );
                        buffer.clear();
                    } finally {
                        IOUtils.close(previousInput);
                    }
                }

                previousBlobLength = blobLength;
                previousCacheFile = cacheFile;
                previousInput = input;
                previousFile = file;
            }
            assertThat(indexDirectory.getBlobStoreCacheDirectory().getCacheService().getStats().evictCount(), equalTo(0L));
        }
    }

    private static void assertBusyCacheFile(
        StatelessSharedBlobCacheService.CacheFile cacheFile,
        ChecksummedFile file,
        String blobName,
        long blobLength
    ) throws Exception {
        // There is a race between cacheFile.tryRead() and the thread that completes the writing of the last region in cache, potentially
        // making tryRead() not work the first time, so we use assertBusy to retry.
        //
        // The race is between the completion of the gap to fill, which updates the SparseFileTracker's {@code complete} volatile field when
        // the last range is completed, and the tryRead() method that uses SparseFileTracker's {@code checkAvailable} method that also reads
        // the {@code complete} volatile field.
        assertBusy(() -> {
            assertThat("Cache key refers to the single blob", cacheFile.getCacheKey().fileName(), equalTo(blobName));

            ByteBuffer buffer = ByteBuffer.allocate(1);
            long position = file.fileOffset();
            assertThat("File's offset is page aligned", position % SharedBytes.PAGE_SIZE, equalTo(0L));
            assertTrue("File's first byte is available in cache", cacheFile.tryRead(buffer, position));
            buffer.clear();

            position = file.fileOffset() + file.fileLength() - 1L;
            assertTrue("File's last byte is available in cache", cacheFile.tryRead(buffer, position));
            buffer.clear();

            position = blobLength - 1L;
            assertTrue("Blob's last region byte (including padding) is available cache", cacheFile.tryRead(buffer, position));
            buffer.clear();
        });
    }

    public void testGetHighestOffsetSegmentInfos() throws IOException {
        try (var node = createFakeStatelessNode(ByteSizeValue.ofBytes(4096), ByteSizeValue.ofBytes(4096))) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            {
                assertEquals(0, searchDirectory.getHighestOffsetSegmentInfos().size());
            }

            {
                searchDirectory.retainFiles(Set.of());
                final String blobName = BccBlob.blobNameFromGeneration(1);
                List<BlobLocation> blobLocations = createBlobLocations(blobName, 5);
                searchDirectory.updateCommit(
                    createCommit(
                        searchDirectory.shardId,
                        blobLocations,
                        List.of(
                            randomNonSiFileName(),
                            randomNonSiFileName(),
                            randomNonSiFileName(),
                            randomNonSiFileName(),
                            // last file is the segment info so the last location should be returned
                            randomAlphaOfLength(10) + LuceneFilesExtensions.SI.getExtension()
                        )
                    )
                );
                Collection<BlobFileRanges> blobFilesAndHighesRanges = searchDirectory.getHighestOffsetSegmentInfos();
                assertEquals(1, blobFilesAndHighesRanges.size());
                BlobFileRanges range = blobFilesAndHighesRanges.iterator().next();
                assertEquals(blobName, range.blobName());
                assertEquals(blobLocations.getLast().offset(), range.blobLocation().offset());
            }

            {
                searchDirectory.retainFiles(Set.of());
                Map<String, BlobLocation> expectedLocations = new HashMap<>();

                int numBlobs = randomIntBetween(2, 10);
                for (int i = 0; i < numBlobs; i++) {
                    String blobName = BccBlob.blobNameFromGeneration(i + 1);
                    List<BlobLocation> blobLocations = createBlobLocations(blobName, 5);
                    expectedLocations.put(blobName, blobLocations.getFirst());
                    searchDirectory.updateCommit(
                        createCommit(
                            searchDirectory.shardId,
                            blobLocations,
                            List.of(
                                randomAlphaOfLength(10) + LuceneFilesExtensions.SI.getExtension(),
                                randomNonSiFileName(),
                                randomNonSiFileName(),
                                randomNonSiFileName(),
                                randomNonSiFileName()
                            )
                        )
                    );
                }
                Collection<BlobFileRanges> highestOffsetBlobRanges = searchDirectory.getHighestOffsetSegmentInfos();
                assertEquals(expectedLocations.size(), highestOffsetBlobRanges.size());
                for (BlobFileRanges range : highestOffsetBlobRanges) {
                    assertEquals(expectedLocations.get(range.blobName()).offset(), range.blobLocation().offset());
                }
            }
        }
    }

    public void testGetCurrentCommitBlobFileRangesExcludesExtraMetadataFiles() throws IOException {
        try (var node = createFakeStatelessNode(ByteSizeValue.ofBytes(4096), ByteSizeValue.ofBytes(4096))) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());

            assertThat(searchDirectory.getCurrentCommitBlobFileRanges(), hasSize(0));

            final var locationA = createBlobLocation(1L, 1L, 0L, 100L);
            final var locationB = createBlobLocation(1L, 1L, 100L, 100L);
            final var locationC = createBlobLocation(1L, 1L, 200L, 100L);

            searchDirectory.updateCommit(
                new StatelessCompoundCommit(
                    searchDirectory.shardId,
                    new PrimaryTermAndGeneration(1L, 1L),
                    1L,
                    "_na_",
                    Map.of("fileA", locationA, "fileB", locationB, "fileC", locationC),
                    300L,
                    Set.of("fileA", "fileB", "fileC"),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                )
            );
            assertThat(searchDirectory.getCurrentCommitBlobFileRanges(), hasSize(3));

            searchDirectory.updateCommit(
                new StatelessCompoundCommit(
                    searchDirectory.shardId,
                    new PrimaryTermAndGeneration(1L, 2L),
                    1L,
                    "_na_",
                    Map.of("fileB", locationB, "fileC", locationC),
                    200L,
                    Set.of("fileB", "fileC"),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                )
            );

            assertThat("metadata still has all files from both commits", searchDirectory.getKnownFileNames(), hasSize(3));

            Collection<BlobFileRanges> result = searchDirectory.getCurrentCommitBlobFileRanges();
            assertThat("only files from the current commit are returned", result, hasSize(2));
        }
    }

    public void testBlobLengthTracksMetadataUpdates() throws IOException {
        final var settings = Settings.builder()
            .put(StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_OBSOLETE_REGIONS_ENABLED_SETTING.getKey(), false)
            .build();
        try (var node = createFakeStatelessNode(ByteSizeValue.ofBytes(4096), ByteSizeValue.ofBytes(4096), settings)) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            final Blob blob1, blob2;
            if (randomBoolean()) {
                blob1 = new BccBlob(new PrimaryTermAndGeneration(1L, 1L));
                blob2 = new BccBlob(new PrimaryTermAndGeneration(1L, 2L));
            } else {
                var segmentId = randomByteArrayOfLength(StringHelper.ID_LENGTH);
                blob1 = new MergeBlob(MergeBlob.blobName(segmentId), 1L);
                var otherSegmentId = randomArrayOtherThan(segmentId, () -> randomByteArrayOfLength(StringHelper.ID_LENGTH));
                blob2 = new MergeBlob(MergeBlob.blobName(otherSegmentId), 1L);
            }
            assertThat(searchDirectory.blobLength(blob1).isPresent(), equalTo(false));

            final var locationA = new BlobLocation(blob1, 0L, 100L);
            final var locationB = new BlobLocation(blob1, 100L, 150L);
            final var otherBlob = new BlobLocation(blob2, 0L, 40L);
            searchDirectory.updateCommit(
                new StatelessCompoundCommit(
                    searchDirectory.shardId,
                    new PrimaryTermAndGeneration(1L, 1L),
                    1L,
                    "_na_",
                    Map.of("fileA", locationA, "fileB", locationB),
                    250L,
                    Set.of("fileA", "fileB"),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                )
            );
            assertThat(searchDirectory.blobLength(blob1).getAsLong(), equalTo(250L));
            assertThat(searchDirectory.blobLength(blob2).isPresent(), equalTo(false));

            final var locationC = new BlobLocation(blob1, 250L, 80L);
            searchDirectory.updateCommit(
                new StatelessCompoundCommit(
                    searchDirectory.shardId,
                    new PrimaryTermAndGeneration(1L, 1L),
                    2L,
                    "_na_",
                    Map.of("fileA", locationA, "fileB", locationB, "fileC", locationC, "other", otherBlob),
                    370L,
                    Set.of("fileC", "other"),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                )
            );
            assertThat(searchDirectory.blobLength(blob1).getAsLong(), equalTo(330L));
            assertThat(searchDirectory.blobLength(blob2).getAsLong(), equalTo(40L));
            assertThat(searchDirectory.blobLength(new BccBlob(new PrimaryTermAndGeneration(2L, 1L))).isPresent(), equalTo(false));

            // Dropping files, including the one at the end, leaves the length while any file still references the blob.
            searchDirectory.retainFiles(Set.of("fileA", "fileC", "other"));
            assertThat(searchDirectory.blobLength(blob1).getAsLong(), equalTo(330L));
            assertThat(searchDirectory.blobLength(blob2).getAsLong(), equalTo(40L));

            searchDirectory.retainFiles(Set.of("fileA", "other"));
            assertThat(searchDirectory.blobLength(blob1).getAsLong(), equalTo(330L));
            assertThat(searchDirectory.blobLength(blob2).getAsLong(), equalTo(40L));

            searchDirectory.retainFiles(Set.of("other"));
            assertThat(searchDirectory.blobLength(blob1).isPresent(), equalTo(false));
            assertThat(searchDirectory.blobLength(blob2).getAsLong(), equalTo(40L));
        }
    }

    public void testBlobLengthUsesFurthestFileEnd() throws IOException {
        try (var node = createFakeStatelessNode(ByteSizeValue.ofBytes(4096), ByteSizeValue.ofBytes(4096))) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            // fileLater starts further into the blob, but fileEarly extends past it.
            final var fileEarly = createBlobLocation(1L, 1L, 0L, 500L);
            final var fileLater = createBlobLocation(1L, 1L, 400L, 10L);
            searchDirectory.updateCommit(
                new StatelessCompoundCommit(
                    searchDirectory.shardId,
                    new PrimaryTermAndGeneration(1L, 1L),
                    1L,
                    "_na_",
                    Map.of("fileEarly", fileEarly, "fileLater", fileLater),
                    500L,
                    Set.of(),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                )
            );
            assertThat(searchDirectory.blobLength(fileEarly.blob()).getAsLong(), equalTo(500L));
        }
    }

    public void testGenerationalFileCopyExtendsBlobItIsNotStoredIn() throws IOException {
        try (var node = createFakeStatelessNode(ByteSizeValue.ofBytes(4096), ByteSizeValue.ofBytes(4096))) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            final String generationalFile = "_0_1.fnm";
            final var firstLocation = createBlobLocation(1L, 1L, 0L, 80L);
            searchDirectory.updateCommit(
                new StatelessCompoundCommit(
                    searchDirectory.shardId,
                    new PrimaryTermAndGeneration(1L, 1L),
                    1L,
                    "_na_",
                    Map.of(generationalFile, firstLocation),
                    80L,
                    Set.of(generationalFile),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                )
            );
            assertThat(searchDirectory.blobLength(firstLocation.blob()).getAsLong(), equalTo(80L));

            // A later commit carries the same generational file from a longer copy in a new blob. The directory keeps
            // the first location, but the copy still extends the new blob past the file that is stored there.
            final var copiedLocation = createBlobLocation(1L, 2L, 40L, 200L);
            final var newFile = createBlobLocation(1L, 2L, 0L, 40L);
            searchDirectory.updateCommit(
                new StatelessCompoundCommit(
                    searchDirectory.shardId,
                    new PrimaryTermAndGeneration(1L, 2L),
                    2L,
                    "_na_",
                    Map.of(generationalFile, copiedLocation, "fileD", newFile),
                    240L,
                    Set.of(generationalFile),
                    0L,
                    InternalFilesReplicatedRanges.EMPTY,
                    Map.of(),
                    null
                )
            );
            assertThat(searchDirectory.blobLength(firstLocation.blob()).getAsLong(), equalTo(80L));
            assertThat(searchDirectory.blobLength(newFile.blob()).getAsLong(), equalTo(240L));
        }
    }

    private String randomNonSiFileName() {
        String siExtension = LuceneFilesExtensions.SI.getExtension();
        return randomValueOtherThanMany(name -> name.endsWith(siExtension), () -> randomAlphaOfLength(10));
    }

    public void testUpdateCommitWithReplicatedContent() throws IOException {
        var regionSize = ByteSizeValue.ofBytes(4096);
        var readPosition = new AtomicLong(-1L);
        try (
            var node = createFakeStatelessNode(
                ByteSizeValue.ofBytes(4096),
                ByteSizeValue.ofBytes(4096),
                originalCacheBlobReader -> new CacheBlobReader() {
                    @Override
                    public ByteRange getRange(long position, int length, long remainingFileLength) {
                        readPosition.set(position);
                        return originalCacheBlobReader.getRange(position, length, remainingFileLength);
                    }

                    @Override
                    public void getRangeInputStream(long position, int length, ActionListener<InputStream> listener) {
                        originalCacheBlobReader.getRangeInputStream(position, length, listener);
                    }
                },
                originalBlobContainer -> FakeStatelessNode.syntheticBytesContainer(originalBlobContainer),
                false,
                false,
                IndexVersion.current()
            )
        ) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            BccBlob bccBlob = new BccBlob("stateless_commit_1", new PrimaryTermAndGeneration(1, 1));
            var compoundCommit = TestUtils.getCommitWithInternalFilesReplicatedRanges(
                searchDirectory.shardId,
                bccBlob,
                "_na_",
                0,
                regionSize.getBytes()
            );
            var blobFileRanges = BlobFileRanges.computeBlobFileRanges(true, compoundCommit, 0L, compoundCommit.internalFiles());
            searchDirectory.updateCommit(compoundCommit, blobFileRanges);
            List<String> fileNames = new ArrayList<>(blobFileRanges.keySet());
            Collections.shuffle(fileNames, random());
            for (String fileName : fileNames) {
                // caching avoids some reads that we're interested in asserting in this test
                node.sharedCacheService.forceEvict(fileCacheKey -> true);
                assertTrue(searchDirectory.containsFile(fileName));
                // do some read from the beginning
                try (var inputStream = searchDirectory.openInput(fileName, IOContext.DEFAULT)) {
                    inputStream.readByte();
                }
                // assert that the read position is "redirected" to the location of the replicated content
                assertThat(readPosition.get(), equalTo(blobFileRanges.get(fileName).locationOfFirstReplicatedContents()));
            }
        }
    }

    public void testTimestampRetainedAcrossSuccessiveCommits() throws IOException {
        var regionSize = ByteSizeValue.ofBytes(4096);
        var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);
        try (var node = createFakeStatelessNode(regionSize, cacheSize)) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());

            final var genFile = "_0_1.liv";
            final var fileA = "file_A";
            final var fileB = "file_B";
            // Commit A: fileA and the generational file are internal with timeRangeA.
            final var locationA = createBlobLocation(1L, 1L, 0L, 100L);
            final var genLocationGen1 = createBlobLocation(1L, 1L, 100L, 100L);
            final var timeRangeA = new TimestampFieldValueRange(1000L, 2000L);
            searchDirectory.updateCommit(
                createCommitWithTimestamp(
                    node.shardId,
                    1L,
                    Map.of(fileA, locationA, genFile, genLocationGen1),
                    Set.of(fileA, genFile),
                    timeRangeA
                )
            );
            assertThat(
                "after commit A, internal file fileA resolves to midpoint of commit A's range",
                searchDirectory.getTimestampMillis(fileA),
                equalTo(BlobFileRanges.midpointMillisOrUnknownForCache(timeRangeA))
            );
            assertThat(
                "after commit A, the generational file resolves to midpoint of commit A's range",
                searchDirectory.getTimestampMillis(genFile),
                equalTo(BlobFileRanges.midpointMillisOrUnknownForCache(timeRangeA))
            );

            // Commit B (later generation): fileA is still referenced at the same location; fileB is the new internal file with timeRangeB;
            // the generational file has been copied into the gen-2 BCC, so commit B lists it at a *new* blob location.
            final var locationB = createBlobLocation(1L, 2L, 0L, 100L);
            final var genLocationGen2 = createBlobLocation(1L, 2L, 100L, 100L);
            final var timeRangeB = new TimestampFieldValueRange(5000L, 6000L);
            searchDirectory.updateCommit(
                createCommitWithTimestamp(
                    node.shardId,
                    2L,
                    Map.of(fileA, locationA, fileB, locationB, genFile, genLocationGen2),
                    Set.of(fileB, genFile),
                    timeRangeB
                )
            );

            assertThat(
                "after commit B, fileA (referenced at the same blob location) retains commit A's midpoint",
                searchDirectory.getTimestampMillis(fileA),
                equalTo(BlobFileRanges.midpointMillisOrUnknownForCache(timeRangeA))
            );
            assertThat(
                "fileB is internal to commit B, so it receives commit B's representative timestamp",
                searchDirectory.getTimestampMillis(fileB),
                equalTo(BlobFileRanges.midpointMillisOrUnknownForCache(timeRangeB))
            );
            assertThat(
                "the generational file stays pinned to the first (gen-1) blob location across commits",
                searchDirectory.getBlobLocation(genFile),
                equalTo(genLocationGen1)
            );
            assertThat(
                "the generational file retains commit A's midpoint even though commit B re-lists it at a new location with a new range",
                searchDirectory.getTimestampMillis(genFile),
                equalTo(BlobFileRanges.midpointMillisOrUnknownForCache(timeRangeA))
            );
            assertThat(
                "unknown file returns UNKNOWN_TIMESTAMP",
                searchDirectory.getTimestampMillis("unknown-file"),
                equalTo(UNKNOWN_TIMESTAMP)
            );
        }
    }

    /**
     * Deterministic reproduction of the non-PIT ("deferred refresh") production failure
     * {@code IllegalStateException: Cannot acquire [term=..., gen=...] for generational file [...]}.
     * <p>
     * The search shard applies commit notifications one batch at a time via {@link SearchDirectory#updateCommit}. Each notification
     * only ever references a single BCC (generational files are carried over into the latest BCC), so no assertion is tripped. However,
     * {@code mergeMetadata} pins every generational file to its <em>first-seen</em> BCC ({@code putIfAbsent}), so once soft-deletes are
     * introduced in two different flushes the live commit references generational files across two distinct BCCs, while the reader that
     * would open them may lag behind (the {@link StatelessReaderHeapBreaker#LIMIT_SETTING stateless.search.reader_heap_breaker.limit}
     * breaker defers the refresh; only {@code segmentInfosAndCommit} is reverted, not the merged metadata / pins). When the lagging
     * refresh finally opens the older segment's generational file for the first time, it must acquire the BCC that file was first
     * written to.
     * <p>
     * Before the fix, only the latest notification's BCC is pinned, so acquiring the older BCC throws and the refresh fails the shard.
     * The fix pins every BCC referenced by a live generational file, so the open succeeds.
     */
    public void testOpeningGenerationalFileFromEarlierBccAfterCommitAdvanced() throws IOException {
        var regionSize = ByteSizeValue.ofBytes(4096);
        var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);
        try (var node = createFakeStatelessNode(regionSize, cacheSize)) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            final var blobContainer = searchDirectory.getBlobContainer(1L);

            final var bcc1 = new PrimaryTermAndGeneration(1L, 1L);
            final var bcc2 = new PrimaryTermAndGeneration(1L, 2L);

            final var fileSeg0 = "_0.cfs";
            final var fileSeg1 = "_1.cfs";
            final var genFileSeg0 = "_0_1.fnm"; // soft-delete of segment _0, first written into BCC (1,1)
            final var genFileSeg1 = "_1_1.fnm"; // soft-delete of segment _1, first written into BCC (1,2)

            // Backing bytes for the two BCC blobs so the generational files can actually be opened once their BCC is pinned.
            writeBlob(blobContainer, BccBlob.blobNameFromGeneration(1L), 300);
            writeBlob(blobContainer, BccBlob.blobNameFromGeneration(2L), 300);

            // Notification for the commit in BCC (1,1): segment _0 and its first soft-delete gen file, all internal to BCC (1,1).
            searchDirectory.updateCommit(
                createCommitWithTimestamp(
                    node.shardId,
                    1L,
                    Map.of(fileSeg0, createBlobLocation(1L, 1L, 0L, 100L), genFileSeg0, createBlobLocation(1L, 1L, 100L, 100L)),
                    Set.of(fileSeg0, genFileSeg0),
                    null
                )
            );

            // Notification for the commit in BCC (1,2): introduces segment _1 and its soft-delete gen file (first seen in BCC (1,2)),
            // and carries the earlier _0 gen file over into BCC (1,2). This notification still references a single BCC (1,2), matching
            // production carry-over, so the pre-fix single-BCC pinning path is exercised without tripping any assertion.
            searchDirectory.updateCommit(
                createCommitWithTimestamp(
                    node.shardId,
                    2L,
                    Map.of(
                        fileSeg0,
                        createBlobLocation(1L, 1L, 0L, 100L), // referenced, unchanged (still in BCC (1,1))
                        fileSeg1,
                        createBlobLocation(1L, 2L, 0L, 100L),
                        genFileSeg0,
                        createBlobLocation(1L, 2L, 100L, 100L), // carried over into BCC (1,2)
                        genFileSeg1,
                        createBlobLocation(1L, 2L, 200L, 100L)
                    ),
                    Set.of(fileSeg1, genFileSeg0, genFileSeg1),
                    null
                )
            );

            // putIfAbsent keeps _0's gen file pinned to its first-seen BCC (1,1); _1's gen file is in BCC (1,2): the live commit is
            // multi-BCC.
            assertThat(asInstanceOf(BccBlob.class, searchDirectory.getBlobLocation(genFileSeg0).blob()).termAndGeneration(), equalTo(bcc1));
            assertThat(asInstanceOf(BccBlob.class, searchDirectory.getBlobLocation(genFileSeg1).blob()).termAndGeneration(), equalTo(bcc2));

            // The lagging refresh opens the older segment's generational file for the first time: it must acquire BCC (1,1).
            // Before the fix this throws "Cannot acquire [term=1, gen=1] for generational file [_0_1.liv]" because only the latest
            // notification's BCC (1,2) was pinned; after the fix BCC (1,1) is pinned too and the open succeeds.
            try (var input = searchDirectory.openInput(genFileSeg0, IOContext.DEFAULT)) {
                assertThat(input.length(), equalTo(100L));
            }

            // Every BCC referenced by a live generational file must be pinned so that opening any of them can acquire its BCC.
            assertThat(searchDirectory.getAcquiredGenerationalFileTermAndGenerations(), containsInAnyOrder(bcc1, bcc2));
        }
    }

    private static void writeBlob(BlobContainer blobContainer, String blobName, int length) throws IOException {
        blobContainer.writeBlob(
            OperationPurpose.INDICES,
            blobName,
            new ByteArrayInputStream(randomByteArrayOfLength(length)),
            length,
            false
        );
    }

    public void testOnDemandReadStampsRegions() throws IOException {
        var regionSize = ByteSizeValue.ofBytes(4096);
        var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);
        final var capturingPolicy = new TimestampCapturingEvictionPolicy();
        try (var node = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
                    .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
                    .build();
            }

            @Override
            protected SearchDirectory createSearchDirectory(
                StatelessSharedBlobCacheService sharedCacheService,
                ShardId shardId,
                CacheBlobReaderService cacheBlobReaderService,
                MutableObjectStoreUploadTracker objectStoreUploadTracker
            ) {
                return new SearchDirectory(
                    sharedCacheService,
                    cacheBlobReaderService,
                    objectStoreUploadTracker,
                    shardId,
                    true,
                    IndexVersion.current()
                );
            }

            @Override
            protected StatelessSharedBlobCacheService createCacheService(
                NodeEnvironment nodeEnvironment,
                Settings settings,
                ThreadPool threadPool,
                MeterRegistry meterRegistry
            ) {
                return new StatelessSharedBlobCacheService(
                    nodeEnvironment,
                    settings,
                    clusterSettings,
                    threadPool,
                    BlobCacheMetrics.NOOP,
                    capturingPolicy,
                    System::nanoTime,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
                ) {};
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                // Return synthetic bytes for any range request so the on-demand read actually populates a cache region.
                return FakeStatelessNode.syntheticBytesContainer(innerContainer);
            }
        }) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            final var range = new TimestampFieldValueRange(1000L, 2000L);
            final var locationWithTs = createBlobLocation(1L, 1L, 0L, regionSize.getBytes());
            final var locationWithoutTs = createBlobLocation(1L, 2L, 0L, regionSize.getBytes());
            final var withTimestamp = new BlobFileRanges(locationWithTs, range);
            final var withoutTimestamp = new BlobFileRanges(locationWithoutTs, null);
            searchDirectory.mergeMetadata(Map.of("file-with-ts", withTimestamp, "file-without-ts", withoutTimestamp), false);
            // Mark the latest BCC as uploaded so the cache reader routes both files through the object store path
            searchDirectory.updateLatestUploadedBcc(new PrimaryTermAndGeneration(1L, 2L));

            try (var input = searchDirectory.openInput("file-with-ts", IOContext.DEFAULT)) {
                // Reading a byte triggers slot assignment and fires EvictionPolicy.onCached on the live region.
                input.readByte();
            }
            try (var input = searchDirectory.openInput("file-without-ts", IOContext.DEFAULT)) {
                input.readByte();
            }

            final var keyWithTs = new FileCacheKey(node.shardId, 1L, locationWithTs.blobName());
            final var keyWithoutTs = new FileCacheKey(node.shardId, 1L, locationWithoutTs.blobName());
            final long expectedForKnownRange = BlobFileRanges.midpointMillisOrUnknownForCache(range);
            final var capturedWithTs = capturingPolicy.capturedTimestamps(keyWithTs);
            assertThat("file-with-ts should have cached one region", capturedWithTs, hasSize(1));
            assertThat(
                "live CacheRegion for file-with-ts (non-null range) should carry the per-CC midpoint",
                capturedWithTs.getFirst(),
                equalTo(expectedForKnownRange)
            );
            final var capturedWithoutTs = capturingPolicy.capturedTimestamps(keyWithoutTs);
            assertThat("file-without-ts should have cached one region", capturedWithoutTs, hasSize(1));
            assertThat(
                "on a time-based shard, live CacheRegion for file-without-ts (null range) is floored to MINIMAL_CACHE_TIMESTAMP",
                capturedWithoutTs.getFirst(),
                equalTo(MINIMAL_CACHE_TIMESTAMP)
            );

            final var metadataBlobName = BccBlob.blobNameFromGeneration(3L);
            final var metadataTermAndGen = new PrimaryTermAndGeneration(1L, 3L);
            searchDirectory.updateLatestUploadedBcc(metadataTermAndGen);
            var metadataReadDirectory = searchDirectory.createNewInstance(
                searchDirectory.blobContainer.get(),
                true,
                Map.of(
                    metadataBlobName,
                    new BlobFileRanges(new BlobLocation(new BccBlob(metadataBlobName, metadataTermAndGen), 0L, regionSize.getBytes()))
                ),
                regionSize.getBytes()
            );
            try (var input = metadataReadDirectory.openInput(metadataBlobName, IOContext.DEFAULT)) {
                input.readByte();
            }
            final var metadataKey = new FileCacheKey(node.shardId, 1L, metadataBlobName);
            assertThat(
                "BCC metadata reads stamp cache regions with BACKFILL_IN_PROGRESS until backfill runs",
                capturingPolicy.capturedTimestamps(metadataKey),
                contains(SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP)
            );
        }
    }

    public void testBytesAccountingIsolatesWarmingFromCacheMissAndPrefetch() throws Exception {
        final var regionSize = ByteSizeValue.ofBytes(SharedBytes.PAGE_SIZE);
        final var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);

        try (var node = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), 1) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize)
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return FakeStatelessNode.syntheticBytesContainer(innerContainer);
            }
        }) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            final long blobLen = regionSize.getBytes();
            final var missLoc = createBlobLocation(1L, 1L, 0L, blobLen);
            final var prefetchBlob = new BccBlob(BccBlob.blobNameFromGeneration(2L), new PrimaryTermAndGeneration(1L, 2L));
            final var metaBlob = new BccBlob(BccBlob.blobNameFromGeneration(3L), new PrimaryTermAndGeneration(1L, 3L));
            final var warmBlob = new BccBlob(BccBlob.blobNameFromGeneration(4L), new PrimaryTermAndGeneration(1L, 4L));
            final var onlineWarmBlob = new BccBlob(BccBlob.blobNameFromGeneration(5L), new PrimaryTermAndGeneration(1L, 5L));

            final String missFile = "miss-file";
            searchDirectory.updateLatestUploadedBcc(new PrimaryTermAndGeneration(1L, 5L));
            searchDirectory.mergeMetadata(Map.of(missFile, new BlobFileRanges(missLoc, null)), false);

            // 1. CacheMiss read counts as read, not warmed or prefetched.
            try (var input = searchDirectory.openInput(missFile, IOContext.DEFAULT)) {
                input.readByte();
            }
            final long readAfterMiss = searchDirectory.totalBytesReadFromObjectStore();
            assertThat(readAfterMiss, greaterThan(0L));
            assertThat(searchDirectory.totalBytesWarmedFromObjectStore(), equalTo(0L));
            assertThat(searchDirectory.totalBytesPrefetchedFromObjectStore(), equalTo(0L));

            // 2. Commit prefetch reader counts as prefetched, not warmed or read.
            final var prefetchReader = searchDirectory.getCacheBlobReaderForPreFetching(prefetchBlob, true);
            final var prefetchDone = new PlainActionFuture<Void>();
            prefetchReader.getRangeInputStream(0L, Math.toIntExact(blobLen), ActionListener.wrap(in -> {
                try (in) {
                    in.readAllBytes();
                }
                prefetchDone.onResponse(null);
            }, prefetchDone::onFailure));
            safeGet(prefetchDone);
            final long prefetchedAfterCommitPrefetch = searchDirectory.totalBytesPrefetchedFromObjectStore();
            assertThat(prefetchedAfterCommitPrefetch, greaterThan(0L));
            assertThat(searchDirectory.totalBytesWarmedFromObjectStore(), equalTo(0L));
            assertThat(searchDirectory.totalBytesReadFromObjectStore(), equalTo(readAfterMiss));

            // 3. Metadata-read directory counts as warmed, not prefetched or read.
            final var metaDir = searchDirectory.createMetadataReadDirectory(randomBoolean())
                .createPerBccMetadataReadDirectory(
                    Map.of(metaBlob.blobName(), new BlobFileRanges(new BlobLocation(metaBlob, 0L, blobLen), null)),
                    blobLen
                );
            try (var input = metaDir.openInput(metaBlob.blobName(), IOContext.DEFAULT)) {
                input.readByte();
            }
            final long warmedAfterMeta = searchDirectory.totalBytesWarmedFromObjectStore();
            assertThat(warmedAfterMeta, greaterThan(0L));
            assertThat(searchDirectory.totalBytesPrefetchedFromObjectStore(), equalTo(prefetchedAfterCommitPrefetch));
            assertThat(searchDirectory.totalBytesReadFromObjectStore(), equalTo(readAfterMiss));

            // 4. Offline warming reader counts as warmed.
            final var warmDone = new PlainActionFuture<Void>();
            node.threadPool.generic().execute(() -> {
                final var warmReader = searchDirectory.getCacheBlobReaderForWarming(warmBlob);
                warmReader.getRangeInputStream(0L, Math.toIntExact(blobLen), ActionListener.wrap(in -> {
                    try (in) {
                        in.readAllBytes();
                    }
                    warmDone.onResponse(null);
                }, warmDone::onFailure));
            });
            safeGet(warmDone);
            final long warmedAfterOfflineWarm = searchDirectory.totalBytesWarmedFromObjectStore();
            assertThat(warmedAfterOfflineWarm, greaterThan(warmedAfterMeta));

            // 5. Online prewarming reader counts as warmed.
            final var onlineWarmDone = new PlainActionFuture<Void>();
            final var onlineWarmReader = searchDirectory.getCacheBlobReaderForSearchOnlineWarming(onlineWarmBlob);
            onlineWarmReader.getRangeInputStream(0L, Math.toIntExact(blobLen), ActionListener.wrap(in -> {
                try (in) {
                    in.readAllBytes();
                }
                onlineWarmDone.onResponse(null);
            }, onlineWarmDone::onFailure));
            safeGet(onlineWarmDone);
            assertThat(searchDirectory.totalBytesWarmedFromObjectStore(), greaterThan(warmedAfterOfflineWarm));
            assertThat(searchDirectory.totalBytesPrefetchedFromObjectStore(), equalTo(prefetchedAfterCommitPrefetch));
            assertThat(searchDirectory.totalBytesReadFromObjectStore(), equalTo(readAfterMiss));
        }
    }

    public void testResolveRegionTimestampMillisFallback() throws IOException {
        final var range = new TimestampFieldValueRange(1000L, 2000L);
        final long rangeMidpoint = BlobFileRanges.midpointMillisOrUnknownForCache(range);
        final var regionSize = ByteSizeValue.ofBytes(4096);
        final var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);

        // Time-based shard with default eviction policy: metadata-read directories inherit the shard terminal fallback.
        try (var node = createFakeStatelessNode(regionSize, cacheSize, true, false)) {
            final var directory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            assertThat(
                "unexpected time-based terminal fallback",
                directory.fallbackRegionTimestampMillis(),
                equalTo(MINIMAL_CACHE_TIMESTAMP)
            );
            assertThat("known raw timestamp should be preserved", directory.resolveRegionTimestampMillis(5000L), equalTo(5000L));
            assertThat(
                "unknown raw timestamp should fall back to MINIMAL on time-based shards",
                directory.resolveRegionTimestampMillis(UNKNOWN_TIMESTAMP),
                equalTo(MINIMAL_CACHE_TIMESTAMP)
            );
            assertThat(
                "null range should fall back to MINIMAL on time-based shards",
                directory.resolveRegionTimestampMillis(null),
                equalTo(MINIMAL_CACHE_TIMESTAMP)
            );
            assertThat("range should resolve to its midpoint", directory.resolveRegionTimestampMillis(range), equalTo(rangeMidpoint));
            assertThat(
                "metadata-read directory should inherit shard terminal fallback when backfill is disabled",
                directory.createMetadataReadDirectory(false).fallbackRegionTimestampMillis(),
                equalTo(MINIMAL_CACHE_TIMESTAMP)
            );
            assertThat(
                "metadata-read directory should stamp BACKFILL_IN_PROGRESS when backfill is enabled",
                directory.createMetadataReadDirectory(true).fallbackRegionTimestampMillis(),
                equalTo(BACKFILL_IN_PROGRESS_TIMESTAMP)
            );
            assertThat(
                "backfill should be disabled when the eviction policy has no timestamp protection",
                directory.timestampBackfillEnabled(),
                equalTo(false)
            );
        }

        try (var node = createFakeStatelessNode(regionSize, cacheSize, false, false)) {
            var directory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            assertThat(
                "unexpected non-time-based terminal fallback",
                directory.fallbackRegionTimestampMillis(),
                equalTo(UNKNOWN_TIMESTAMP)
            );
            assertThat("known raw timestamp should be preserved", directory.resolveRegionTimestampMillis(5000L), equalTo(5000L));
            assertThat(
                "unknown raw timestamp should stay UNKNOWN on non-time-based shards",
                directory.resolveRegionTimestampMillis(UNKNOWN_TIMESTAMP),
                equalTo(UNKNOWN_TIMESTAMP)
            );
            assertThat(
                "null range should resolve to UNKNOWN_TIMESTAMP on non-time-based shards",
                directory.resolveRegionTimestampMillis(null),
                equalTo(UNKNOWN_TIMESTAMP)
            );
            assertThat("range should resolve to its midpoint", directory.resolveRegionTimestampMillis(range), equalTo(rangeMidpoint));
            assertThat(
                "metadata-read directory should inherit shard terminal fallback when backfill is disabled",
                directory.createMetadataReadDirectory(false).fallbackRegionTimestampMillis(),
                equalTo(UNKNOWN_TIMESTAMP)
            );
            assertThat("backfill should be disabled on non-time-based shards", directory.timestampBackfillEnabled(), equalTo(false));
        }

        // Time-based shard with timestamp backfill enabled.
        try (var node = createFakeStatelessNode(regionSize, cacheSize, true, true)) {
            assertThat(
                "backfill should be enabled when the eviction policy has timestamp protection",
                SearchDirectory.unwrapDirectory(node.searchStore.directory()).timestampBackfillEnabled(),
                equalTo(true)
            );
        }
    }

    public void testResolveRegionTimestampMillisFallbackForPreTimestampFieldIndices() throws IOException {
        // If minimum compatible grows beyond TIMESTAMP_FIELD_VALUE_RANGE_INTRODUCED_VERSION, this test and overall logic can be removed.
        assumeTrue(
            "requires MINIMUM_COMPATIBLE to be below TIMESTAMP_FIELD_VALUE_RANGE_INTRODUCED_VERSION",
            IndexVersions.MINIMUM_COMPATIBLE.before(SearchDirectory.TIMESTAMP_FIELD_VALUE_RANGE_INTRODUCED_VERSION)
        );

        final var range = new TimestampFieldValueRange(1000L, 2000L);
        final long rangeMidpoint = BlobFileRanges.midpointMillisOrUnknownForCache(range);
        final var regionSize = ByteSizeValue.ofBytes(4096);
        final var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);
        final var preFieldVersion = IndexVersionUtils.randomPreviousCompatibleWriteVersion(
            SearchDirectory.TIMESTAMP_FIELD_VALUE_RANGE_INTRODUCED_VERSION
        );

        // Time-based index created before the field-introduction version: null range falls back to the pre-timestamp fallback.
        try (var node = createFakeStatelessNode(regionSize, cacheSize, true, false, preFieldVersion)) {
            var directory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            assertThat(
                "pre-field time-based shard should use the pre-timestamp fallback",
                directory.fallbackRegionTimestampMillis(),
                equalTo(SearchDirectory.PRE_TIMESTAMP_FIELD_FALLBACK_MILLIS)
            );
            assertThat(
                "null range should resolve to the pre-timestamp fallback on pre-field time-based shards",
                directory.resolveRegionTimestampMillis(null),
                equalTo(SearchDirectory.PRE_TIMESTAMP_FIELD_FALLBACK_MILLIS)
            );
            assertThat(
                "unknown raw timestamp should fall back to the pre-timestamp fallback on pre-field time-based shards",
                directory.resolveRegionTimestampMillis(UNKNOWN_TIMESTAMP),
                equalTo(SearchDirectory.PRE_TIMESTAMP_FIELD_FALLBACK_MILLIS)
            );
            assertThat("known raw timestamp should be preserved", directory.resolveRegionTimestampMillis(5000L), equalTo(5000L));
            assertThat(
                "a real range should still resolve to its midpoint",
                directory.resolveRegionTimestampMillis(range),
                equalTo(rangeMidpoint)
            );
            assertThat(
                "metadata-read directory should inherit the pre-timestamp fallback when backfill is disabled",
                directory.createMetadataReadDirectory(false).fallbackRegionTimestampMillis(),
                equalTo(SearchDirectory.PRE_TIMESTAMP_FIELD_FALLBACK_MILLIS)
            );
        }

        // Time-based index created exactly at the field-introduction version: unchanged MINIMAL_CACHE_TIMESTAMP fallback.
        try (
            var node = createFakeStatelessNode(
                regionSize,
                cacheSize,
                true,
                false,
                SearchDirectory.TIMESTAMP_FIELD_VALUE_RANGE_INTRODUCED_VERSION
            )
        ) {
            var directory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            assertThat(
                "time-based shard created on the field-introduction version should not use the pre-timestamp fallback",
                directory.fallbackRegionTimestampMillis(),
                equalTo(MINIMAL_CACHE_TIMESTAMP)
            );
        }

        // Random post-field version
        final var postFieldVersion = IndexVersionUtils.randomVersionOnOrAfter(
            SearchDirectory.TIMESTAMP_FIELD_VALUE_RANGE_INTRODUCED_VERSION
        );
        try (var node = createFakeStatelessNode(regionSize, cacheSize, true, false, postFieldVersion)) {
            var directory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            assertThat(
                "time-based shard created after the field-introduction version should not use the pre-timestamp fallback",
                directory.fallbackRegionTimestampMillis(),
                equalTo(MINIMAL_CACHE_TIMESTAMP)
            );
        }

        // Non-time-based index with any version: still UNKNOWN, gated by hasTimestampField.
        try (var node = createFakeStatelessNode(regionSize, cacheSize, false, false, IndexVersionUtils.randomWriteVersion())) {
            var directory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            assertThat(
                "non-time-based shard should stay UNKNOWN regardless of creation version",
                directory.fallbackRegionTimestampMillis(),
                equalTo(UNKNOWN_TIMESTAMP)
            );
        }
    }

    /**
     * Recovery-time backfill with {@code clearOrphans=true} must re-stamp orphaned BACKFILL_IN_PROGRESS_TIMESTAMP
     * regions to MINIMAL_CACHE_TIMESTAMP while resolving re-read blobs to their real timestamps.
     */
    @TestLogging(reason = "testing backfill logging", value = "org.elasticsearch.xpack.stateless.lucene.SearchDirectory:DEBUG")
    public void testRecoveryBackfillClearsOrphanedBackfillInProgressRegions() throws IOException {
        var regionSize = ByteSizeValue.ofBytes(4096);
        var cacheSize = ByteSizeValue.ofBytes(regionSize.getBytes() * 100L);
        final var capturingPolicy = new TimestampCapturingEvictionPolicy();
        final var creationVersion = IndexVersionUtils.randomWriteVersion();
        try (var node = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                    .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
                    .put(SearchCommitPrefetcherDynamicSettings.STATELESS_SEARCH_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), true)
                    .build();
            }

            @Override
            protected SearchDirectory createSearchDirectory(
                StatelessSharedBlobCacheService sharedCacheService,
                ShardId shardId,
                CacheBlobReaderService cacheBlobReaderService,
                MutableObjectStoreUploadTracker objectStoreUploadTracker
            ) {
                // Force time-based caching on so metadata reads stamp BACKFILL_IN_PROGRESS.
                return new SearchDirectory(
                    sharedCacheService,
                    cacheBlobReaderService,
                    objectStoreUploadTracker,
                    shardId,
                    true,
                    creationVersion
                );
            }

            @Override
            protected StatelessSharedBlobCacheService createCacheService(
                NodeEnvironment nodeEnvironment,
                Settings settings,
                ThreadPool threadPool,
                MeterRegistry meterRegistry
            ) {
                return new StatelessSharedBlobCacheService(
                    nodeEnvironment,
                    settings,
                    clusterSettings,
                    threadPool,
                    BlobCacheMetrics.NOOP,
                    capturingPolicy,
                    System::nanoTime,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    new ThreadLocalDirectoryMetricHolder<>(BlobStoreCacheDirectoryMetrics::new)
                ) {};
            }
        }) {
            final var searchDirectory = SearchDirectory.unwrapDirectory(node.searchStore.directory());
            assertTrue(
                "test requires metadata-read backfill (time-based caching + timestamp backfill setting) to be enabled",
                searchDirectory.timestampBackfillEnabled()
            );

            final long primaryTerm = 1L;
            final var orphanTermAndGen = new PrimaryTermAndGeneration(primaryTerm, 1L);
            final var reReadTermAndGen = new PrimaryTermAndGeneration(primaryTerm, 2L);
            final var orphanBlobName = BccBlob.blobNameFromGeneration(orphanTermAndGen.generation());
            final var reReadBlobName = BccBlob.blobNameFromGeneration(reReadTermAndGen.generation());

            final var orphanKey = new FileCacheKey(node.shardId, primaryTerm, orphanBlobName);
            final var reReadKey = new FileCacheKey(node.shardId, primaryTerm, reReadBlobName);
            // Simulate two regions left pinned with the sentinel by earlier (unfinished) metadata reads.
            populateBackfillInProgressRegion(node.sharedCacheService, orphanKey, regionSize.getBytes());
            populateBackfillInProgressRegion(node.sharedCacheService, reReadKey, regionSize.getBytes());

            // At cache time both regions were stamped with the sentinel and neither has been evicted.
            assertThat(capturingPolicy.capturedTimestamps(orphanKey), contains(SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP));
            assertThat(capturingPolicy.capturedTimestamps(reReadKey), contains(SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP));
            assertThat(capturingPolicy.liveTimestamps(orphanKey), contains(SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP));
            assertThat(capturingPolicy.liveTimestamps(reReadKey), contains(SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP));

            // A subsequent recovery on the same node re-reads only the latest BCC blob and backfills it with its real timestamp, clearing
            // any orphaned sentinel regions left behind by earlier (unfinished) reads.
            final long reReadTimestamp = randomLongBetween(1L, 1_000_000L);
            assertThatLogger(
                () -> searchDirectory.backfillMetadataReadTimestamps(Map.of(reReadKey, reReadTimestamp), true),
                SearchDirectory.class,
                new MockLog.SeenEventExpectation(
                    "backfilling log",
                    SearchDirectory.class.getCanonicalName(),
                    Level.DEBUG,
                    node.shardId + " backfilled [1] timestamps (clearOrphans=[true]) in [*s]"
                )
            );

            assertThat(
                "the re-read blob's region is resolved to its real timestamp",
                capturingPolicy.liveTimestamps(reReadKey),
                contains(reReadTimestamp)
            );
            assertThat(
                "the orphaned sentinel region is cleared to the minimal timestamp so it is no longer pinned",
                capturingPolicy.liveTimestamps(orphanKey),
                contains(MINIMAL_CACHE_TIMESTAMP)
            );
        }
    }

    private static void populateBackfillInProgressRegion(
        StatelessSharedBlobCacheService cacheService,
        FileCacheKey cacheKey,
        long blobLength
    ) {
        var future = new PlainActionFuture<Boolean>();
        cacheService.maybeFetchRegion(
            cacheKey,
            0,
            blobLength,
            (channel, channelPos, streamFactory, relativePos, length, progressUpdater, completionListener) -> {
                progressUpdater.accept(length);
                completionListener.onResponse(null);
            },
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP,
            future
        );
        assertTrue("populating a sentinel region must succeed", future.actionGet());
    }

    private static StatelessCompoundCommit createCommit(ShardId shardId, List<BlobLocation> commitLocations, List<String> files) {
        Map<String, BlobLocation> commitFiles = new HashMap<>(commitLocations.size(), 1.0f);
        for (int i = 0; i < commitLocations.size(); i++) {
            commitFiles.put(files.get(i), commitLocations.get(i));
        }
        return new StatelessCompoundCommit(
            shardId,
            new PrimaryTermAndGeneration(1L, 1L),
            1L,
            "_na_",
            commitFiles,
            commitFiles.values().stream().mapToLong(BlobLocation::fileLength).sum(),
            commitFiles.keySet(),
            0L,
            InternalFilesReplicatedRanges.EMPTY,
            Map.of(),
            null
        );
    }

    private static StatelessCompoundCommit createCommitWithTimestamp(
        ShardId shardId,
        long generation,
        Map<String, BlobLocation> commitFiles,
        Set<String> internalFiles,
        @Nullable TimestampFieldValueRange timestampRange
    ) {
        return new StatelessCompoundCommit(
            shardId,
            new PrimaryTermAndGeneration(1L, generation),
            1L,
            "_na_",
            commitFiles,
            commitFiles.values().stream().mapToLong(BlobLocation::fileLength).sum(),
            internalFiles,
            50L,
            InternalFilesReplicatedRanges.EMPTY,
            Map.of(),
            timestampRange
        );
    }

    private List<BlobLocation> createBlobLocations(String blobName, int n) {
        List<BlobLocation> locations = new ArrayList<>();
        int offset = randomIntBetween(0, 500);  // model some initial offset in the File
        int length = randomIntBetween(10, 200);  // some small file length initially
        for (int i = 0; i < n; i++) {
            var termAndGeneration = new PrimaryTermAndGeneration(1, BccBlob.parseGenerationFromBlobName(blobName));
            locations.add(new BlobLocation(new BccBlob(blobName, termAndGeneration), offset, length));
            offset += length;
            // randomly increase next file length a bit
            length += randomIntBetween(50, 200);
        }
        return locations;
    }

    private record ChecksummedFile(String fileName, long fileLength, long fileOffset, long fileChecksum, long blobLength) {}

    private static class ChecksummedFilesInputStream extends InputStream {

        private final Iterator<ChecksummedFile> iterator;
        private final Path directory;

        private InputStream current;
        private long bytesRead;

        private ChecksummedFilesInputStream(Path directory, List<ChecksummedFile> commitsFiles) {
            this.iterator = commitsFiles.iterator();
            this.directory = directory;
        }

        private InputStream nextStream() {
            var next = iterator.next();
            try {
                InputStream stream = new BufferedInputStream(Files.newInputStream(directory.resolve(next.fileName())));
                // check if some padding bytes are needed, and if so add them now
                int padding = Math.toIntExact(next.blobLength() - next.fileLength() - next.fileOffset());
                if (padding > 0) {
                    byte[] bytes = new byte[padding];
                    Arrays.fill(bytes, (byte) 0);
                    stream = new SequenceInputStream(stream, new ByteArrayInputStream(bytes));
                }
                return stream;
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        private void closeStreamAndNullify() throws IOException {
            try {
                IOUtils.close(current);
            } finally {
                current = null;
            }
        }

        @Override
        public int read() throws IOException {
            if (current == null) {
                if (iterator.hasNext() == false) {
                    return -1;
                }
                current = nextStream();
            }
            int read = current.read();
            if (read == -1) {
                closeStreamAndNullify();
                return read();
            }
            bytesRead += 1;
            return read;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (current == null) {
                if (iterator.hasNext() == false) {
                    return -1;
                }
                current = nextStream();
            }
            int read = current.read(b, off, len);
            if (read == -1) {
                closeStreamAndNullify();
                return read(b, off, len);
            }
            bytesRead += read;
            return read;
        }

        @Override
        public void close() throws IOException {
            closeStreamAndNullify();
        }
    }
}
