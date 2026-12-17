/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.FilterStreamInput;
import org.elasticsearch.common.lucene.store.BytesReferenceIndexInput;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Streams;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.engine.LuceneSegmentsMetadata;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.stateless.StatelessPlugin.MERGE_BLOBS_ENABLED;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

public class VirtualBatchedCompoundCommitTests extends ESTestCase {

    public void testWrittenBatchedCompoundCommitCanBeRead() throws Exception {
        Map<String, BlobLocation> uploadedBlobLocations = new HashMap<>();
        Map<String, BytesReference> batchedCompoundCommitBlobs = new HashMap<>();

        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var numberOfBatches = randomIntBetween(2, 4);
            for (int batchNumber = 1; batchNumber <= numberOfBatches; batchNumber++) {

                var numberOfNewCommits = randomIntBetween(1, 4);
                var indexCommits = fakeNode.generateIndexCommits(numberOfNewCommits);

                long firstCommitGeneration = indexCommits.get(0).getGeneration();
                var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                    fakeNode.shardId,
                    fakeNode.indexingStore.directory(),
                    "node-id",
                    primaryTerm,
                    firstCommitGeneration,
                    uploadedBlobLocations::get,
                    ESTestCase::randomNonNegativeLong,
                    fakeNode.sharedCacheService.getRegionSize(),
                    randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
                );
                for (StatelessCommitRef statelessCommitRef : indexCommits) {
                    assertTrue(
                        virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY)
                    );
                }
                virtualBatchedCompoundCommit.freeze();

                try (BytesStreamOutput output = new BytesStreamOutput()) {
                    assertTrue(virtualBatchedCompoundCommit.isFrozen());
                    try (var frozenInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                        Streams.copy(frozenInputStream, output, false);
                    }
                    var batchedCompoundCommit = virtualBatchedCompoundCommit.getFrozenBatchedCompoundCommit();
                    virtualBatchedCompoundCommit.close();

                    var serializedBatchedCompoundCommit = output.bytes();
                    batchedCompoundCommitBlobs.put(virtualBatchedCompoundCommit.getBlobName(), serializedBatchedCompoundCommit);

                    BatchedCompoundCommit deserializedBatchedCompoundCommit = deserializeBatchedCompoundCommit(
                        virtualBatchedCompoundCommit.getBlobName(),
                        output
                    );
                    assertEquals(batchedCompoundCommit, deserializedBatchedCompoundCommit);
                    assertEquals(output.size(), batchedCompoundCommit.calculateBccBlobLength());

                    // Ensure that the contents written into the blob store are the same as the local files
                    for (StatelessCompoundCommit compoundCommit : deserializedBatchedCompoundCommit.compoundCommits()) {
                        // Update uploaded blob locations that can be used in the next batched compound commits
                        uploadedBlobLocations.putAll(compoundCommit.commitFiles());

                        Map<String, BlobLocation> commitFiles = compoundCommit.commitFiles();
                        // Make sure that all internal files are on the same blob
                        Set<String> internalFiles = compoundCommit.getInternalFiles();
                        internalFiles.forEach(f -> assertEquals(virtualBatchedCompoundCommit.getBlobName(), commitFiles.get(f).blobName()));
                        // Check that internalFiles are sorted according to the file size and name
                        assertThat(
                            internalFiles.stream().sorted(Comparator.comparingLong(e -> commitFiles.get(e).offset())).toList(),
                            equalTo(
                                internalFiles.stream()
                                    .sorted(Comparator.<String>comparingLong(e -> commitFiles.get(e).fileLength()).thenComparing(it -> it))
                                    .toList()
                            )
                        );

                        for (Map.Entry<String, BlobLocation> commitFileBlobLocation : compoundCommit.commitFiles().entrySet()) {
                            var fileName = commitFileBlobLocation.getKey();
                            var blobLocation = commitFileBlobLocation.getValue();

                            // TODO: compare checksums instead
                            byte[] batchedCompoundCommitFileContents = readFileFromBlob(batchedCompoundCommitBlobs, blobLocation);
                            byte[] localFileContents = readLocalFile(fakeNode, fileName);
                            assertArrayEquals(batchedCompoundCommitFileContents, localFileContents);
                        }
                    }
                }
            }
        }
    }

    // generate a commit, corrupt some files, and expect a CorruptIndexException while uploading it
    public void testVirtualBatchedCompoundCommitVerifiesIndexFileIntegrity() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            // create commit and install in VBCC
            var commit = fakeNode.generateIndexCommits(1).getFirst();

            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commit.getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            assertTrue(virtualBatchedCompoundCommit.appendCommit(commit, randomBoolean(), LuceneSegmentsMetadata.EMPTY));

            virtualBatchedCompoundCommit.freeze();

            // corrupt a random subset of commit files
            var fsPath = fakeNode.indexingShardPath.resolveIndex();
            for (var toCorrupt : randomNonEmptySubsetOf(commit.getCommitFiles())) {
                var targetPath = fsPath.resolve(toCorrupt);

                var targetFile = FileChannel.open(targetPath, StandardOpenOption.READ, StandardOpenOption.WRITE);
                long position = randomLongBetween(0, targetFile.size() - 1);
                logger.info("corrupting {} at {}", targetPath, position);

                var buf = ByteBuffer.allocate(1);
                assertEquals(1, targetFile.read(buf, position));
                buf.flip();

                byte b = buf.get();
                buf.clear();

                buf.put((byte) ~b);
                buf.flip();
                assertEquals(1, targetFile.write(buf, position));

                targetFile.close();
            }

            // expect CorruptIndexException when the VBCC upload stream is consumed.
            // At least AWS SDKv1 doesn't read to EOF or close the input stream until after it has finished writing the object
            // (as a way to make reads retryable), so we emulate that here (ES-10931)
            final int commitSize = (int) virtualBatchedCompoundCommit.getTotalSizeInBytes();
            try (var frozenInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                var output = new byte[commitSize];
                assertThrows(CorruptIndexException.class, () -> Streams.readFully(frozenInputStream, output, 0, output.length));
            }

            // verify that corruption is also detected when reading the VBCC in chunks (as for concurrent multipart uploads)
            final int chunkSize = randomIntBetween(100, 1000);
            assertThrows(CorruptIndexException.class, () -> {
                for (int i = 0; i < commitSize; i += chunkSize) {
                    int len = Math.min(chunkSize, commitSize - i);
                    var output = new byte[len];
                    try (var chunkStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload(i, len)) {
                        Streams.readFully(chunkStream, output, 0, len);
                    }
                }
            });
            virtualBatchedCompoundCommit.close();
        }
    }

    public void testAccumulatedCommitsAreReleasedOnceVirtualBatchedCompoundCommitIsClosed() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var numberOfCommits = randomIntBetween(2, 4);
            List<Long> closedCommitRefGenerations = new ArrayList<>();
            var commits = fakeNode.generateIndexCommits(numberOfCommits, false, true, closedCommitRefGenerations::add);

            long firstCommitGeneration = commits.get(0).getGeneration();
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                firstCommitGeneration,
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            for (StatelessCommitRef commit : commits) {
                assertTrue(virtualBatchedCompoundCommit.appendCommit(commit, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }

            assertThat(closedCommitRefGenerations, is(empty()));
            virtualBatchedCompoundCommit.incRef();

            virtualBatchedCompoundCommit.close();
            // There's still an outstanding ref (i.e. it's reading the local files)
            assertThat(closedCommitRefGenerations, is(empty()));

            virtualBatchedCompoundCommit.decRef();
            assertThat(closedCommitRefGenerations, hasSize(numberOfCommits));
            for (StatelessCommitRef commit : commits) {
                assertThat(closedCommitRefGenerations, hasItem(commit.getGeneration()));
            }
        }
    }

    public void testGetVirtualBatchedCompoundCommitBytesByRange() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            List<Long> closedCommitRefGenerations = new ArrayList<>();
            var commits = fakeNode.generateIndexCommits(randomIntBetween(1, 4), randomBoolean(), true, closedCommitRefGenerations::add);
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commits.get(0).getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            for (StatelessCommitRef statelessCommitRef : commits) {
                assertTrue(virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }
            virtualBatchedCompoundCommit.freeze();

            try (BytesStreamOutput output = new BytesStreamOutput()) {
                assertTrue(virtualBatchedCompoundCommit.isFrozen());
                try (var frozenInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                    Streams.copy(frozenInputStream, output, false);
                }
                var serializedBatchedCompoundCommit = output.bytes();

                BiConsumer<Long, Long> assertBytesRange = (offset, bytesToRead) -> {
                    var serializedBatchedCompoundCommitBytesRef = new BytesRef(
                        serializedBatchedCompoundCommit.toBytesRef().bytes,
                        offset.intValue(),
                        bytesToRead.intValue()
                    );
                    var bytesStreamOutput = new BytesStreamOutput(bytesToRead.intValue());
                    try {
                        virtualBatchedCompoundCommit.getBytesByRange(offset, bytesToRead, bytesStreamOutput);
                    } catch (IOException e) {
                        assert false : "Unexpected IOException: " + e.getMessage();
                    }
                    assertArrayEquals(
                        BytesRef.deepCopyOf(serializedBatchedCompoundCommitBytesRef).bytes,
                        BytesRef.deepCopyOf(bytesStreamOutput.bytes().toBytesRef()).bytes
                    );
                };

                // Read all vBCC
                assertBytesRange.accept(0L, (long) serializedBatchedCompoundCommit.length());

                // Edge cases
                assertBytesRange.accept(0L, 0L);
                assertBytesRange.accept(0L, 1L); // first byte
                assertBytesRange.accept((long) serializedBatchedCompoundCommit.length() - 1, 0L);
                assertBytesRange.accept((long) serializedBatchedCompoundCommit.length() - 1, 1L); // last byte
                assertBytesRange.accept((long) serializedBatchedCompoundCommit.length(), 0L);

                // Read first header
                var firstCC = virtualBatchedCompoundCommit.getPendingCompoundCommits().getFirst();
                long firstCCHeaderSize = VirtualBatchedCompoundCommitTestUtils.getHeaderSize(firstCC);
                assertBytesRange.accept(0L, firstCCHeaderSize);

                // Read first StatelessCompoundCommit (without header)
                long firstCCWithoutHeaderSize = firstCC.getStatelessCompoundCommit().sizeInBytes() - firstCCHeaderSize;
                assertBytesRange.accept(firstCCHeaderSize, firstCCWithoutHeaderSize);

                // Read first padding
                long firstCCPaddingSize = firstCC.getSizeInBytes() - firstCCHeaderSize - firstCCWithoutHeaderSize;
                assertBytesRange.accept(firstCCHeaderSize + firstCCWithoutHeaderSize, firstCCPaddingSize);
                assert firstCC.getSizeInBytes() == firstCCHeaderSize + firstCCWithoutHeaderSize + firstCCPaddingSize
                    : "the compound commit size "
                        + firstCC.getSizeInBytes()
                        + " is not equal to the sum of its parts of header "
                        + firstCCHeaderSize
                        + ", commit "
                        + firstCCWithoutHeaderSize
                        + " and padding "
                        + firstCCPaddingSize;

                // Read a random file
                StatelessCommitRef randomCommit = commits.get(randomIntBetween(0, commits.size() - 1));
                List<String> randomCommitFiles = randomCommit.getCommitFiles().stream().toList();
                String randomFile = randomCommitFiles.get(randomIntBetween(0, randomCommitFiles.size() - 1));
                BlobLocation randomBlobLocation = virtualBatchedCompoundCommit.getBlobLocation(randomFile);
                assertBytesRange.accept(randomBlobLocation.offset(), randomBlobLocation.fileLength());

                // Random range
                long randomOffset = randomLongBetween(0, serializedBatchedCompoundCommit.length() - 1);
                long randomBytesToRead = randomLongBetween(0, serializedBatchedCompoundCommit.length() - randomOffset);
                assertBytesRange.accept(randomOffset, randomBytesToRead);

                // Close vBCC and expect an exception when trying to read from it
                virtualBatchedCompoundCommit.close();
                ResourceNotFoundException exception = expectThrows(
                    ResourceNotFoundException.class,
                    () -> virtualBatchedCompoundCommit.getBytesByRange(
                        0L,
                        (long) serializedBatchedCompoundCommit.length(),
                        new BytesStreamOutput(serializedBatchedCompoundCommit.length())
                    )
                );
                assertThat(exception.getMessage(), containsString(fakeNode.shardId.toString()));
            }
        }
    }

    public void testRangedStreamsForUploadHaveTheBytesOfTheRange() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var commits = fakeNode.generateIndexCommits(randomIntBetween(1, 4), randomBoolean(), true, generation -> {});
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commits.get(0).getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            for (StatelessCommitRef statelessCommitRef : commits) {
                assertTrue(virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }
            virtualBatchedCompoundCommit.freeze();
            final byte[] blob;
            try (var frozenInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                blob = frozenInputStream.readAllBytes();
            }
            assertThat((long) blob.length, equalTo(virtualBatchedCompoundCommit.getTotalSizeInBytes()));

            // the ranges that start and end around the boundaries of the files and of the compound commits, which are the boundaries of the
            // parts of a multipart upload, and random ones
            record Range(int offset, int length) {}
            final var ranges = new ArrayList<Range>();
            ranges.add(new Range(0, blob.length));
            ranges.add(new Range(0, 0));
            ranges.add(new Range(blob.length, 0));
            for (var commit : commits) {
                for (String file : commit.getCommitFiles()) {
                    final var location = virtualBatchedCompoundCommit.getBlobLocation(file);
                    final int fileOffset = Math.toIntExact(location.offset());
                    final int fileEnd = fileOffset + Math.toIntExact(location.fileLength());
                    ranges.add(new Range(fileOffset, fileEnd - fileOffset));
                    final int beforeFile = Math.max(0, fileOffset - 1);
                    ranges.add(new Range(beforeFile, Math.min(blob.length - beforeFile, 2)));
                    final int beforeEnd = Math.max(0, fileEnd - 1);
                    ranges.add(new Range(beforeEnd, Math.min(blob.length - beforeEnd, 2)));
                    final int afterStart = Math.min(blob.length, fileOffset + 1);
                    ranges.add(new Range(afterStart, blob.length - afterStart));
                }
            }
            for (int i = 0; i < 20; i++) {
                final int offset = randomIntBetween(0, blob.length);
                ranges.add(new Range(offset, randomIntBetween(0, blob.length - offset)));
            }

            for (var range : ranges) {
                final var expected = Arrays.copyOfRange(blob, range.offset(), range.offset() + range.length());
                try (
                    var stream = randomBoolean()
                        ? virtualBatchedCompoundCommit.openRangedStream(range.offset(), range.length())
                        : virtualBatchedCompoundCommit.getFrozenInputStreamForUpload(range.offset(), range.length())
                ) {
                    assertThat(range.toString(), stream.readAllBytes(), equalTo(expected));
                }
            }

            // a ranged stream can be reset to a mark, which opens its slice again
            final int offset = randomIntBetween(0, blob.length - 1);
            final int length = randomIntBetween(1, blob.length - offset);
            try (var stream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload(offset, length)) {
                assertTrue(stream.markSupported());
                final int skipped = randomIntBetween(0, length);
                stream.skipNBytes(skipped);
                stream.mark(Integer.MAX_VALUE);
                final var first = stream.readNBytes(randomIntBetween(0, length - skipped));
                stream.reset();
                assertThat(stream.readNBytes(first.length), equalTo(first));
                assertThat(first, equalTo(Arrays.copyOfRange(blob, offset + skipped, offset + skipped + first.length)));
            }
        }
    }

    public void testUploadStreamHookSeesTheFilesThatAreOpenedAndTheResets() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var commits = fakeNode.generateIndexCommits(randomIntBetween(1, 4), randomBoolean(), true, generation -> {});
            final var openedFiles = new CopyOnWriteArrayList<String>();
            final var resets = new AtomicInteger();
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commits.get(0).getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize()),
                new VirtualBatchedCompoundCommit.UploadStreamHook() {
                    @Override
                    public InputStream openInternalFile(String filename, CheckedSupplier<InputStream, IOException> opener)
                        throws IOException {
                        openedFiles.add(filename);
                        return opener.get();
                    }

                    @Override
                    public void onReset() {
                        resets.incrementAndGet();
                    }
                }
            );
            for (StatelessCommitRef statelessCommitRef : commits) {
                assertTrue(virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }
            virtualBatchedCompoundCommit.freeze();
            final long totalSize = virtualBatchedCompoundCommit.getTotalSizeInBytes();

            try (var stream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                stream.readAllBytes();
            }
            final var openedByTheWholeStream = List.copyOf(openedFiles);
            assertThat(openedByTheWholeStream, not(empty()));

            // the stream of the whole blob as a range opens the same files
            openedFiles.clear();
            try (var stream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload(0, totalSize)) {
                stream.readAllBytes();
            }
            assertThat(openedFiles, equalTo(openedByTheWholeStream));

            try (var stream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload(0, totalSize)) {
                stream.mark(Integer.MAX_VALUE);
                stream.readNBytes(randomIntBetween(1, Math.toIntExact(totalSize)));
                stream.reset();
                assertThat(resets.get(), equalTo(1));
                // a reset when nothing has been read since the mark counts too
                stream.reset();
                assertThat(resets.get(), equalTo(2));
            }
            virtualBatchedCompoundCommit.close();
        }
    }

    public void testGetVirtualBatchedCompoundCommitBytesByRangeWithConcurrentAppends() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            List<Long> closedCommitRefGenerations = new ArrayList<>();
            var commits = fakeNode.generateIndexCommits(randomIntBetween(4, 20), randomBoolean(), true, closedCommitRefGenerations::add);
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commits.get(0).getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            if (randomBoolean()) {
                StatelessCommitRef firstCommit = commits.get(0);
                assertTrue(virtualBatchedCompoundCommit.appendCommit(firstCommit, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
                commits.remove(0);
            }

            final Semaphore appendBlock = new Semaphore(1);
            Thread appendThread = new Thread(() -> {
                try {
                    for (StatelessCommitRef statelessCommitRef : commits) {
                        appendBlock.acquire(); // wait on the slow validator thread to reach the point that it calls getBytesByRange
                        assertTrue(
                            virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY)
                        );
                    }
                } catch (Exception e) {
                    assert false : "Unexpected exception: " + e.getMessage();
                }
            }, "TEST-appendThread");
            appendThread.start();

            record VbccRangeRead(int offset, int length, BytesRef expected) {}
            var performedReads = new ArrayList<VbccRangeRead>();

            while (appendThread.isAlive()) {
                if (virtualBatchedCompoundCommit.getPendingCompoundCommits().size() > 0) {
                    // Workaround to serialize VBCC without freezing for testing
                    try (
                        var vbccInputStream = VirtualBatchedCompoundCommitTestUtils.getInputStreamForUpload(virtualBatchedCompoundCommit)
                    ) {
                        // At this point a commit is concurrently appended to this vbcc by `appendThread`.
                        // Appending a commit appends its slices one by one, and `getTotalSizeInBytes()` grows with each slice that is
                        // appended. `vbcc#getInputStreamForUpload()` returns a stream with the slices that are appended when it is
                        // created, which can be only the first slices of the commit that is being appended.
                        // By clamping the stream to `getTotalSizeInBytes()` we ensure we only read slices that are completely appended,
                        // whether or not the commit they belong to is complete.
                        // Note that this is not a problem in production code since 1) commit appends and freeze/uploads are synchronized
                        // in the caller, 2) callers also clamp the vbcc stream using `getTotalSizeInBytes()`.
                        // This test is still valuable because we want to verify that concurrent appends do not impact
                        // reading previously appended commit data (the race explained above only impacts currently appended commit files).
                        var serializedBatchedCompoundCommit = vbccInputStream.readNBytes(
                            (int) virtualBatchedCompoundCommit.getTotalSizeInBytes()
                        );
                        int randomOffset = randomIntBetween(0, serializedBatchedCompoundCommit.length - 1);
                        int randomBytesToRead = randomIntBetween(0, serializedBatchedCompoundCommit.length - randomOffset);
                        var serializedBatchedCompoundCommitBytesRef = new BytesRef(
                            serializedBatchedCompoundCommit,
                            randomOffset,
                            randomBytesToRead
                        );
                        var bytesStreamOutput = new BytesStreamOutput(randomBytesToRead);
                        appendBlock.release();
                        virtualBatchedCompoundCommit.getBytesByRange(randomOffset, randomBytesToRead, bytesStreamOutput);
                        assertArrayEquals(
                            BytesRef.deepCopyOf(serializedBatchedCompoundCommitBytesRef).bytes,
                            BytesRef.deepCopyOf(bytesStreamOutput.bytes().toBytesRef()).bytes
                        );
                        performedReads.add(
                            new VbccRangeRead(randomOffset, randomBytesToRead, BytesRef.deepCopyOf(serializedBatchedCompoundCommitBytesRef))
                        );
                    } catch (Exception e) {
                        assert false : "Unexpected exception: " + e.getMessage();
                    }
                }
            }

            virtualBatchedCompoundCommit.freeze();
            var bytesToUpload = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload().readAllBytes();
            for (var read : performedReads) {
                var actualRangeData = new BytesRef(bytesToUpload, read.offset, read.length);
                assertTrue(actualRangeData.bytesEquals(read.expected));
            }

            virtualBatchedCompoundCommit.close();
        }
    }

    public void testFreeze() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var numberOfCommits = randomIntBetween(2, 4);
            var commits = fakeNode.generateIndexCommits(numberOfCommits);

            long firstCommitGeneration = commits.get(0).getGeneration();
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                firstCommitGeneration,
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            for (StatelessCommitRef commit : commits) {
                assertTrue(virtualBatchedCompoundCommit.appendCommit(commit, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }

            try (BytesStreamOutput output = new BytesStreamOutput()) {
                assertTrue(virtualBatchedCompoundCommit.freeze());
                assertTrue(virtualBatchedCompoundCommit.isFrozen());
                if (randomBoolean()) { // extra freeze is a no-op
                    assertFalse(virtualBatchedCompoundCommit.freeze());
                }
                try (var frozenInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                    Streams.copy(frozenInputStream, output, false);
                }
            }

            final StatelessCommitRef newCommitRef = fakeNode.generateIndexCommits(1).get(0);
            assertFalse(virtualBatchedCompoundCommit.appendCommit(newCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
        }
    }

    /**
     * Once frozen, a VBCC must pin the local Lucene files it is going to upload. The upload completing (which is when the
     * {@link IndexDirectory} gives up its own reference to the files) must not free them: they have to stay on disk, and be served from
     * there, until the VBCC is closed.
     */
    public void testFrozenVbccPinsLocalFilesUntilClosed() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var commits = fakeNode.generateIndexCommits(randomIntBetween(1, 3));
            var vbcc = newVbcc(fakeNode, primaryTerm, commits);
            assertTrue(vbcc.freeze());

            final BytesReference uploadedBytes;
            try (var output = new BytesStreamOutput(); var uploadStream = vbcc.getFrozenInputStreamForUpload()) {
                Streams.copy(uploadStream, output, false);
                uploadedBytes = output.bytes();
            }

            final Set<String> internalFiles = Set.copyOf(vbcc.getInternalLocations().keySet());
            assertThat(internalFiles, is(not(empty())));
            final var indexPath = fakeNode.indexingShardPath.resolveIndex();
            internalFiles.forEach(
                file -> assertTrue("file [" + file + "] must exist before upload", Files.exists(indexPath.resolve(file)))
            );

            markUploaded(fakeNode, vbcc);

            // The upload completed, but the VBCC still pins the files
            for (String file : internalFiles) {
                assertTrue("file [" + file + "] must be pinned by the VBCC after upload", Files.exists(indexPath.resolve(file)));
            }
            try (var served = new BytesStreamOutput()) {
                vbcc.getBytesByRange(0, vbcc.getTotalSizeInBytes(), served);
                assertThat(served.bytes(), equalTo(uploadedBytes));
            }

            vbcc.close();

            // Releasing the VBCC releases the files
            for (String file : internalFiles) {
                assertFalse("file [" + file + "] must be deleted once the VBCC is closed", Files.exists(indexPath.resolve(file)));
            }
            assertThat(fakeNode.indexingDirectory.estimateSizeInBytes(), equalTo(0L));
        }
    }

    /**
     * A repository can open a part of the upload after the upload released its reference. A part opened while the commit was alive keeps
     * the commit readable until the part is closed, and a part requested once the commit is fully closed fails with an exception.
     */
    public void testRangedStreamKeepsTheCommitAliveAndLateOpensFail() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var commits = fakeNode.generateIndexCommits(randomIntBetween(1, 3));
            var vbcc = newVbcc(fakeNode, primaryTerm, commits);
            boolean creatorReferenceReleased = false;
            try {
                assertTrue(vbcc.freeze());

                final BytesReference wholeBytes;
                try (var output = new BytesStreamOutput(); var uploadStream = vbcc.openStream()) {
                    Streams.copy(uploadStream, output, false);
                    wholeBytes = output.bytes();
                }
                final int offset = randomIntBetween(0, wholeBytes.length() - 1);
                final int length = randomIntBetween(1, wholeBytes.length() - offset);

                try (var rangedStream = vbcc.openRangedStream(offset, length)) {
                    vbcc.close();
                    creatorReferenceReleased = true;
                    assertTrue("an open part must keep the commit referenced", vbcc.hasReferences());
                    assertThat(new BytesArray(rangedStream.readAllBytes()), equalTo(wholeBytes.slice(offset, length)));
                }
                assertFalse("closing the last part must release the commit", vbcc.hasReferences());
                expectThrows(AlreadyClosedException.class, () -> vbcc.openRangedStream(offset, length));
            } finally {
                if (creatorReferenceReleased == false) {
                    vbcc.close();
                }
            }
        }
    }

    /**
     * The commit references of a VBCC hold the store open. A shard that closed while the VBCC was waiting for the
     * search tier leaves them as the last holders, so closing them closes the directory. The pinned local files have to be released before
     * that, while the directory is still open. The directory goes away with the last commit reference.
     */
    public void testPinnedFilesAreReleasedWhileTheCommitReferencesStillKeepTheDirectoryOpen() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var numberOfCommits = randomIntBetween(1, 3);
            var closedCommits = new AtomicInteger();
            var commits = fakeNode.generateIndexCommits(numberOfCommits, false, true, generation -> {
                if (closedCommits.incrementAndGet() == numberOfCommits) {
                    // the last commit reference to go is the last holder of the store, and so of the directory
                    IOUtils.closeWhileHandlingException(fakeNode.indexingDirectory);
                }
            });
            var vbcc = newVbcc(fakeNode, primaryTerm, commits);
            assertTrue(vbcc.freeze());
            markUploaded(fakeNode, vbcc);

            vbcc.close();
            assertThat(closedCommits.get(), equalTo(numberOfCommits));
        }
    }

    private static VirtualBatchedCompoundCommit newVbcc(FakeStatelessNode fakeNode, long primaryTerm, List<StatelessCommitRef> commits) {
        var vbcc = new VirtualBatchedCompoundCommit(
            fakeNode.shardId,
            fakeNode.indexingStore.directory(),
            "node-id",
            primaryTerm,
            commits.getFirst().getGeneration(),
            (fileName) -> {
                throw new AssertionError("Unexpected call");
            },
            ESTestCase::randomNonNegativeLong,
            fakeNode.sharedCacheService.getRegionSize(),
            randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
        );
        for (StatelessCommitRef commit : commits) {
            assertTrue(vbcc.appendCommit(commit, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
        }
        return vbcc;
    }

    private static void markUploaded(FakeStatelessNode fakeNode, VirtualBatchedCompoundCommit vbcc) {
        var bcc = vbcc.getFrozenBatchedCompoundCommit();
        Map<String, BlobFileRanges> blobFileRanges = bcc.compoundCommits()
            .stream()
            .flatMap(cc -> cc.commitFiles().entrySet().stream())
            .collect(Collectors.toMap(Map.Entry::getKey, e -> new BlobFileRanges(e.getValue()), (a, b) -> b));
        fakeNode.indexingDirectory.updateCommit(
            bcc.lastCompoundCommit().generation(),
            bcc.lastCompoundCommit().getAllFilesSizeInBytes(),
            blobFileRanges.keySet(),
            blobFileRanges
        );
    }

    public void testReplicatedContent() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var numberOfNewCommits = randomIntBetween(1, 10);
            var commits = fakeNode.generateIndexCommits(numberOfNewCommits);
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commits.getFirst().getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );

            for (StatelessCommitRef commit : commits) {
                assertTrue(virtualBatchedCompoundCommit.appendCommit(commit, true, LuceneSegmentsMetadata.EMPTY));
            }

            var batchedCompoundCommitBlobs = new HashMap<String, BytesReference>();

            try (BytesStreamOutput output = new BytesStreamOutput()) {
                try (var vbccInputStream = VirtualBatchedCompoundCommitTestUtils.getInputStreamForUpload(virtualBatchedCompoundCommit)) {
                    Streams.copy(vbccInputStream, output, false);
                }
                batchedCompoundCommitBlobs.put(virtualBatchedCompoundCommit.getBlobName(), output.bytes());

                long lastCommitPosition = 0;
                for (var commit : virtualBatchedCompoundCommit.getPendingCompoundCommits()) {
                    // check replicated content
                    try (var vbccIndexInput = new BytesReferenceIndexInput("test", output.bytes())) {
                        long consumedReplicatedRangeSize = 0;
                        var replicatedRanges = commit.getStatelessCompoundCommit().internalFilesReplicatedRanges();
                        for (var replicatedRange : replicatedRanges.replicatedRanges()) {
                            // range represents header or footer
                            vbccIndexInput.seek(
                                lastCommitPosition + VirtualBatchedCompoundCommitTestUtils.getHeaderSize(commit)
                                    + consumedReplicatedRangeSize
                            );
                            assertThat(
                                CodecUtil.readBEInt(vbccIndexInput),
                                anyOf(equalTo(CodecUtil.CODEC_MAGIC), equalTo(CodecUtil.FOOTER_MAGIC))
                            );
                            // range is the same as original content
                            byte[] replicatedBytes = readBytes(
                                vbccIndexInput,
                                lastCommitPosition + VirtualBatchedCompoundCommitTestUtils.getHeaderSize(commit)
                                    + consumedReplicatedRangeSize,
                                replicatedRange.length()
                            );
                            byte[] originalBytes = readBytes(
                                vbccIndexInput,
                                lastCommitPosition + VirtualBatchedCompoundCommitTestUtils.getHeaderSize(commit) + replicatedRanges
                                    .dataSizeInBytes() + replicatedRange.position(),
                                replicatedRange.length()
                            );
                            assertArrayEquals("Replicated range is not same as original content", originalBytes, replicatedBytes);
                            consumedReplicatedRangeSize += replicatedRange.length();
                        }
                    }

                    // check files
                    for (var commitFileBlobLocation : commit.getStatelessCompoundCommit().commitFiles().entrySet()) {
                        var fileName = commitFileBlobLocation.getKey();
                        var blobLocation = commitFileBlobLocation.getValue();

                        byte[] batchedCompoundCommitFileContents = readFileFromBlob(batchedCompoundCommitBlobs, blobLocation);
                        byte[] localFileContents = readLocalFile(fakeNode, fileName);
                        assertArrayEquals(batchedCompoundCommitFileContents, localFileContents);
                    }
                    lastCommitPosition += commit.getSizeInBytes();
                }
            }
        }
    }

    /**
     * Verifies {@code InternalHeaderReader} re-materialization: ranged reads over header regions are byte-identical to the uploaded blob,
     * sub-ranges mid-header are correct, and a blob reassembled from chunked reads
     * round-trips through {@code deserializeBatchedCompoundCommit}.
     */
    public void testHeaderBytesAreRematerializedConsistently() throws Exception {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var commits = fakeNode.generateIndexCommits(randomIntBetween(2, 4));
            var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commits.getFirst().getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            for (StatelessCommitRef statelessCommitRef : commits) {
                assertTrue(virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }
            virtualBatchedCompoundCommit.freeze();

            try (BytesStreamOutput output = new BytesStreamOutput()) {
                try (var frozenInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                    Streams.copy(frozenInputStream, output, false);
                }
                var serializedBatchedCompoundCommit = output.bytes();

                // Reassemble the whole blob from ranged reads of random sizes, as a search node's chunk requests would
                try (BytesStreamOutput reassembled = new BytesStreamOutput()) {
                    long offset = 0;
                    while (offset < serializedBatchedCompoundCommit.length()) {
                        long chunkSize = Math.min(randomLongBetween(1, 128 * 1024), serializedBatchedCompoundCommit.length() - offset);
                        virtualBatchedCompoundCommit.getBytesByRange(offset, chunkSize, reassembled);
                        offset += chunkSize;
                    }
                    assertArrayEquals(BytesReference.toBytes(serializedBatchedCompoundCommit), BytesReference.toBytes(reassembled.bytes()));
                    assertEquals(
                        virtualBatchedCompoundCommit.getFrozenBatchedCompoundCommit(),
                        deserializeBatchedCompoundCommit(virtualBatchedCompoundCommit.getBlobName(), reassembled)
                    );
                }

                long ccOffset = 0;
                for (var pendingCompoundCommit : virtualBatchedCompoundCommit.getPendingCompoundCommits()) {
                    long headerSize = VirtualBatchedCompoundCommitTestUtils.getHeaderSize(pendingCompoundCommit);
                    byte[] expectedHeader = BytesReference.toBytes(
                        serializedBatchedCompoundCommit.slice(Math.toIntExact(ccOffset), Math.toIntExact(headerSize))
                    );
                    int readCount = randomIntBetween(2, 4);
                    for (int i = 0; i < readCount; i++) {
                        try (BytesStreamOutput headerOutput = new BytesStreamOutput()) {
                            virtualBatchedCompoundCommit.getBytesByRange(ccOffset, headerSize, headerOutput);
                            assertArrayEquals(expectedHeader, BytesReference.toBytes(headerOutput.bytes()));
                        }
                    }

                    long subOffset = randomLongBetween(0, headerSize - 1);
                    long subLength = randomLongBetween(0, headerSize - subOffset);
                    try (BytesStreamOutput subRangeOutput = new BytesStreamOutput()) {
                        virtualBatchedCompoundCommit.getBytesByRange(ccOffset + subOffset, subLength, subRangeOutput);
                        assertArrayEquals(
                            BytesReference.toBytes(
                                serializedBatchedCompoundCommit.slice(Math.toIntExact(ccOffset + subOffset), Math.toIntExact(subLength))
                            ),
                            BytesReference.toBytes(subRangeOutput.bytes())
                        );
                    }
                    ccOffset += pendingCompoundCommit.getSizeInBytes();
                }
            }
            virtualBatchedCompoundCommit.close();
        }
    }

    public void testSizeInBytesExcludingCopiedGenerationalFiles() throws IOException {
        var primaryTerm = 1;
        try (var fakeNode = createFakeNode(primaryTerm)) {
            var noDeletionsCommits = fakeNode.generateIndexCommits(randomIntBetween(2, 5), false, false, generation -> {});
            var noDeletionsVbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                noDeletionsCommits.getFirst().getGeneration(),
                (fileName) -> {
                    throw new AssertionError("Unexpected call");
                },
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            for (StatelessCommitRef statelessCommitRef : noDeletionsCommits) {
                assertTrue(noDeletionsVbcc.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }

            // Since there are no deletions and therefore no generational files, the sizes match.
            assertEquals(noDeletionsVbcc.getTotalSizeInBytes(), noDeletionsVbcc.sizeInBytesExcludingCopiedGenerationalFiles());

            var commitsWithDeletions = fakeNode.generateCommitsWithGenerationalFiles(randomIntBetween(3, 8));

            // We add some commits to a new VBCC so that the first of them clears `isFirstCommit` check
            // and forces a copy of generational files.
            // Commits beyond the first one help to validate that we only consider the first commit.

            // We need at least 2 commits to be able to produce generational files.
            int intoNewVbcc = 2;

            var intermediaryVbcc = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commitsWithDeletions.getFirst().getGeneration(),
                noDeletionsVbcc::getBlobLocation,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            for (int i = 0; i < intoNewVbcc; i++) {
                assertTrue(intermediaryVbcc.appendCommit(commitsWithDeletions.get(i), randomBoolean(), LuceneSegmentsMetadata.EMPTY));
            }

            // Since there are no deletions and therefore no generational files, the sizes match.
            assertEquals(intermediaryVbcc.getTotalSizeInBytes(), intermediaryVbcc.sizeInBytesExcludingCopiedGenerationalFiles());

            var vbccWithCopiedGenerationalFiles = new VirtualBatchedCompoundCommit(
                fakeNode.shardId,
                fakeNode.indexingStore.directory(),
                "node-id",
                primaryTerm,
                commitsWithDeletions.get(intoNewVbcc).getGeneration(),
                intermediaryVbcc::getBlobLocation,
                ESTestCase::randomNonNegativeLong,
                fakeNode.sharedCacheService.getRegionSize(),
                randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
            );
            for (int i = intoNewVbcc; i < commitsWithDeletions.size(); i++) {
                assertTrue(
                    vbccWithCopiedGenerationalFiles.appendCommit(commitsWithDeletions.get(i), randomBoolean(), LuceneSegmentsMetadata.EMPTY)
                );
            }

            // We don't always generate deletes so they can be equal.
            assertTrue(
                vbccWithCopiedGenerationalFiles.getTotalSizeInBytes() >= vbccWithCopiedGenerationalFiles
                    .sizeInBytesExcludingCopiedGenerationalFiles()
            );

            // Only the first commit in the VBCC has copied generational files.
            StatelessCommitRef firstCommit = commitsWithDeletions.get(intoNewVbcc);
            StatelessCommitRef previousCommit = commitsWithDeletions.get(intoNewVbcc - 1);
            long generationalFilesSize = 0;
            for (String commitFile : firstCommit.getCommitFiles()) {
                // And we are only interested in _copied_ generational files.
                if (StatelessCompoundCommit.isGenerationalFile(commitFile) && previousCommit.getCommitFiles().contains(commitFile)) {
                    generationalFilesSize += firstCommit.getDirectory().fileLength(commitFile);
                }
            }

            assertEquals(
                vbccWithCopiedGenerationalFiles.getTotalSizeInBytes() - generationalFilesSize,
                vbccWithCopiedGenerationalFiles.sizeInBytesExcludingCopiedGenerationalFiles()
            );
        }
    }

    public static BatchedCompoundCommit deserializeBatchedCompoundCommit(String blobName, BytesStreamOutput output) throws IOException {
        if (randomBoolean()) {
            return BatchedCompoundCommit.readFromStore(
                blobName,
                output.size(),
                (ignored, offset, length) -> output.bytes().slice((int) offset, (int) length).streamInput(),
                true
            );
        } else {
            var bytesRead = new AtomicInteger(0);
            var bccIterator = BatchedCompoundCommit.readFromStoreIncrementally(
                blobName,
                output.size(),
                (ignored, offset, length) -> new FilterStreamInput(output.bytes().slice((int) offset, (int) length).streamInput()) {
                    @Override
                    public byte readByte() throws IOException {
                        bytesRead.incrementAndGet();
                        return super.readByte();
                    }

                    @Override
                    public void readBytes(byte[] b, int offset, int len) throws IOException {
                        bytesRead.addAndGet(len);
                        super.readBytes(b, offset, len);
                    }
                },
                true
            );
            assertThat(bytesRead.get(), equalTo(0));
            List<StatelessCompoundCommit> compoundCommits = new ArrayList<>();
            PrimaryTermAndGeneration bccTermAndGen = null;
            var lastObservedBytesRead = 0;
            while (bccIterator.hasNext()) {
                // The read is actually triggered once the #next element is requested
                assertThat(bytesRead.get(), equalTo(lastObservedBytesRead));
                var compoundCommit = bccIterator.next();
                assertThat(bytesRead.get(), is(greaterThan(lastObservedBytesRead)));
                lastObservedBytesRead = bytesRead.get();
                if (bccTermAndGen == null) {
                    bccTermAndGen = compoundCommit.primaryTermAndGeneration();
                }
                compoundCommits.add(compoundCommit);
            }
            return new BatchedCompoundCommit(bccTermAndGen, compoundCommits);
        }
    }

    private static byte[] readLocalFile(FakeStatelessNode testHarness, String fileName) throws IOException {
        try (var localIndexInput = testHarness.indexingDirectory.openInput(fileName, IOContext.READONCE)) {
            int length = (int) localIndexInput.length();
            var data = new byte[length];
            localIndexInput.readBytes(data, 0, length);
            return data;
        }
    }

    private static byte[] readFileFromBlob(Map<String, BytesReference> blobs, BlobLocation blobLocation) throws IOException {
        int fileLength = (int) blobLocation.fileLength();
        int offsetWithinBatchedCompoundCommitFile = (int) blobLocation.offset();
        var compoundCommitFileContents = new byte[fileLength];
        var batchedCompoundCommitBlob = blobs.get(blobLocation.blobName());
        var fileContent = batchedCompoundCommitBlob.slice(offsetWithinBatchedCompoundCommitFile, fileLength);
        try (var input = fileContent.streamInput()) {
            input.read(compoundCommitFileContents, 0, compoundCommitFileContents.length);
            return compoundCommitFileContents;
        }
    }

    private static byte[] readBytes(BytesReferenceIndexInput input, long position, int length) throws IOException {
        var bytes = new byte[length];
        input.seek(position);
        input.readBytes(bytes, 0, length);
        return bytes;
    }

    private FakeStatelessNode createFakeNode(long primaryTerm) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm);
    }

    private static void assertEquals(BatchedCompoundCommit batchedCompoundCommit, BatchedCompoundCommit deserializedBatchedCompoundCommit) {
        assertNotSame(deserializedBatchedCompoundCommit, batchedCompoundCommit);
        assertThat(deserializedBatchedCompoundCommit, equalTo(batchedCompoundCommit));
    }

    /**
     * The files of a merged segment that is already uploaded in a merge blob are referenced by the commit, they are not added to it,
     * whatever the size of the merged segment is.
     */
    public void testFilesOfMergedSegmentUploadedInMergeBlobAreReferencedFromTheMergeBlob() throws IOException {
        assumeTrue("merge blobs are not enabled", MERGE_BLOBS_ENABLED);
        final long primaryTerm = randomLongBetween(1, 10);
        try (var fakeNode = createFakeNode(primaryTerm)) {
            final var commit = fakeNode.generateIndexCommits(1).getFirst();
            final var mergedFiles = filesOfFirstSegment(commit);
            final var mergeBlob = randomMergeBlob(randomLongBetween(1, primaryTerm));
            final var mergeBlobLocations = mergeBlobLocations(mergeBlob, mergedFiles);
            final var metadata = mergedSegmentMetadata(mergedFiles, randomLongBetween(1, Long.MAX_VALUE));

            try (var vbcc = newVbccWithUploadedLocations(fakeNode, primaryTerm, commit, mergeBlobLocations::get)) {
                assertTrue(vbcc.appendCommit(commit, randomBoolean(), metadata));

                final var commitFiles = vbcc.lastCompoundCommit().commitFiles();
                for (var entry : mergeBlobLocations.entrySet()) {
                    assertThat(commitFiles.get(entry.getKey()), equalTo(entry.getValue()));
                    assertThat(vbcc.getInternalLocations().keySet(), not(hasItem(entry.getKey())));
                    assertThat(vbcc.getLastPendingCompoundCommit().getInternalFilesExcludingCopies(), not(hasItem(entry.getKey())));
                }
                // the other new files of the commit are added to it
                for (String file : Sets.difference(commit.getAdditionalFiles(), mergedFiles)) {
                    assertThat(vbcc.getInternalLocations().keySet(), hasItem(file));
                }
                // and the VBCC can be uploaded without the merged files
                vbcc.freeze();
                try (var stream = vbcc.getFrozenInputStreamForUpload()) {
                    assertThat((long) stream.readAllBytes().length, equalTo(vbcc.getTotalSizeInBytes()));
                }
            }
        }
    }

    /** The files of a merged segment that is not uploaded in a merge blob (no location is known for them) are added to the commit. */
    public void testFilesOfMergedSegmentWithoutMergeBlobAreAddedToTheCommit() throws IOException {
        assumeTrue("merge blobs are not enabled", MERGE_BLOBS_ENABLED);
        final long primaryTerm = randomLongBetween(1, 10);
        try (var fakeNode = createFakeNode(primaryTerm)) {
            final var commit = fakeNode.generateIndexCommits(1).getFirst();
            final var mergedFiles = filesOfFirstSegment(commit);
            final var metadata = mergedSegmentMetadata(mergedFiles, randomLongBetween(1, Long.MAX_VALUE));

            try (var vbcc = newVbccWithUploadedLocations(fakeNode, primaryTerm, commit, fileName -> null)) {
                assertTrue(vbcc.appendCommit(commit, randomBoolean(), metadata));

                for (String file : mergedFiles) {
                    assertThat(vbcc.getInternalLocations().keySet(), hasItem(file));
                }
            }
        }
    }

    /** The files of a segment that was not created by a merge are never looked up in a merge blob. */
    public void testFilesOfSegmentThatIsNotMergedAreAddedToTheCommit() throws IOException {
        final long primaryTerm = randomLongBetween(1, 10);
        try (var fakeNode = createFakeNode(primaryTerm)) {
            final var commit = fakeNode.generateIndexCommits(1).getFirst();

            try (var vbcc = newVbccWithUploadedLocations(fakeNode, primaryTerm, commit, fileName -> {
                throw new AssertionError("Unexpected call for " + fileName);
            })) {
                assertTrue(vbcc.appendCommit(commit, randomBoolean(), LuceneSegmentsMetadata.EMPTY));

                for (String file : commit.getAdditionalFiles()) {
                    if (file.startsWith(IndexFileNames.SEGMENTS) == false) {
                        assertThat(vbcc.getInternalLocations().keySet(), hasItem(file));
                    }
                }
            }
        }
    }

    private static VirtualBatchedCompoundCommit newVbccWithUploadedLocations(
        FakeStatelessNode fakeNode,
        long primaryTerm,
        StatelessCommitRef commit,
        Function<String, BlobLocation> uploadedBlobLocationsSupplier
    ) {
        return new VirtualBatchedCompoundCommit(
            fakeNode.shardId,
            fakeNode.indexingStore.directory(),
            "node-id",
            primaryTerm,
            commit.getGeneration(),
            uploadedBlobLocationsSupplier,
            ESTestCase::randomNonNegativeLong,
            fakeNode.sharedCacheService.getRegionSize(),
            randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
        );
    }

    /** The new files of a commit that are not generational and not the segments file, for the segment of the first of them. */
    private static Set<String> filesOfFirstSegment(StatelessCommitRef commit) {
        final var candidates = commit.getAdditionalFiles()
            .stream()
            .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
            .filter(file -> StatelessCompoundCommit.isGenerationalFile(file) == false)
            .collect(Collectors.toUnmodifiableSet());
        assertThat(candidates, not(empty()));
        final String segmentName = IndexFileNames.parseSegmentName(candidates.iterator().next());
        return candidates.stream().filter(file -> IndexFileNames.parseSegmentName(file).equals(segmentName)).collect(Collectors.toSet());
    }

    private static LuceneSegmentsMetadata mergedSegmentMetadata(Set<String> segmentFiles, long sizeInBytes) {
        final String segmentName = IndexFileNames.parseSegmentName(segmentFiles.iterator().next());
        return new LuceneSegmentsMetadata(null, Map.of(segmentName, sizeInBytes));
    }

    private static MergeBlob randomMergeBlob(long primaryTerm) {
        final byte[] segmentId = new byte[StringHelper.ID_LENGTH];
        random().nextBytes(segmentId);
        return new MergeBlob(MergeBlob.blobName(segmentId), primaryTerm);
    }

    /** The given files of a segment, stored back to back in the merge blob. */
    private static Map<String, BlobLocation> mergeBlobLocations(MergeBlob mergeBlob, Set<String> files) {
        final var locations = new HashMap<String, BlobLocation>();
        long offset = 0L;
        for (String file : files) {
            final long length = randomLongBetween(1L, 1024L);
            locations.put(file, new BlobLocation(mergeBlob, offset, length));
            offset += length;
        }
        return locations;
    }

}
