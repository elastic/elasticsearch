/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.snapshots.blobstore;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.Version;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.store.ByteArrayIndexInput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot.FileInfo;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshots.FilesForSnapshot;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.store.StoreFileMetadata;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.index.store.StoreFileMetadata.UNAVAILABLE_WRITER_UUID;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class BlobStoreIndexShardSnapshotsTests extends ESTestCase {

    public void testToFromXContent() throws IOException {
        final FileInfo shared = fileInfo("__0", "_0.cfs");
        final FileInfo onlyFirst = fileInfo("__1", "_0.si");
        final BlobStoreIndexShardSnapshots snapshots = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snapshot_1", List.of(shared, onlyFirst), "state-1")
        ).withAddedSnapshot(new SnapshotFiles("snapshot_2", List.of(shared), null));

        final BlobStoreIndexShardSnapshots parsed;
        try (XContentBuilder builder = XContentFactory.contentBuilder(XContentType.SMILE)) {
            builder.startObject();
            snapshots.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            try (XContentParser parser = createParser(builder)) {
                parsed = BlobStoreIndexShardSnapshots.fromXContent(parser);
            }
        }

        assertThat(parsed.snapshots().size(), equalTo(2));
        assertSnapshotEquals(snapshots.snapshots().get(0), parsed.snapshots().get(0));
        assertSnapshotEquals(snapshots.snapshots().get(1), parsed.snapshots().get(1));
        assertTrue(parsed.findNameFile("__0").isSame(shared));
        assertTrue(parsed.findNameFile("__1").isSame(onlyFirst));
    }

    public void testDuplicateSnapshotName() {
        final SnapshotFiles snapshotFiles = new SnapshotFiles("snapshot_1", List.of(fileInfo("__0", "_0.cfs")), null);
        final BlobStoreIndexShardSnapshots snapshots = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(snapshotFiles)
            .withAddedSnapshot(snapshotFiles);

        final IllegalStateException e = expectThrows(IllegalStateException.class, () -> {
            try (XContentBuilder builder = XContentFactory.contentBuilder(XContentType.SMILE)) {
                builder.startObject();
                snapshots.toXContent(builder, ToXContent.EMPTY_PARAMS);
            }
        });
        assertThat(e.getMessage(), containsString("snapshot_1"));
    }

    private static void assertSnapshotEquals(SnapshotFiles expected, SnapshotFiles actual) {
        assertThat(actual.snapshot(), equalTo(expected.snapshot()));
        assertThat(actual.shardStateIdentifier(), equalTo(expected.shardStateIdentifier()));
        assertTrue(actual.isSame(expected));
    }

    private static FileInfo fileInfo(String name, String physicalName) {
        return new FileInfo(
            name,
            new StoreFileMetadata(physicalName, 100L, "checksum", Version.LATEST.toString()),
            ByteSizeValue.ofBytes(100)
        );
    }

    public void testEmptyRetainsNothing() {
        assertThat(BlobStoreIndexShardSnapshots.EMPTY.retainedBlobBytes(), equalTo(0L));
    }

    /**
     * Snapshots share files and some files are inlined in the metadata. The total counts each shared blob once and skips the inlined files,
     * after additions, a clone, and after deletions that drop files only some snapshots referenced.
     */
    public void testRetainedBlobBytesCountsEachSharedBlobOnce() throws IOException {
        final List<FileInfo> pool = new ArrayList<>();
        for (int i = 0; i < between(5, 30); i++) {
            pool.add(randomBoolean() ? blobFile("__" + i) : inlinedFile("__" + i));
        }

        final Map<String, List<FileInfo>> filesBySnapshot = new HashMap<>();
        final List<SnapshotId> snapshotIds = new ArrayList<>();
        var history = BlobStoreIndexShardSnapshots.EMPTY;
        for (int i = 0; i < between(1, 10); i++) {
            final var snapshotId = new SnapshotId("snap-" + i, randomUUID());
            final List<FileInfo> files = randomSubsetOf(between(0, pool.size()), pool);
            history = history.withAddedSnapshot(new SnapshotFiles(snapshotId.getName(), files, null));
            filesBySnapshot.put(snapshotId.getName(), files);
            snapshotIds.add(snapshotId);
            assertThat(history.retainedBlobBytes(), equalTo(expectedRetainedBlobBytes(filesBySnapshot, snapshotIds)));
        }

        final var source = randomFrom(snapshotIds);
        history = history.withClone(source.getName(), "clone");
        filesBySnapshot.put("clone", filesBySnapshot.get(source.getName()));
        snapshotIds.add(new SnapshotId("clone", randomUUID()));
        assertThat(history.retainedBlobBytes(), equalTo(expectedRetainedBlobBytes(filesBySnapshot, snapshotIds)));

        final List<SnapshotId> survivors = randomSubsetOf(between(0, snapshotIds.size()), snapshotIds);
        history = history.withRetainedSnapshots(new HashSet<>(survivors));
        assertThat(history.retainedBlobBytes(), equalTo(expectedRetainedBlobBytes(filesBySnapshot, survivors)));
    }

    public void testOverflowIsReportedNotWrapped() {
        final var huge = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap", List.of(blobFile("__a", Long.MAX_VALUE), blobFile("__b", 1)), null)
        );
        expectThrows(ArithmeticException.class, huge::retainedBlobBytes);
    }

    public void testFromXContentWithFilesBeforeOrAfterSnapshots() throws IOException {
        // whether the to-be-parsed `BlobStoreIndexShardSnapshots` have `files` or `snapshots` first
        final boolean filesFirst = randomBoolean();

        final BlobStoreIndexShardSnapshots parsed;
        try (XContentBuilder builder = XContentFactory.smileBuilder()) {
            final FileInfo a = blobFile("__a");
            final FileInfo b = blobFile("__b");

            builder.startObject();
            if (filesFirst) {
                writeFileTable(builder, List.of(a, b));
            }
            builder.startObject(BlobStoreIndexShardSnapshots.Fields.SNAPSHOTS);

            // snapshots share file `a` so they have at least one in common
            builder.startObject("snap-1").array(BlobStoreIndexShardSnapshots.Fields.FILES, a.name(), b.name()).endObject();
            builder.startObject("snap-2").array(BlobStoreIndexShardSnapshots.Fields.FILES, a.name()).endObject();
            builder.endObject();
            if (!filesFirst) {
                writeFileTable(builder, List.of(a, b));
            }
            builder.endObject();

            try (var parser = createParser(builder)) {
                parsed = BlobStoreIndexShardSnapshots.fromXContent(parser);
            }
        }

        assertThat(parsed.snapshots().stream().map(SnapshotFiles::snapshot).toList(), equalTo(List.of("snap-1", "snap-2")));
        assertThat(parsed.snapshots().get(0).indexFiles().stream().map(FileInfo::name).toList(), equalTo(List.of("__a", "__b")));
        assertThat(parsed.snapshots().get(1).indexFiles().stream().map(FileInfo::name).toList(), equalTo(List.of("__a")));
    }

    private static void writeFileTable(XContentBuilder builder, List<FileInfo> files) throws IOException {
        builder.startArray(BlobStoreIndexShardSnapshots.Fields.FILES);
        for (FileInfo file : files) {
            FileInfo.toXContent(file, builder, ToXContent.EMPTY_PARAMS);
        }
        builder.endArray();
    }

    public void testPartitionSnapshotFiles() {
        final var oldFile = blobFile("__old", "_0.cfs", 1);
        final var updatedFile = blobFile("__updated", "_0.cfs", 2);
        final var sharedFile = blobFile("__shared", "_1.cfs", 3);
        final var newFile = blobFile("__new", "_2.cfs", 4);

        final var oldSnapshots = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("old", List.of(oldFile, sharedFile), null)
        );
        final var allSnapshots = oldSnapshots.withAddedSnapshot(new SnapshotFiles("new", List.of(updatedFile, sharedFile), null));

        final var metadata = new Store.MetadataSnapshot(
            Map.of("_0.cfs", updatedFile.metadata(), "_1.cfs", sharedFile.metadata(), "_2.cfs", newFile.metadata()),
            Map.of(),
            0
        );

        // doesn't return the `_0.cfs` in the reusable files because it's not the same one as the one in `metadata`
        assertFilesForSnapshot(
            new FilesForSnapshot(List.of(), List.of(updatedFile.metadata())),
            oldSnapshots.partitionSnapshotFiles(List.of("_0.cfs"), metadata)
        );

        // returns `_0.cfs` in the reusable files because it's in `allSnapshots`
        assertFilesForSnapshot(
            new FilesForSnapshot(List.of(updatedFile), List.of()),
            allSnapshots.partitionSnapshotFiles(List.of("_0.cfs"), metadata)
        );

        // returns both `_0.cfs` and `_1.cfs` as reusable files (`_2.cfs` was never snapshotted)
        assertFilesForSnapshot(
            new FilesForSnapshot(List.of(sharedFile, updatedFile), List.of(newFile.metadata())),
            allSnapshots.partitionSnapshotFiles(List.of("_0.cfs", "_1.cfs", "_2.cfs"), metadata)
        );

        // sanity checks
        assertFilesForSnapshot(new FilesForSnapshot(List.of(), List.of()), oldSnapshots.partitionSnapshotFiles(List.of(), metadata));
        assertFilesForSnapshot(
            new FilesForSnapshot(List.of(), List.of(newFile.metadata(), updatedFile.metadata(), sharedFile.metadata())),
            BlobStoreIndexShardSnapshots.EMPTY.partitionSnapshotFiles(List.of("_2.cfs", "_0.cfs", "_1.cfs"), metadata)
        );
    }

    private static void assertFilesForSnapshot(FilesForSnapshot expected, FilesForSnapshot actual) {
        assertThat(actual.reusableFiles(), containsInAnyOrder(expected.reusableFiles().toArray()));
        assertThat(actual.newFiles(), containsInAnyOrder(expected.newFiles().toArray()));
    }

    private static long expectedRetainedBlobBytes(Map<String, List<FileInfo>> filesBySnapshot, List<SnapshotId> retained) {
        final Set<String> seen = new HashSet<>();
        long total = 0;
        for (SnapshotId snapshotId : retained) {
            for (FileInfo file : filesBySnapshot.get(snapshotId.getName())) {
                if (file.metadata().hashEqualsContents() == false && seen.add(file.name())) {
                    total += file.length();
                }
            }
        }
        return total;
    }

    private static FileInfo blobFile(String name) {
        return blobFile(name, between(1, 1_000_000));
    }

    private static FileInfo blobFile(String name, long length) {
        return blobFile(name, name + ".cfs", length);
    }

    private static FileInfo blobFile(String name, String physicalName, long length) {
        final var metadata = new StoreFileMetadata(
            physicalName,
            length,
            randomAlphaOfLength(8),
            Version.LATEST.toString(),
            null,
            UNAVAILABLE_WRITER_UUID
        );
        return new FileInfo(name, metadata, null);
    }

    /** A file whose whole contents are in the metadata, so there is no blob. It needs a valid Lucene footer for the checksum to verify. */
    private static FileInfo inlinedFile(String name) throws IOException {
        final var buffer = new ByteBuffersDataOutput();
        try (var out = new ByteBuffersIndexOutput(buffer, "inlined", name)) {
            CodecUtil.writeHeader(out, "inlined", 0);
            out.writeBytes(randomByteArrayOfLength(between(1, 100)), 0, 1);
            CodecUtil.writeFooter(out);
        }
        final byte[] contents = buffer.toArrayCopy();
        final String checksum = Store.digestToString(CodecUtil.retrieveChecksum(new ByteArrayIndexInput(name, contents)));
        final var metadata = new StoreFileMetadata(
            name + ".si",
            contents.length,
            checksum,
            Version.LATEST.toString(),
            new BytesRef(contents),
            UNAVAILABLE_WRITER_UUID
        );
        return new FileInfo(name, metadata, null);
    }

    private static final String FIRST_COPY = BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX + "firstCopyOfACommitBlob";
    private static final String SECOND_COPY = BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX + "secondCopyOfACommitBlob";

    public void testFilesThatShareANameAreDifferentEntries() {
        final FileInfo first = copiedFile("_0.cfs", FIRST_COPY, 100L);
        final FileInfo second = copiedFile("_1.cfs", FIRST_COPY, 5000L);
        final FileInfo uploaded = uploadedFile("_2.cfs");

        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap-1", List.of(first, second, uploaded), null)
        );

        // the generation keeps all three file infos, even though two of them have the same blob name
        assertThat(knownFile(generation, first), sameInstance(first));
        assertThat(knownFile(generation, second), sameInstance(second));
        assertThat(knownFile(generation, uploaded), sameInstance(uploaded));
        assertThat(generation.snapshots().get(0).indexFiles(), equalTo(List.of(first, second, uploaded)));
        assertThat(generation.retainedBlobBytes(), equalTo(first.length() + second.length() + uploaded.length()));
    }

    public void testFindNameFileFindsAnyFileWithThatName() {
        final FileInfo first = copiedFile("_0.cfs", FIRST_COPY, 100L);
        final FileInfo second = copiedFile("_1.cfs", FIRST_COPY, 5000L);
        final FileInfo inSecondCopy = copiedFile("_2.cfs", SECOND_COPY, 100L);
        final FileInfo uploaded = uploadedFile("_3.cfs");

        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap-1", List.of(first, second), null)
        ).withAddedSnapshot(new SnapshotFiles("snap-2", List.of(second, inSecondCopy, uploaded), null));

        assertThat(generation.findNameFile(FIRST_COPY), either(sameInstance(first)).or(sameInstance(second)));
        // either file info is a valid answer, but the answer must not change between calls
        assertThat(generation.findNameFile(FIRST_COPY), sameInstance(generation.findNameFile(FIRST_COPY)));
        assertThat(generation.findNameFile(SECOND_COPY), sameInstance(inSecondCopy));
        assertThat(generation.findNameFile(uploaded.name()), sameInstance(uploaded));
        assertThat(generation.findNameFile(BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX + "unknown"), nullValue());
        assertThat(BlobStoreIndexShardSnapshots.EMPTY.findNameFile(FIRST_COPY), nullValue());
    }

    /**
     * Snapshot deletion deletes a blob when {@link BlobStoreIndexShardSnapshots#findNameFile} finds no file info with the blob's name in
     * the remaining snapshots. So a copied blob must stay for as long as any remaining snapshot has a file info in it.
     */
    public void testRetainedSnapshotsKeepABlobThatASurvivingFileShares() {
        final FileInfo inFirstOnly = copiedFile("_0.cfs", FIRST_COPY, 100L);
        final FileInfo inFirstAndLater = copiedFile("_1.cfs", FIRST_COPY, 5000L);
        final FileInfo inSecondCopy = copiedFile("_2.cfs", SECOND_COPY, 100L);
        final SnapshotId snap1 = new SnapshotId("snap-1", "uuid-1");
        final SnapshotId snap2 = new SnapshotId("snap-2", "uuid-2");

        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles(snap1.getName(), List.of(inFirstOnly, inFirstAndLater), null)
        ).withAddedSnapshot(new SnapshotFiles(snap2.getName(), List.of(inFirstAndLater, inSecondCopy), null));

        // After deleting snap-1, the file info that only snap-1 used is gone. FIRST_COPY is still referred to, because snap-2 still
        // has a file info in it.
        final BlobStoreIndexShardSnapshots afterDeletingFirst = generation.withRetainedSnapshots(Set.of(snap2));
        assertThat(afterDeletingFirst.findNameFile(FIRST_COPY), sameInstance(inFirstAndLater));
        assertThat(afterDeletingFirst.findNameFile(SECOND_COPY), sameInstance(inSecondCopy));
        assertThat(knownFile(afterDeletingFirst, inFirstOnly), nullValue());
        assertThat(afterDeletingFirst.retainedBlobBytes(), equalTo(inFirstAndLater.length() + inSecondCopy.length()));

        // After deleting snap-2, no file info refers to SECOND_COPY. FIRST_COPY is still referred to, because snap-1 has file infos
        // in it.
        final BlobStoreIndexShardSnapshots afterDeletingSecond = generation.withRetainedSnapshots(Set.of(snap1));
        assertThat(afterDeletingSecond.findNameFile(FIRST_COPY).name(), equalTo(FIRST_COPY));
        assertThat(afterDeletingSecond.findNameFile(SECOND_COPY), nullValue());

        // deleting every snapshot leaves nothing that refers to a blob
        assertThat(generation.withRetainedSnapshots(Set.of()).findNameFile(FIRST_COPY), nullValue());
    }

    public void testRetainedSnapshotsKeepFilesThatShareANameInDifferentSnapshots() {
        // snap-1 and snap-2 each have a different copied file info in FIRST_COPY, and no file info is in both snapshots
        final FileInfo inSnap1 = copiedFile("_0.cfs", FIRST_COPY, 100L);
        final FileInfo inSnap2 = copiedFile("_1.cfs", FIRST_COPY, 5000L);
        final SnapshotId snap1 = new SnapshotId("snap-1", "uuid-1");
        final SnapshotId snap2 = new SnapshotId("snap-2", "uuid-2");
        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles(snap1.getName(), List.of(inSnap1), null)
        ).withAddedSnapshot(new SnapshotFiles(snap2.getName(), List.of(inSnap2), null));

        final BlobStoreIndexShardSnapshots onlySnap1 = generation.withRetainedSnapshots(Set.of(snap1));
        assertThat(onlySnap1.findNameFile(FIRST_COPY), sameInstance(inSnap1));
        assertThat(knownFile(onlySnap1, inSnap2), nullValue());
        final BlobStoreIndexShardSnapshots onlySnap2 = generation.withRetainedSnapshots(Set.of(snap2));
        assertThat(onlySnap2.findNameFile(FIRST_COPY), sameInstance(inSnap2));
        assertThat(knownFile(onlySnap2, inSnap1), nullValue());
        assertThat(onlySnap2.snapshots().get(0).indexFiles(), equalTo(List.of(inSnap2)));
    }

    public void testAddedSnapshotMustAgreeOnTheFileAtTheSameNameAndOffset() {
        final FileInfo original = copiedFile("_0.cfs", FIRST_COPY, between(0, 4096));
        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap-1", List.of(original), null)
        );

        // another file info at another offset in the same blob is a separate entry
        final FileInfo another = FileInfo.inCopiedBlob(FIRST_COPY, metadata("_1.cfs"), original.offset() + 1000L);
        final BlobStoreIndexShardSnapshots withAnother = generation.withAddedSnapshot(new SnapshotFiles("snap-2", List.of(another), null));
        assertThat(knownFile(withAnother, original), sameInstance(original));
        assertThat(knownFile(withAnother, another), sameInstance(another));

        // a different Lucene file at the same blob name and offset is a bug, which an assertion catches
        final FileInfo clash = FileInfo.inCopiedBlob(FIRST_COPY, metadata("_1.cfs"), original.offset());
        expectThrows(AssertionError.class, () -> generation.withAddedSnapshot(new SnapshotFiles("snap-2", List.of(clash), null)));

        // a separate but equal FileInfo object counts as the same file info, so a second snapshot can list it and both snapshots can
        // be retained
        final FileInfo equal = FileInfo.inCopiedBlob(FIRST_COPY, original.metadata(), original.offset());
        final BlobStoreIndexShardSnapshots withBoth = generation.withAddedSnapshot(new SnapshotFiles("snap-2", List.of(equal), null));
        final BlobStoreIndexShardSnapshots retained = withBoth.withRetainedSnapshots(
            Set.of(new SnapshotId("snap-1", "uuid-1"), new SnapshotId("snap-2", "uuid-2"))
        );
        assertThat(retained.findNameFile(FIRST_COPY).name(), equalTo(FIRST_COPY));
        assertThat(retained.snapshots().size(), equalTo(2));
        assertThat(retained.retainedBlobBytes(), equalTo(original.length()));
    }

    /**
     * A snapshot clone copies its source snapshot's file list. When a clone is retried, {@link SnapshotFiles#isSame} checks that the list
     * it already wrote matches the source. That check must notice a file info at a different offset.
     */
    public void testCloneRetryComparesOffsets() throws IOException {
        final FileInfo first = copiedFile("_0.cfs", FIRST_COPY, 100L);
        final FileInfo second = copiedFile("_1.cfs", FIRST_COPY, 5000L);
        final FileInfo uploaded = uploadedFile("_2.cfs");
        final String shardStateId = randomAlphaOfLength(10);
        final SnapshotFiles source = new SnapshotFiles("snap-1", List.of(first, second, uploaded), shardStateId);

        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(source)
            .withClone("snap-1", "clone-1");
        final SnapshotFiles clone = generation.snapshots().get(1);
        assertThat(clone.snapshot(), equalTo("clone-1"));
        assertThat(clone.indexFiles(), equalTo(source.indexFiles()));
        assertTrue(clone.isSame(source));

        // the same holds after writing the generation out and reading it back
        final BlobStoreIndexShardSnapshots reread = roundTrip(generation);
        assertTrue(reread.snapshots().get(1).isSame(reread.snapshots().get(0)));
        assertTrue(reread.snapshots().get(1).isSame(source));

        // a list with the same blob names is still different if one file info has another offset
        final FileInfo shifted = FileInfo.inCopiedBlob(FIRST_COPY, second.metadata(), second.offset() + 1);
        assertFalse(new SnapshotFiles("clone-1", List.of(first, shifted, uploaded), shardStateId).isSame(source));
        // nor is a list in which one file info has the same name but no offset
        final FileInfo notCopied = new FileInfo(FIRST_COPY, second.metadata(), null);
        assertFalse(new SnapshotFiles("clone-1", List.of(first, notCopied, uploaded), shardStateId).isSame(source));
    }

    public void testXContentRoundTripKeepsTwoFilesThatShareAName() throws IOException {
        final FileInfo first = copiedFile("_0.cfs", FIRST_COPY, 100L);
        final FileInfo second = copiedFile("_1.cfs", FIRST_COPY, 5000L);
        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap-1", List.of(first, second), randomBoolean() ? null : randomAlphaOfLength(10))
        );

        final BlobStoreIndexShardSnapshots parsed = roundTrip(generation);

        assertSameSnapshots(generation, parsed);
        final List<FileInfo> parsedFiles = parsed.snapshots().get(0).indexFiles();
        assertThat(parsedFiles.size(), equalTo(2));
        assertThat(parsedFiles.get(0).name(), equalTo(FIRST_COPY));
        assertThat(parsedFiles.get(0).offset(), equalTo(100L));
        assertThat(parsedFiles.get(0).physicalName(), equalTo("_0.cfs"));
        assertThat(parsedFiles.get(1).name(), equalTo(FIRST_COPY));
        assertThat(parsedFiles.get(1).offset(), equalTo(5000L));
        assertThat(parsedFiles.get(1).physicalName(), equalTo("_1.cfs"));
        // the snapshot's list and the generation's map of all file infos hold the same FileInfo objects
        assertThat(knownFile(parsed, first), sameInstance(parsedFiles.get(0)));
        assertThat(knownFile(parsed, second), sameInstance(parsedFiles.get(1)));
    }

    /**
     * When a shard has not changed since the last snapshot, the next snapshot reuses that snapshot's file list as it is (see
     * {@code BlobStoreRepository#snapshotShard}). This test checks that the reused list stays correct over several snapshots when some of
     * its file infos share a blob name.
     */
    public void testUnchangedShardCopiesAListWithSharedNames() throws IOException {
        final String shardStateId = randomAlphaOfLength(10);
        final List<FileInfo> files = List.of(
            copiedFile("_0.cfs", FIRST_COPY, 100L),
            uploadedFile("_1.cfs"),
            copiedFile("_2.cfs", FIRST_COPY, 5000L),
            copiedFile("_3.cfs", SECOND_COPY, 100L)
        );
        BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap-1", files, shardStateId)
        );

        for (int i = 2; i <= 3; i++) {
            // each snapshot reads the shard generation that the earlier snapshot wrote
            generation = roundTrip(generation);
            final List<FileInfo> filesOfSameState = generation.snapshots().get(0).indexFiles();
            generation = generation.withAddedSnapshot(new SnapshotFiles("snap-" + i, filesOfSameState, shardStateId));
        }

        generation = roundTrip(generation);
        assertThat(generation.snapshots().size(), equalTo(3));
        for (SnapshotFiles snapshotFiles : generation) {
            assertThat(snapshotFiles.shardStateIdentifier(), equalTo(shardStateId));
            assertThat(snapshotFiles.indexFiles().size(), equalTo(files.size()));
            for (int i = 0; i < files.size(); i++) {
                assertTrue(
                    snapshotFiles.snapshot() + " lost [" + files.get(i) + "]",
                    snapshotFiles.indexFiles().get(i).isSame(files.get(i))
                );
            }
        }
    }

    public void testListsWithoutCopiedFilesAreWrittenAsPlainNames() throws IOException {
        final FileInfo first = uploadedFile("_0.cfs");
        final FileInfo second = uploadedFile("_1.cfs");
        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap-1", List.of(first, second), null)
        ).withAddedSnapshot(new SnapshotFiles("snap-2", List.of(second), null));

        final Map<String, Object> written = toMap(generation);

        // each snapshot lists its file infos as plain names, which older versions can read, and no file info has an offset
        @SuppressWarnings("unchecked")
        final Map<String, Object> snapshots = (Map<String, Object>) written.get("snapshots");
        assertThat(snapshotFileList(snapshots, "snap-1"), equalTo(List.of(first.name(), second.name())));
        assertThat(snapshotFileList(snapshots, "snap-2"), equalTo(List.of(second.name())));
        @SuppressWarnings("unchecked")
        final List<Map<String, Object>> fileInfos = (List<Map<String, Object>>) written.get("files");
        assertThat(fileInfos.size(), equalTo(2));
        for (Map<String, Object> fileInfo : fileInfos) {
            assertFalse(fileInfo.containsKey("offset"));
        }
        assertSameSnapshots(generation, roundTrip(generation));
    }

    public void testListsWithCopiedFilesAreMixedArrays() throws IOException {
        final FileInfo uploaded = uploadedFile("_0.cfs");
        final FileInfo first = copiedFile("_1.cfs", FIRST_COPY, 100L);
        final FileInfo second = copiedFile("_2.cfs", FIRST_COPY, 0L);
        final BlobStoreIndexShardSnapshots generation = BlobStoreIndexShardSnapshots.EMPTY.withAddedSnapshot(
            new SnapshotFiles("snap-1", List.of(first, uploaded, second), null)
        );

        final Map<String, Object> written = toMap(generation);

        // an uploaded file info is a plain name, and a copied file info is an object with the blob name and the offset
        @SuppressWarnings("unchecked")
        final Map<String, Object> snapshots = (Map<String, Object>) written.get("snapshots");
        assertThat(
            snapshotFileList(snapshots, "snap-1"),
            equalTo(List.of(Map.of("name", FIRST_COPY, "offset", 100), uploaded.name(), Map.of("name", FIRST_COPY, "offset", 0)))
        );
        // the file infos in the "files" array have the offset as well
        @SuppressWarnings("unchecked")
        final List<Map<String, Object>> fileInfos = (List<Map<String, Object>>) written.get("files");
        assertThat(fileInfos.size(), equalTo(3));
        assertThat(fileInfos.stream().filter(fileInfo -> fileInfo.containsKey("offset")).count(), equalTo(2L));

        final BlobStoreIndexShardSnapshots parsed = roundTrip(generation);
        assertSameSnapshots(generation, parsed);
        assertThat(parsed.snapshots().get(0).indexFiles().get(0).offset(), equalTo(100L));
        assertFalse(parsed.snapshots().get(0).indexFiles().get(1).isCopied());
        assertThat(parsed.snapshots().get(0).indexFiles().get(2).offset(), equalTo(0L));
    }

    /**
     * A shard generation that an older version wrote has only plain names in its file lists, and must read as before.
     */
    public void testReadsAShardGenerationWithPlainNamesOnly() throws IOException {
        final String json = """
            {
              "files": [
                {"name": "__0", "physical_name": "_0.cfs", "length": 100, "checksum": "abc", "written_by": "%1$s"},
                {"name": "__1", "physical_name": "_1.cfs", "length": 200, "checksum": "def", "written_by": "%1$s"}
              ],
              "snapshots": {
                "snap-1": {"files": ["__0", "__1"], "shard_state_id": "state"},
                "snap-2": {"files": ["__1"]}
              }
            }
            """;

        final BlobStoreIndexShardSnapshots parsed = parse(Strings.format(json, Version.LATEST));

        assertThat(parsed.snapshots().size(), equalTo(2));
        final SnapshotFiles snap1 = parsed.snapshots().get(0);
        assertThat(snap1.snapshot(), equalTo("snap-1"));
        assertThat(snap1.shardStateIdentifier(), equalTo("state"));
        assertThat(snap1.indexFiles().stream().map(FileInfo::name).toList(), equalTo(List.of("__0", "__1")));
        assertThat(snap1.indexFiles().stream().map(FileInfo::isCopied).toList(), equalTo(List.of(false, false)));
        final SnapshotFiles snap2 = parsed.snapshots().get(1);
        assertThat(snap2.shardStateIdentifier(), nullValue());
        assertThat(snap2.indexFiles(), equalTo(List.of(snap1.indexFiles().get(1))));
        assertThat(parsed.findNameFile("__0"), sameInstance(snap1.indexFiles().get(0)));
        assertThat(parsed.retainedBlobBytes(), equalTo(300L));
    }

    public void testReadsAMixedShardGeneration() throws IOException {
        final String files = """
            "files": [
              {"name": "__0", "physical_name": "_0.cfs", "length": 100, "checksum": "abc", "written_by": "%1$s"},
              {"name": "__7", "physical_name": "_1.cfs", "length": 200, "checksum": "def", "written_by": "%1$s", "offset": 900},
              {"name": "__7", "physical_name": "_2.cfs", "length": 300, "checksum": "ghi", "written_by": "%1$s", "offset": 5000}
            ]""";
        final String snapshots = """
            "snapshots": {
              "snap-1": {"files": ["__0", {"name": "__7", "offset": 900}, {"offset": 5000, "name": "__7"}]},
              "snap-2": {"files": [{"name": "__7", "offset": 5000}]}
            }""";
        // the "snapshots" object may come before the "files" array, so test both orders
        final String json = "{" + (randomBoolean() ? files + "," + snapshots : snapshots + "," + files) + "}";

        final BlobStoreIndexShardSnapshots parsed = parse(Strings.format(json, Version.LATEST));

        final List<FileInfo> snap1 = parsed.snapshots().get(0).indexFiles();
        assertThat(snap1.stream().map(FileInfo::physicalName).toList(), equalTo(List.of("_0.cfs", "_1.cfs", "_2.cfs")));
        assertThat(snap1.stream().map(FileInfo::name).toList(), equalTo(List.of("__0", "__7", "__7")));
        assertFalse(snap1.get(0).isCopied());
        assertThat(snap1.get(1).offset(), equalTo(900L));
        assertThat(snap1.get(2).offset(), equalTo(5000L));
        assertThat(parsed.snapshots().get(1).indexFiles(), equalTo(List.of(snap1.get(2))));
    }

    public void testRejectsAReferenceToAFileThatIsNotThere() {
        final String json = """
            {
              "files": [
                {"name": "__7", "physical_name": "_1.cfs", "length": 200, "checksum": "def", "written_by": "%1$s", "offset": 900}
              ],
              "snapshots": {
                "snap-1": {"files": [%2$s]}
              }
            }
            """;
        // None of these references matches a file info. The first has another offset, the second has no offset, and the third has an
        // unknown name.
        for (String reference : List.of("{\"name\": \"__7\", \"offset\": 901}", "\"__7\"", "{\"name\": \"__8\", \"offset\": 900}")) {
            final String text = Strings.format(json, Version.LATEST, reference);
            try (var ignored = new BlobStoreIndexShardSnapshotsIntegritySuppressor()) {
                final IllegalStateException e = expectThrows(IllegalStateException.class, () -> parse(text));
                assertThat(e.getMessage(), containsString("shard index inconsistent at file"));
            }
        }
    }

    public void testRejectsAMalformedReferenceToACopiedFile() {
        final String json = """
            {
              "files": [
                {"name": "__7", "physical_name": "_1.cfs", "length": 200, "checksum": "def", "written_by": "%1$s", "offset": 900}
              ],
              "snapshots": {
                "snap-1": {"files": [%2$s]}
              }
            }
            """;
        // an object that lacks a name or an offset gets a message that says so
        for (String reference : List.of("{\"name\": \"__7\"}", "{\"offset\": 900}", "{}")) {
            final String text = Strings.format(json, Version.LATEST, reference);
            final ElasticsearchParseException e = expectThrows(ElasticsearchParseException.class, () -> parse(text));
            assertThat(e.getMessage(), containsString("needs both a name and an offset"));
        }
        // an unknown field or an array value fails in the same way as elsewhere in the shard generation
        for (String reference : List.of(
            "{\"name\": \"__7\", \"offset\": 900, \"unknown\": \"value\"}",
            "{\"name\": \"__7\", \"offset\": [900]}"
        )) {
            final String text = Strings.format(json, Version.LATEST, reference);
            expectThrows(ParsingException.class, () -> parse(text));
        }
    }

    public void testRejectsANegativeOffsetInAReferenceToACopiedFile() throws IOException {
        final String json = """
            {
              "files": [
                {"name": "__7", "physical_name": "_1.cfs", "length": 200, "checksum": "def", "written_by": "%1$s", "offset": 900}
              ],
              "snapshots": {
                "snap-1": {"files": [{"name": "__7", "offset": %2$d}]}
              }
            }
            """;
        final long negativeOffset = -randomLongBetween(1, Long.MAX_VALUE);
        final String text = Strings.format(json, Version.LATEST, negativeOffset);
        final ElasticsearchParseException e = expectThrows(ElasticsearchParseException.class, () -> parse(text));
        assertThat(e.getMessage(), containsString("invalid offset [" + negativeOffset + "] for file [__7]"));

        // the same reference with the correct offset of 900 parses
        final BlobStoreIndexShardSnapshots parsed = parse(Strings.format(json, Version.LATEST, 900));
        assertThat(parsed.snapshots().get(0).indexFiles().size(), equalTo(1));
        assertThat(parsed.snapshots().get(0).indexFiles().get(0).offset(), equalTo(900L));
    }

    /**
     * Returns the file info that {@link BlobStoreIndexShardSnapshots#partitionSnapshotFiles} would reuse for the Lucene file of
     * {@code fileInfo}, or null if the shard generation has none.
     */
    private static FileInfo knownFile(BlobStoreIndexShardSnapshots generation, FileInfo fileInfo) {
        final String physicalName = fileInfo.physicalName();
        final var metadata = new Store.MetadataSnapshot(Map.of(physicalName, fileInfo.metadata()), Map.of(), 0);
        final Collection<FileInfo> reusable = generation.partitionSnapshotFiles(List.of(physicalName), metadata).reusableFiles();
        assertThat(reusable.size(), lessThanOrEqualTo(1));
        return reusable.isEmpty() ? null : reusable.iterator().next();
    }

    @SuppressWarnings("unchecked")
    private static List<Object> snapshotFileList(Map<String, Object> snapshots, String snapshotName) {
        return (List<Object>) ((Map<String, Object>) snapshots.get(snapshotName)).get("files");
    }

    private static void assertSameSnapshots(BlobStoreIndexShardSnapshots expected, BlobStoreIndexShardSnapshots actual) {
        assertThat(actual.snapshots().size(), equalTo(expected.snapshots().size()));
        for (int s = 0; s < expected.snapshots().size(); s++) {
            final SnapshotFiles expectedSnapshot = expected.snapshots().get(s);
            final SnapshotFiles actualSnapshot = actual.snapshots().get(s);
            assertSnapshotEquals(expectedSnapshot, actualSnapshot);
            for (int f = 0; f < expectedSnapshot.indexFiles().size(); f++) {
                assertThat(actualSnapshot.indexFiles().get(f).isCopied(), equalTo(expectedSnapshot.indexFiles().get(f).isCopied()));
            }
        }
    }

    private BlobStoreIndexShardSnapshots roundTrip(BlobStoreIndexShardSnapshots generation) throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, BytesReference.bytes(toBuilder(generation)))) {
            return BlobStoreIndexShardSnapshots.fromXContent(parser);
        }
    }

    private static Map<String, Object> toMap(BlobStoreIndexShardSnapshots generation) throws IOException {
        return XContentHelper.convertToMap(BytesReference.bytes(toBuilder(generation)), false, XContentType.JSON).v2();
    }

    private static XContentBuilder toBuilder(BlobStoreIndexShardSnapshots generation) throws IOException {
        final XContentBuilder builder = JsonXContent.contentBuilder();
        builder.startObject();
        generation.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        return builder;
    }

    private BlobStoreIndexShardSnapshots parse(String json) throws IOException {
        try (XContentParser parser = createParser(JsonXContent.jsonXContent, json)) {
            return BlobStoreIndexShardSnapshots.fromXContent(parser);
        }
    }

    private static FileInfo copiedFile(String physicalName, String blobName, long offset) {
        return FileInfo.inCopiedBlob(blobName, metadata(physicalName), offset);
    }

    private static FileInfo uploadedFile(String physicalName) {
        return new FileInfo(BlobStoreRepository.UPLOADED_DATA_BLOB_PREFIX + randomAlphaOfLength(10), metadata(physicalName), null);
    }

    private static StoreFileMetadata metadata(String physicalName) {
        return new StoreFileMetadata(physicalName, between(16, 1 << 20), randomAlphaOfLength(8), Version.LATEST.toString());
    }
}
