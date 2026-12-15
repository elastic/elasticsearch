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
import org.elasticsearch.common.lucene.store.ByteArrayIndexInput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot.FileInfo;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshots.FilesForSnapshot;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.store.StoreFileMetadata;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.index.store.StoreFileMetadata.UNAVAILABLE_WRITER_UUID;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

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
}
