/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.snapshots.blobstore;

import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.common.xcontent.XContentParserUtils;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot.FileInfo;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.index.store.StoreFileMetadata;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Contains information about all snapshots for the given shard in repository
 * <p>
 * This class is used to find shard files that were already snapshotted and clear out shard files that are no longer referenced by any
 * snapshots of the shard.
 */
public class BlobStoreIndexShardSnapshots implements Iterable<SnapshotFiles>, ToXContentFragment {

    public static final BlobStoreIndexShardSnapshots EMPTY = new BlobStoreIndexShardSnapshots(Map.of(), List.of());

    private final List<SnapshotFiles> shardSnapshots;
    private final Map<String, FileInfo> files;

    private BlobStoreIndexShardSnapshots(Map<String, FileInfo> files, List<SnapshotFiles> shardSnapshots) {
        this.shardSnapshots = List.copyOf(shardSnapshots);
        this.files = files;
        assert assertFilesMatchSnapshots();
    }

    /**
     * Creates a new list of the shard's snapshots ({@link BlobStoreIndexShardSnapshots}) retaining only the shard snapshots
     * specified by ID in {@code retainedSnapshots}. Typically used for snapshot deletions, which reduce the shard snapshots.
     */
    public BlobStoreIndexShardSnapshots withRetainedSnapshots(Set<SnapshotId> retainedSnapshots) {
        if (retainedSnapshots.isEmpty()) {
            return EMPTY;
        }
        final var survivingSnapshotNames = retainedSnapshots.stream().map(SnapshotId::getName).collect(Collectors.toSet());
        final ArrayList<SnapshotFiles> updatedSnapshots = new ArrayList<>(survivingSnapshotNames.size());
        Map<String, FileInfo> newFiles = new HashMap<>();
        for (SnapshotFiles snapshot : shardSnapshots) {
            if (survivingSnapshotNames.contains(snapshot.snapshot()) == false) {
                continue;
            }
            updatedSnapshots.add(snapshot);
            for (FileInfo fileInfo : snapshot.indexFiles()) {
                FileInfo oldFile = newFiles.put(fileInfo.name(), fileInfo);
                assert oldFile == null || oldFile.isSame(fileInfo);
            }
        }
        return new BlobStoreIndexShardSnapshots(newFiles, updatedSnapshots);
    }

    /**
     * Creates a new list of the shard's snapshots ({@link BlobStoreIndexShardSnapshots}) adding a new shard snapshot
     * ({@link SnapshotFiles}).
     */
    public BlobStoreIndexShardSnapshots withAddedSnapshot(SnapshotFiles snapshotFiles) {
        Map<String, FileInfo> updatedFiles = null;
        for (FileInfo fileInfo : snapshotFiles.indexFiles()) {
            final FileInfo known = files.get(fileInfo.name());
            if (known == null) {
                if (updatedFiles == null) {
                    updatedFiles = new HashMap<>(files);
                }
                updatedFiles.put(fileInfo.name(), fileInfo);
            } else {
                assert fileInfo.isSame(known);
            }
        }
        return new BlobStoreIndexShardSnapshots(
            updatedFiles == null ? files : updatedFiles,
            CollectionUtils.appendToCopyNoNullElements(shardSnapshots, snapshotFiles)
        );
    }

    /**
     * Create a new instance that has a new snapshot by name {@code target} added which shares all files with the snapshot of name
     * {@code source}.
     *
     * @param source source snapshot name
     * @param target target snapshot name
     * @return new instance with added cloned snapshot
     */
    public BlobStoreIndexShardSnapshots withClone(String source, String target) {
        SnapshotFiles sourceFiles = null;
        for (SnapshotFiles shardSnapshot : shardSnapshots) {
            if (shardSnapshot.snapshot().equals(source)) {
                sourceFiles = shardSnapshot;
                break;
            }
        }
        if (sourceFiles == null) {
            throw new IllegalArgumentException("unknown source [" + source + "]");
        }
        return new BlobStoreIndexShardSnapshots(
            files,
            CollectionUtils.appendToCopyNoNullElements(shardSnapshots, sourceFiles.withSnapshotName(target))
        );
    }

    /**
     * The total length of the data blobs that the retained snapshots of this shard reference. A blob that several snapshots share counts
     * once, and a file whose contents are inlined in the metadata has no blob and counts for nothing.
     *
     * @throws ArithmeticException if the total does not fit in a {@code long}, rather than reporting a wrapped, wrong size
     */
    public long retainedBlobBytes() {
        long total = 0;
        for (FileInfo fileInfo : files.values()) {
            if (fileInfo.metadata().hashEqualsContents() == false) {
                total = Math.addExact(total, fileInfo.length());
            }
        }
        return total;
    }

    /**
     * Returns list of snapshots
     *
     * @return list of snapshots
     */
    public List<SnapshotFiles> snapshots() {
        return this.shardSnapshots;
    }

    public record FilesForSnapshot(Collection<FileInfo> reusableFiles, Collection<StoreFileMetadata> newFiles) {}

    /**
     * Partitions the snapshot's files to the ones that are reusable (i.e., can be reused by the snapshot)
     * and the ones that are new (i.e., first time appear in this snapshot).
     *
     * @param fileNames Lucene filenames to match, each present in {@code metadata}
     * @param metadata metadata for the current commit
     * @return reusable and new files for the snapshot
     */
    public FilesForSnapshot partitionSnapshotFiles(Collection<String> fileNames, Store.MetadataSnapshot metadata) {
        final Map<String, StoreFileMetadata> remainingFilesByName = new HashMap<>(fileNames.size());

        for (String fileName : fileNames) {
            final StoreFileMetadata currentFileMetadata = metadata.get(fileName);
            remainingFilesByName.put(fileName, currentFileMetadata);
        }

        final List<FileInfo> reusableFiles = new ArrayList<>();

        for (FileInfo candidate : files.values()) {
            final String name = candidate.physicalName();
            final StoreFileMetadata currentFile = remainingFilesByName.get(name);
            if (currentFile != null && candidate.isSame(currentFile)) {
                reusableFiles.add(candidate);
                remainingFilesByName.remove(name);
            }
        }

        return new FilesForSnapshot(reusableFiles, remainingFilesByName.values());
    }

    /**
     * Finds reference to a snapshotted file by its snapshot name
     *
     * @param name file name
     * @return file info or null if file is not present in any of snapshots
     */
    public FileInfo findNameFile(String name) {
        return files.get(name);
    }

    @Override
    public Iterator<SnapshotFiles> iterator() {
        return shardSnapshots.iterator();
    }

    static final class Fields {
        static final String FILES = "files";
        static final String SNAPSHOTS = "snapshots";
        static final String SHARD_STATE_ID = "shard_state_id";
    }

    /**
     * Writes index file for the shard in the following format.
     * <pre>
     * <code>
     * {
     *     "files": [{
     *         "name": "__3",
     *         "physical_name": "_0.si",
     *         "length": 310,
     *         "checksum": "1tpsg3p",
     *         "written_by": "5.1.0",
     *         "meta_hash": "P9dsFxNMdWNlb......"
     *     }, {
     *         "name": "__2",
     *         "physical_name": "segments_2",
     *         "length": 150,
     *         "checksum": "11qjpz6",
     *         "written_by": "5.1.0",
     *         "meta_hash": "P9dsFwhzZWdtZ......."
     *     }, {
     *         "name": "__1",
     *         "physical_name": "_0.cfe",
     *         "length": 363,
     *         "checksum": "er9r9g",
     *         "written_by": "5.1.0"
     *     }, {
     *         "name": "__0",
     *         "physical_name": "_0.cfs",
     *         "length": 3354,
     *         "checksum": "491liz",
     *         "written_by": "5.1.0"
     *     }, {
     *         "name": "__4",
     *         "physical_name": "segments_3",
     *         "length": 150,
     *         "checksum": "134567",
     *         "written_by": "5.1.0",
     *         "meta_hash": "P9dsFwhzZWdtZ......."
     *     }],
     *     "snapshots": {
     *         "snapshot_1": {
     *             "files": ["__0", "__1", "__2", "__3"]
     *         },
     *         "snapshot_2": {
     *             "files": ["__0", "__1", "__2", "__4"]
     *         }
     *     }
     * }
     * }
     * </code>
     * </pre>
     */
    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        // First we list all blobs with their file infos:
        builder.startArray(Fields.FILES);
        for (Map.Entry<String, FileInfo> entry : files.entrySet()) {
            FileInfo.toXContent(entry.getValue(), builder, params);
        }
        builder.endArray();
        // Then we list all snapshots with list of all blobs that are used by the snapshot
        builder.startObject(Fields.SNAPSHOTS);
        final Set<String> snapshotNames = Sets.newHashSetWithExpectedSize(shardSnapshots.size());
        for (SnapshotFiles snapshot : shardSnapshots) {
            final String snapshotName = snapshot.snapshot();
            if (snapshotNames.add(snapshotName) == false) {
                // Almost impossible but can happen with legacy numbered shard gens, or post-corruption rebuilding, or multiple clusters
                // taking snapshots at once; the resulting metadata won't be readable because snapshotName is an object key, so we'd best
                // just not even write it.
                //
                // Failing here may leave a partially-written object but that's ok, nothing is going to read that object (e.g. in a
                // `FsRepository` it's either a `pending-*` file or an `index-${UUID}` with a fresh UUID), so the repository remains fully
                // readable in this state. Subsequent writes may continue to fail in the same way. Some later operation (e.g. deleting the
                // snapshot with the duplicate name, or every snapshot containing this index) will clean up any leftovers.
                throw new IllegalStateException("duplicate snapshot name [" + snapshotName + "]");
            }
            builder.startObject(snapshotName);
            builder.startArray(Fields.FILES);
            for (FileInfo fileInfo : snapshot.indexFiles()) {
                builder.value(fileInfo.name());
            }
            builder.endArray();
            if (snapshot.shardStateIdentifier() != null) {
                builder.field(Fields.SHARD_STATE_ID, snapshot.shardStateIdentifier());
            }
            builder.endObject();
        }
        builder.endObject();
        return builder;
    }

    static volatile boolean INTEGRITY_ASSERTIONS_ENABLED = true;

    public static boolean areIntegrityAssertionsEnabled() {
        return INTEGRITY_ASSERTIONS_ENABLED;
    }

    // assert that every file in `files` is referenced by at least one snapshot and vice versa (i.e., there's no file that is
    // referenced by a snapshot that is not in `files`)
    private boolean assertFilesMatchSnapshots() {
        final Set<String> referenced = new HashSet<>();
        for (SnapshotFiles snapshot : shardSnapshots) {
            for (FileInfo fileInfo : snapshot.indexFiles()) {
                referenced.add(fileInfo.name());
            }
        }
        assert referenced.equals(files.keySet()) : "files " + files.keySet() + " do not match snapshot references " + referenced;
        return true;
    }

    public static BlobStoreIndexShardSnapshots fromXContent(XContentParser parser) throws IOException {
        XContentParser.Token token = parser.currentToken();
        if (token == null) { // New parser
            token = parser.nextToken();
        }
        record SnapshotFileNames(String snapshotName, List<String> fileNames) {}
        List<SnapshotFileNames> snapshotsAndFiles = new ArrayList<>();
        Map<String, String> historyUUIDs = new HashMap<>();
        Map<String, FileInfo> files = new HashMap<>();
        // Every snapshot lists the names of all its files and most of them are shared with other snapshots of the same shard, so we
        // deduplicate the names to avoid having separate copies of the same `String` file name. To deduplicate, we reuse the
        // `fileInfo.name()` that we got when parsing the `files` array.
        // However, if the `snapshots` object comes before the `files` array, `files` is still empty when we parse the snapshots,
        // so we fall back to this map, which keeps the first copy of each name.
        Map<String, String> fallbackFileNames = new HashMap<>();
        XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, token, parser);
        String currentFieldName;
        while ((currentFieldName = parser.nextFieldName()) != null) {
            token = parser.nextToken();
            switch (token) {
                case START_ARRAY -> {
                    if (Fields.FILES.equals(currentFieldName) == false) {
                        XContentParserUtils.throwUnknownField(currentFieldName, parser);
                    }
                    while (parser.nextToken() != XContentParser.Token.END_ARRAY) {
                        FileInfo fileInfo = FileInfo.fromXContent(parser);
                        files.put(fileInfo.name(), fileInfo);
                    }
                }
                case START_OBJECT -> {
                    if (Fields.SNAPSHOTS.equals(currentFieldName) == false) {
                        XContentParserUtils.throwUnknownField(currentFieldName, parser);
                    }
                    String snapshot;
                    while ((snapshot = parser.nextFieldName()) != null) {
                        XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.nextToken(), parser);
                        while ((currentFieldName = parser.nextFieldName()) != null) {
                            token = parser.nextToken();
                            if (Fields.FILES.equals(currentFieldName)) {
                                if (token == XContentParser.Token.START_ARRAY) {
                                    snapshotsAndFiles.add(new SnapshotFileNames(snapshot, XContentParserUtils.parseList(parser, p -> {
                                        final String name = p.text();
                                        final FileInfo fileInfo = files.get(name);
                                        return fileInfo != null
                                            // we already got the name when we parsed the `files` array, so reuse it
                                            ? fileInfo.name()
                                            // the `files` array has not been parsed yet, so keep the first copy of the name
                                            : fallbackFileNames.computeIfAbsent(name, Function.identity());
                                    })));
                                }
                            } else if (Fields.SHARD_STATE_ID.equals(currentFieldName)) {
                                historyUUIDs.put(snapshot, parser.text());
                            }
                        }
                    }
                }
                default -> XContentParserUtils.throwUnknownToken(token, parser);
            }
        }

        List<SnapshotFiles> snapshots = new ArrayList<>(snapshotsAndFiles.size());
        for (SnapshotFileNames entry : snapshotsAndFiles) {
            List<FileInfo> fileInfosBuilder = new ArrayList<>();
            for (String fileName : entry.fileNames()) {
                FileInfo fileInfo = files.get(fileName);
                if (fileInfo == null) {
                    // could happen in production if the repo contents are corrupted
                    final var exception = new IllegalStateException("shard index inconsistent at fileName [" + fileName + "]");
                    assert INTEGRITY_ASSERTIONS_ENABLED == false : exception;
                    throw exception;
                }

                // all snapshots that list a file share the same `String` for its name, either the name of its `FileInfo`
                // if the `files` array was parsed first, otherwise the one in `fallbackFileNames`
                assert fileName == fileInfo.name() || fileName == fallbackFileNames.get(fileName)
                    : "fileName name [" + fileName + "] not deduplicated";
                fileInfosBuilder.add(fileInfo);
            }
            snapshots.add(
                new SnapshotFiles(
                    entry.snapshotName(),
                    Collections.unmodifiableList(fileInfosBuilder),
                    historyUUIDs.get(entry.snapshotName())
                )
            );
        }
        return new BlobStoreIndexShardSnapshots(files, snapshots);
    }

}
