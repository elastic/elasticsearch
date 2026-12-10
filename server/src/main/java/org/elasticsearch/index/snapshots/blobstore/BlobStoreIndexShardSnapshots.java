/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.snapshots.blobstore;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.common.xcontent.XContentParserUtils;
import org.elasticsearch.core.Nullable;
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
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/**
 * Contains information about all snapshots for the given shard in repository
 * <p>
 * This class is used to find shard files that were already snapshotted and clear out shard files that are no longer referenced by any
 * snapshots of the shard.
 * <p>
 * This class keeps each file info once, even when several snapshots list it, and tells file infos apart by name and offset. An uploaded
 * file info has a name of its own. The file infos in one copied blob all have the blob's name, so only their offsets tell them apart. See
 * {@link FileInfo} for copied file infos.
 */
public class BlobStoreIndexShardSnapshots implements Iterable<SnapshotFiles>, ToXContentFragment {

    public static final BlobStoreIndexShardSnapshots EMPTY = new BlobStoreIndexShardSnapshots(Map.of(), List.of());

    /**
     * The key of a file info in the {@code files} map: its name, plus its offset if it is a copied file info.
     *
     * @param name   the {@link FileInfo#name()} of the file info
     * @param offset the {@link FileInfo#offset()} of a copied file info, or {@code null} for an uploaded file info
     */
    private record FileKey(String name, @Nullable Long offset) {

        static FileKey of(FileInfo fileInfo) {
            return new FileKey(fileInfo.name(), fileInfo.isCopied() ? fileInfo.offset() : null);
        }

        /**
         * Used in error messages about a damaged shard generation. A key without an offset prints as just the name, as these messages did
         * before file infos had offsets.
         */
        @Override
        public String toString() {
            return offset == null ? name : name + " at offset " + offset;
        }
    }

    private final List<SnapshotFiles> shardSnapshots;
    private final Map<FileKey, FileInfo> files;

    private BlobStoreIndexShardSnapshots(Map<FileKey, FileInfo> files, List<SnapshotFiles> shardSnapshots) {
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
        Map<FileKey, FileInfo> newFiles = new HashMap<>();
        for (SnapshotFiles snapshot : shardSnapshots) {
            if (survivingSnapshotNames.contains(snapshot.snapshot()) == false) {
                continue;
            }
            updatedSnapshots.add(snapshot);
            for (FileInfo fileInfo : snapshot.indexFiles()) {
                FileInfo oldFile = newFiles.put(FileKey.of(fileInfo), fileInfo);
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
        Map<FileKey, FileInfo> updatedFiles = null;
        for (FileInfo fileInfo : snapshotFiles.indexFiles()) {
            final FileKey key = FileKey.of(fileInfo);
            final FileInfo known = files.get(key);
            if (known == null) {
                if (updatedFiles == null) {
                    updatedFiles = new HashMap<>(files);
                }
                updatedFiles.put(key, fileInfo);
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

    // Maps the name of each copied blob to one of the copied file infos in that blob. findNameFile builds this map the first time it needs
    // it, because only snapshot deletion calls findNameFile. It is empty when there are no copied file infos.
    private volatile Map<String, FileInfo> copiedFilesByName;

    /**
     * Finds a file info by its blob name ({@link FileInfo#name()}), not by its Lucene file name. Several copied file infos can share a blob
     * name, and then this method returns any one of them. That is enough for snapshot deletion, which only needs to know whether a
     * remaining snapshot still uses the blob.
     *
     * @param name blob name, as in {@link FileInfo#name()}
     * @return file info or null if file is not present in any of snapshots
     */
    public FileInfo findNameFile(String name) {
        final FileInfo uploaded = files.get(new FileKey(name, null));
        if (uploaded != null) {
            return uploaded;
        }
        var byName = copiedFilesByName;
        if (byName == null) {
            byName = new HashMap<>();
            for (FileInfo fileInfo : files.values()) {
                if (fileInfo.isCopied()) {
                    byName.putIfAbsent(fileInfo.name(), fileInfo);
                }
            }
            // most shards have no copied file infos, so store the shared empty map instead of an empty HashMap for every shard
            copiedFilesByName = byName.isEmpty() ? Map.of() : byName;
        }
        return byName.get(name);
    }

    @Override
    public Iterator<SnapshotFiles> iterator() {
        return shardSnapshots.iterator();
    }

    static final class Fields {
        static final String FILES = "files";
        static final String SNAPSHOTS = "snapshots";
        static final String SHARD_STATE_ID = "shard_state_id";
        static final String NAME = "name";
        static final String OFFSET = "offset";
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
     * Each snapshot's list refers to its file infos by name, as in the example above. A copied file info shares its name with the other
     * file infos in its copied blob, so the list refers to it by an object with its name and offset. One list can hold both kinds of entry.
     * A shard with no copied file infos is written exactly as in the example above, so older versions can still read it. Here is a list
     * with one uploaded file info and two copied file infos from the same copied blob:
     * <pre>
     * <code>
     *         "snapshot_3": {
     *             "files": ["__0", {"name": "__7", "offset": 900}, {"name": "__7", "offset": 5000}]
     *         }
     * </code>
     * </pre>
     */
    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        // First we list all blobs with their file infos:
        builder.startArray(Fields.FILES);
        for (FileInfo fileInfo : files.values()) {
            FileInfo.toXContent(fileInfo, builder, params);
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
                if (fileInfo.isCopied()) {
                    builder.startObject();
                    builder.field(Fields.NAME, fileInfo.name());
                    builder.field(Fields.OFFSET, fileInfo.offset());
                    builder.endObject();
                } else {
                    builder.value(fileInfo.name());
                }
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
        final Set<FileKey> referenced = new HashSet<>();
        for (SnapshotFiles snapshot : shardSnapshots) {
            for (FileInfo fileInfo : snapshot.indexFiles()) {
                referenced.add(FileKey.of(fileInfo));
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
        record SnapshotFileKeys(String snapshotName, List<FileKey> fileKeys) {}
        List<SnapshotFileKeys> snapshotsAndFiles = new ArrayList<>();
        Map<String, String> historyUUIDs = new HashMap<>();
        Map<FileKey, FileInfo> files = new HashMap<>();

        // Most snapshots of a shard list the same files. Keep one FileKey object per file and one String per blob name, so that all
        // snapshots share them, and the copied file infos of one copied blob share one String for its name.
        final Map<String, String> internedFileNames = new HashMap<>();
        final Map<FileKey, FileKey> internedFileKeys = new HashMap<>();
        final UnaryOperator<FileKey> fileKeyDeduplicator = key -> internedFileKeys.computeIfAbsent(
            key,
            k -> new FileKey(internedFileNames.computeIfAbsent(k.name(), Function.identity()), k.offset())
        );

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
                        files.put(fileKeyDeduplicator.apply(FileKey.of(fileInfo)), fileInfo);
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
                                    snapshotsAndFiles.add(
                                        new SnapshotFileKeys(
                                            snapshot,
                                            XContentParserUtils.parseList(parser, p -> fileKeyDeduplicator.apply(parseFileKey(p)))
                                        )
                                    );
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
        for (SnapshotFileKeys entry : snapshotsAndFiles) {
            List<FileInfo> fileInfosBuilder = new ArrayList<>();
            for (FileKey file : entry.fileKeys()) {
                FileInfo fileInfo = files.get(file);
                if (fileInfo == null) {
                    // could happen in production if the repo contents are corrupted
                    final var exception = new IllegalStateException("shard index inconsistent at file [" + file + "]");
                    assert INTEGRITY_ASSERTIONS_ENABLED == false : exception;
                    throw exception;
                }
                // Check that keys and names are shared, as set up above: every snapshot that lists a file info uses the same FileKey
                // object, and keys with the same name use the same String object.
                assert file == internedFileKeys.get(file) : "file key [" + file + "] not deduplicated";
                assert file.name() == internedFileNames.get(file.name()) : "file name [" + file.name() + "] not deduplicated";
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

    /**
     * Parses one entry of a snapshot's list of files: a plain string with the name of an uploaded file info, or an object with the name and
     * offset of a copied file info. The parser must be positioned on the entry.
     */
    private static FileKey parseFileKey(XContentParser parser) throws IOException {
        if (parser.currentToken().isValue()) {
            return new FileKey(parser.text(), null);
        }
        XContentParserUtils.ensureExpectedToken(XContentParser.Token.START_OBJECT, parser.currentToken(), parser);
        String name = null;
        Long offset = null;
        String currentFieldName;
        while ((currentFieldName = parser.nextFieldName()) != null) {
            final XContentParser.Token token = parser.nextToken();
            if (token.isValue() == false) {
                XContentParserUtils.throwUnknownToken(token, parser);
            }
            switch (currentFieldName) {
                case Fields.NAME -> name = parser.text();
                case Fields.OFFSET -> offset = parser.longValue();
                default -> XContentParserUtils.throwUnknownField(currentFieldName, parser);
            }
        }
        if (name == null || offset == null) {
            throw new ElasticsearchParseException(
                "a file reference with an offset needs both a name and an offset, got name [" + name + "] and offset [" + offset + "]"
            );
        } else if (offset < 0) {
            throw new ElasticsearchParseException("invalid offset [" + offset + "] for file [" + name + "]");
        }
        return new FileKey(name, offset);
    }
}
