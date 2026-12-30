/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.FileSetFingerprint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.List;

/**
 * Segment-dictionary-encoded file listing implementing {@link FileList}.
 * Compresses path storage from ~700 bytes/file (StorageEntry) to ~52 bytes/file
 * by interning path segments into a shared dictionary and referencing them by index.
 */
final class DictionaryFileList implements FileList {

    /** Store basePath exactly as the common prefix string (e.g. "s3://bucket/data/") */
    private final String basePath;

    private final String[] tokens; // dictionary: index → segment string
    private final short[] pathTokens; // flat array of token indices for all paths
    private final int[] pathStarts; // start index in pathTokens for each file
    private final long[] sizes; // per-file size
    private final long[] mtimesMillis; // per-file mtime
    @Nullable
    private final ListingVersions versions; // per-file object version, null when no file has one
    @Nullable
    private final String sharedExtension; // common extension (e.g. ".parquet")
    @Nullable
    private final String originalPattern;
    @Nullable
    private final PartitionMetadata partitionMetadata;
    private final int fileCount;
    /**
     * File-set fingerprint carried over from the raw list this was compacted from — compaction preserves
     * the file set exactly and the fingerprint is order-independent, so the pass-through value equals what
     * a recomputation over the compacted representation would produce, without re-materializing paths.
     */
    @Nullable
    private final FileSetFingerprint fileSetFingerprint;
    private final List<String> listingWarnings;
    private final long estimatedBytes;

    DictionaryFileList(
        String basePath,
        String[] tokens,
        short[] pathTokens,
        int[] pathStarts,
        long[] sizes,
        long[] mtimesMillis,
        @Nullable ListingVersions versions,
        @Nullable String sharedExtension,
        @Nullable String originalPattern,
        @Nullable PartitionMetadata partitionMetadata,
        int fileCount,
        @Nullable FileSetFingerprint fileSetFingerprint,
        List<String> listingWarnings
    ) {
        assert partitionMetadata == null || partitionMetadata.coversFileCount(fileCount)
            : "partition metadata covers [" + partitionMetadata.fileCount() + "] files but the listing has [" + fileCount + "]";
        this.basePath = basePath;
        this.tokens = tokens;
        this.pathTokens = pathTokens;
        this.pathStarts = pathStarts;
        this.sizes = sizes;
        this.mtimesMillis = mtimesMillis;
        this.versions = versions;
        this.sharedExtension = sharedExtension;
        this.originalPattern = originalPattern;
        this.partitionMetadata = partitionMetadata;
        this.fileCount = fileCount;
        this.fileSetFingerprint = fileSetFingerprint;
        this.listingWarnings = listingWarnings == null || listingWarnings.isEmpty() ? List.of() : List.copyOf(listingWarnings);
        this.estimatedBytes = computeEstimatedBytes();
    }

    @Override
    @Nullable
    public FileSetFingerprint fileSetFingerprint() {
        return fileSetFingerprint;
    }

    @Override
    public int fileCount() {
        return fileCount;
    }

    @Override
    public StoragePath path(int i) {
        StringBuilder sb = new StringBuilder(basePath);
        int start = pathStarts[i];
        int end = pathStarts[i + 1];
        for (int t = start; t < end; t++) {
            if (t > start) {
                sb.append('/');
            }
            sb.append(tokens[Short.toUnsignedInt(pathTokens[t])]);
        }
        if (sharedExtension != null) {
            sb.append(sharedExtension);
        }
        return StoragePath.of(sb.toString());
    }

    @Override
    public long size(int i) {
        return sizes[i];
    }

    @Override
    public long lastModifiedMillis(int i) {
        return mtimesMillis[i];
    }

    @Override
    @Nullable
    public String version(int i) {
        return versions == null ? null : versions.version(i);
    }

    @Override
    @Nullable
    public String originalPattern() {
        return originalPattern;
    }

    @Override
    @Nullable
    public PartitionMetadata partitionMetadata() {
        return partitionMetadata;
    }

    @Override
    public boolean isResolved() {
        return true;
    }

    @Override
    public boolean isEmpty() {
        return fileCount == 0;
    }

    /**
     * Computed once at construction. The shared {@code Cache} runs its weigher twice on every hit that is not
     * already at the LRU head - {@code Cache.promote} sends an existing entry through {@code relinkAtHead}, whose
     * {@code unlink} subtracts {@code weigher.applyAsLong} and whose {@code linkAtHead} adds it back - and this
     * weight is not a constant: it walks the dictionary. A listing is immutable, so one computation is exact.
     */
    @Override
    public long estimatedBytes() {
        return estimatedBytes;
    }

    private long computeEstimatedBytes() {
        // object header + reference fields
        long bytes = 64;
        // basePath String: object header (40B) + char data
        bytes += basePath.length() * (long) Character.BYTES;
        for (String token : tokens) {
            // per-String: ~40B object overhead + char data
            bytes += 40 + token.length() * (long) Character.BYTES;
        }
        if (versions != null) {
            bytes += versions.ramBytesUsed();
        }
        bytes += pathTokens.length * (long) Short.BYTES;
        bytes += (long) pathStarts.length * Integer.BYTES;
        bytes += sizes.length * (long) Long.BYTES;
        bytes += mtimesMillis.length * (long) Long.BYTES;
        if (sharedExtension != null) {
            bytes += 40 + sharedExtension.length() * (long) Character.BYTES;
        }
        return bytes + listingWarningBytes();
    }

    @Override
    public List<String> listingWarnings() {
        return listingWarnings;
    }

    String basePath() {
        return basePath;
    }

    int tokenCount() {
        return tokens.length;
    }

    String tokenAt(int i) {
        return tokens[i];
    }

    int pathTokenCount() {
        return pathTokens.length;
    }

    short pathTokenAt(int i) {
        return pathTokens[i];
    }

    int pathStartAt(int i) {
        return pathStarts[i];
    }

    long sizeAt(int i) {
        return sizes[i];
    }

    long mtimeAt(int i) {
        return mtimesMillis[i];
    }

    @Nullable
    ListingVersions versions() {
        return versions;
    }

    @Nullable
    String sharedExtension() {
        return sharedExtension;
    }
}
