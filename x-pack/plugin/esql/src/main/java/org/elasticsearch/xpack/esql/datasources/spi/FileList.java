/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.FileSetFingerprint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;

import java.util.List;
import java.util.Objects;

/**
 * Indexed view over a resolved set of files from an external data source.
 * Implementations are package-private within the {@code datasources.glob} package;
 * consumers should depend only on this interface.
 * <p>
 * Two sentinel instances encode distinct states:
 * <ul>
 *   <li>{@link #UNRESOLVED} — glob not yet expanded ({@code isResolved() == false, isEmpty() == false})</li>
 *   <li>{@link #EMPTY} — glob expanded but matched zero files ({@code isResolved() == true, isEmpty() == true})</li>
 * </ul>
 */
public interface FileList {

    /** Sentinel: single-file path, glob not yet applied ({@code isResolved() == false}). */
    FileList UNRESOLVED = new FileList() {
        @Override
        public int fileCount() {
            return 0;
        }

        @Override
        public StoragePath path(int i) {
            return null;
        }

        @Override
        public long size(int i) {
            return 0;
        }

        @Override
        public long lastModifiedMillis(int i) {
            return 0;
        }

        @Override
        public String originalPattern() {
            return null;
        }

        @Override
        public PartitionMetadata partitionMetadata() {
            return null;
        }

        @Override
        public boolean isResolved() {
            return false;
        }

        @Override
        public boolean isEmpty() {
            return false;
        }

        @Override
        public long estimatedBytes() {
            return 0;
        }

        @Override
        public String toString() {
            return "FileList[UNRESOLVED]";
        }
    };

    /** Sentinel: glob expanded but matched zero files ({@code isResolved() == true, isEmpty() == true}). */
    FileList EMPTY = new FileList() {
        @Override
        public int fileCount() {
            return 0;
        }

        @Override
        public StoragePath path(int i) {
            return null;
        }

        @Override
        public long size(int i) {
            return 0;
        }

        @Override
        public long lastModifiedMillis(int i) {
            return 0;
        }

        @Override
        public String originalPattern() {
            return null;
        }

        @Override
        public PartitionMetadata partitionMetadata() {
            return null;
        }

        @Override
        public boolean isResolved() {
            return true;
        }

        @Override
        public boolean isEmpty() {
            return true;
        }

        @Override
        public long estimatedBytes() {
            return 0;
        }

        @Override
        public String toString() {
            return "FileList[EMPTY]";
        }
    };

    int fileCount();

    StoragePath path(int i);

    long size(int i);

    /**
     * Total size of the listed files, leaving out those whose size the listing did not report. Unlike
     * {@link #estimatedBytes()}, which is the heap this list occupies, this is the data it points at.
     */
    default long totalSizeInBytes() {
        long total = 0;
        for (int i = 0, count = fileCount(); i < count; i++) {
            total += Math.max(0, size(i));
        }
        return total;
    }

    long lastModifiedMillis(int i);

    /**
     * Object version of file {@code i} as the listing reported it (ETag, generation or modification time), or
     * {@code null} when the listing did not report one. Carried to the storage object so its footer is cached under
     * that version; see {@link StorageObject#version()}.
     */
    @Nullable
    default String version(int i) {
        return null;
    }

    @Nullable
    String originalPattern();

    @Nullable
    PartitionMetadata partitionMetadata();

    boolean isResolved();

    boolean isEmpty();

    long estimatedBytes();

    /**
     * Whether listing stopped at a caller-supplied bound rather than reaching the end of the glob, so this
     * list is a prefix of the files the pattern (and any partition filters) matches and {@link #fileCount()} is
     * a floor, not a total.
     * <p>
     * Only resolution ever asks for a bound. Under inferred {@code first_file_wins} and a declared mapping
     * that prefix is of the files this query's filters keep, large enough for one file to define the schema
     * (or, for a declaration, to count files and derive partition columns). Turning a truncated listing into
     * the query's own file set is split discovery's job
     * ({@code FileSplitProvider#overTheQuerysFileSet}), and everything resolution derived per file from the bounded
     * listing — partition values, per-file read schemas — moves with the file set when it does
     * ({@code SplitDiscoveryContext#withScanFileSet}).
     * <p>
     * One invariant is absolute, and nothing downstream catches its breach: a truncated list must never be served
     * to a query that asked to list further, which would read a fraction of the dataset while believing it read all
     * of it. The shared listing cache keeps it by address rather than by abstention — the extent asked for is part
     * of the cache key ({@code GlobExpander#listingCacheDiscriminator}), so a prefix and the whole pattern are two
     * entries and a query can only be served the answer to its own question. What is left for the cache to refuse
     * is a listing that truncated with no bound asked for. No path produces one: that needs Integer.MAX_VALUE keys,
     * and the object-count cap throws instead. A guard for a future caller. A new call site asking for a bound
     * inherits the key discipline but must still decide for itself whether a prefix answers its question.
     * A correctness invariant, not an optimisation.
     */
    default boolean isTruncated() {
        return false;
    }

    /**
     * Whether this listing is a one-file schema-inference anchor: partition hints proved no folder matches, but
     * the resolver still needs a file to infer schema. The leftover file is not the dataset; stats over it are
     * partial, compaction is refused, and it must not be confused with a genuine one-file glob. Split discovery
     * still applies the query's partition filter; a certified miss scans nothing.
     * <p>
     * Under {@code union_by_name} and {@code strict} the declared columns are this leftover file's, not the
     * union (or cross-file check) across the glob. Rows are empty either way; {@code LIMIT 0} / {@code columns()}
     * report the leftover schema. That is the accepted trade-off against re-listing the glob unfiltered.
     */
    default boolean isInferenceAnchor() {
        return false;
    }

    /**
     * Heap one listed entry occupies: the path String, an Instant and a long. Shared so the walk that reserves for
     * an entry, the list that reports what it holds, and the resolution that tops that up cannot drift apart.
     */
    long LISTING_BYTES_PER_ENTRY = 700L;

    /**
     * Heap reserved while planning this listing. {@link #estimatedBytes()} stays the listing-cache weight
     * (paths / sizes / mtimes) and does not include partition value arrays. When
     * {@link #partitionMetadata()} is present and non-empty, this adds {@link PartitionMetadata#planningBytes()}
     * so planning can charge columnar (and optionally directory-shared) partition values before the schema
     * map is built. Not a measured deep size of interned value objects.
     */
    default long planningBytes() {
        PartitionMetadata metadata = partitionMetadata();
        if (metadata == null || metadata.isEmpty()) {
            return estimatedBytes();
        }
        return estimatedBytes() + metadata.planningBytes();
    }

    /**
     * The 128-bit fingerprint identifying the resolved file SET: a commutative fold over every file's
     * {@code (path, mtime, size)} plus the file count, computed once when the listing is built. The same
     * set listed in any order yields the same fingerprint; any file added, removed, or modified (mtime
     * or size) yields a different one. This makes the fingerprint a content-addressed cache key for
     * dataset-level derived state (e.g. the warm COUNT(*) aggregate): keys derived from it are
     * correct-or-miss by construction, with no separate invalidation protocol — and they survive listing
     * refreshes (the listing TTL, five minutes by default) as long as the underlying files are unchanged,
     * because the fingerprint derives from listing CONTENT, not listing object identity.
     * <p>
     * {@code null} for the sentinels and for implementations that do not compute one.
     */
    @Nullable
    default FileSetFingerprint fileSetFingerprint() {
        return null;
    }

    /**
     * Notices raised while this listing was built: reserved partition-name renames, and {@code file_exclusions} drops from
     * a glob segment that listed nothing (a comma-separated resource gathers every segment's notices). Empty when neither
     * happened. Nothing is emitted from here; cached listings carry these so a cache hit hands the resolver the same
     * notices as a cold expand.
     */
    default List<String> listingWarnings() {
        return List.of();
    }

    default long listingWarningBytes() {
        List<String> warnings = listingWarnings();
        long bytes = 0;
        for (int i = 0; i < warnings.size(); i++) {
            bytes += HeapEstimates.stringBytes(warnings.get(i));
        }
        return bytes;
    }

    /**
     * Query-local provenance certifying the canonical {@code ListingExtents.UNBOUNDED} cache key and the
     * pre-probe invalidation generation under which this listing was computed.
     */
    record CanonicalListingProvenance(ListingCacheKey canonicalKey, long generation) {
        public CanonicalListingProvenance {
            Objects.requireNonNull(canonicalKey, "canonicalKey");
            if (generation < 0L) {
                throw new IllegalArgumentException("generation must be >= 0, got " + generation);
            }
        }
    }

    /**
     * Returns query-local {@link CanonicalListingProvenance} when a bounded async Phase-1 load certified
     * this listing against the canonical {@code ListingExtents.UNBOUNDED} key and pre-probe generation,
     * or {@code null} otherwise. Newly constructed, filtered, or pruned lists inherit {@code null} so
     * subsets never claim parent provenance. SPI implementations must not override this method; only
     * {@link #withCanonicalListingProvenance} may attach provenance.
     */
    @Nullable
    default CanonicalListingProvenance canonicalListingProvenance() {
        return null;
    }

    /**
     * Attaches query-local {@link CanonicalListingProvenance} to {@code listing}. Returns {@code listing}
     * unchanged when it is unresolved or empty (preserving {@link #UNRESOLVED} and {@link #EMPTY}
     * sentinel identity), and unwraps an existing provenance wrapper before rewrapping.
     */
    static FileList withCanonicalListingProvenance(FileList listing, CanonicalListingProvenance provenance) {
        Objects.requireNonNull(listing, "listing");
        Objects.requireNonNull(provenance, "provenance");
        if (listing.isResolved() == false || listing.isEmpty()) {
            return listing;
        }
        FileList base = listing instanceof CanonicalProvenanceFileList wrapped ? wrapped.delegate() : listing;
        return new CanonicalProvenanceFileList(base, provenance);
    }
}
