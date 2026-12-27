/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.ThrottledIterator;
import org.elasticsearch.compute.operator.SuppressedFailures;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.AutoPartitionDetector;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.ExternalIoExecutors;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.HivePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.PartitionConfig;
import org.elasticsearch.xpack.esql.datasources.PartitionDetector;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.Operator;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.PartitionValueMatcher;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector.TemplateSegment;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector.WalkLayout;
import org.elasticsearch.xpack.esql.datasources.cache.CacheInsertionObserver;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.Utf8KeyOrder;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Expands glob patterns and comma-separated path lists into resolved {@link FileList} instances.
 * Delegates to {@link StorageProvider#listObjects} for directory listing and uses {@link GlobMatcher}
 * for filtering results against the glob pattern.
 * Supports partition-aware glob rewriting when filter hints are provided.
 */
public final class GlobExpander {

    /** Entries reserved per breaker call. One provider page, so a walk reserves about as often as it lists. */
    private static final int LISTING_RESERVE_BATCH = 1000;

    /**
     * Ceiling on {@code listChildren} while building prefix fan-out slots. Independent of the walk's
     * {@code esql.external.max_directory_listings}: fan-out tunnels a few identity folders until a
     * branch, and 512 is enough. Sharing the walk ceiling of 3000 would start more parallel prefix
     * drains without a measured need.
     */
    static final int FAN_OUT_SLOT_BUDGET = 512;

    private static final Logger logger = LogManager.getLogger(GlobExpander.class);

    private GlobExpander() {}

    /**
     * A single listing unit for the prefix fan-out. A {@link File} slot holds one object found during the
     * {@link StorageProvider#listChildren} descent; it is processed inline with no I/O. A {@link Folder} slot
     * holds a directory prefix whose contents are drained via {@link StorageProvider#listObjects} on an executor
     * thread. A {@link Range} slot holds a half-open UTF-8 key range drained via
     * {@link StorageProvider#listObjectsRangePage} on the async rail only.
     */
    public sealed interface Slot permits Slot.File, Slot.Folder, Slot.Range {
        /** A single file entry found during the {@code listChildren} descent — no further I/O needed. */
        record File(StorageEntry entry) implements Slot {}

        /**
         * A directory prefix whose contents are fetched via {@code listObjects} on the fan-out executor,
         * narrowed by {@code namePrefix} for the immediate segment under {@code prefix} (empty when wide).
         */
        record Folder(StoragePath prefix, String namePrefix) implements Slot {}

        /**
         * A half-open UTF-8 byte-order key range {@code (startAfter, endInclusive]} under {@code prefix}
         * and {@code namePrefix}. A {@code null} {@code endInclusive} denotes the unbounded upper tail.
         */
        record Range(StoragePath prefix, String namePrefix, String startAfter, @Nullable String endInclusive) implements Slot {}
    }

    /**
     * Accumulated result from processing one {@link Slot}: matched entries, the stashed anchor for
     * all-rejected {@code _file.*} runs, and exclusion telemetry. Merge in slot order to reproduce the
     * flat listing's key order for providers where {@link StorageProvider#listsInKeyOrder()} is true.
     */
    private record SlotResult(
        List<StorageEntry> matched,
        @Nullable StorageEntry fileHintAnchor,
        int excludedCount,
        int globKeptCount,
        @Nullable String excludedExample,
        @Nullable String excludedExampleEntry
    ) {
        static SlotResult empty() {
            return new SlotResult(new ArrayList<>(), null, 0, 0, null, null);
        }

        /** Concatenates {@code this} and {@code other} in order, keeping the first anchor/example from either. */
        SlotResult merge(SlotResult other) {
            List<StorageEntry> merged = new ArrayList<>(matched.size() + other.matched.size());
            merged.addAll(matched);
            merged.addAll(other.matched);
            return new SlotResult(
                merged,
                fileHintAnchor != null ? fileHintAnchor : other.fileHintAnchor,
                excludedCount + other.excludedCount,
                globKeptCount + other.globKeptCount,
                excludedExample != null ? excludedExample : other.excludedExample,
                excludedExampleEntry != null ? excludedExampleEntry : other.excludedExampleEntry
            );
        }
    }

    /** Creates a file list from raw entries. Primarily for tests. */
    public static FileList fileListOf(List<StorageEntry> entries, String pattern) {
        return new GenericFileList(entries, pattern);
    }

    /** Creates a file list from raw entries with partition metadata. Primarily for tests. */
    public static FileList fileListOf(List<StorageEntry> entries, String pattern, @Nullable PartitionMetadata partitionMetadata) {
        return new GenericFileList(entries, pattern, partitionMetadata);
    }

    /**
     * Creates a file list from raw entries and runs {@link #detectPartitions} over them, the same
     * detection the listing rail applies to a hint-collapsed concrete path. Detector notices ride
     * {@link FileList#listingWarnings()}. {@link PartitionConfig.Strategy#NONE} and an empty detect
     * leave metadata null. The list stays resolved; an empty {@code entries} is still not the
     * {@link FileList#UNRESOLVED} sentinel. {@code partitionConfig} is required.
     */
    public static FileList detectedFileListOf(List<StorageEntry> entries, String pattern, PartitionConfig partitionConfig) {
        Check.notNull(partitionConfig, "partitionConfig cannot be null");
        List<String> notices = new ArrayList<>();
        PartitionMetadata metadata = detectPartitions(entries, partitionConfig, notices::add);
        return new GenericFileList(entries, pattern, metadata, notices);
    }

    /**
     * A file list that is a prefix of what the pattern matches, as a bounded listing produces. For tests that need
     * the shape a schema-only listing has: {@link FileList#isTruncated()} is what tells a reader of such a list
     * that it is not the dataset.
     */
    public static FileList truncatedFileListOf(List<StorageEntry> entries, String pattern) {
        return truncatedFileListOf(entries, pattern, null);
    }

    /**
     * A truncated listing that still carries partition columns (and, until construction strips
     * per-file evidence, values). Paged discovery uses this so {@code warnIfPartitionValuesDoNotFit}
     * sees the resolver schema instead of treating a page as "listing agrees with none".
     */
    public static FileList truncatedFileListOf(List<StorageEntry> entries, String pattern, @Nullable PartitionMetadata partitionMetadata) {
        return new GenericFileList(entries, pattern, partitionMetadata, List.of(), true);
    }

    /**
     * A truncated listing whose partition schema is detected over {@code entries} under {@code config},
     * matching what a cold bounded listing produces when slicing a cached unbounded listing to a smaller bound.
     */
    public static FileList truncatedDetectedFileListOf(List<StorageEntry> entries, String pattern, @Nullable Map<String, Object> config) {
        List<String> notices = new ArrayList<>();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config == null ? Map.of() : config);
        PartitionMetadata metadata = detectPartitions(entries, partitionConfig, notices::add);
        return new GenericFileList(entries, pattern, metadata, notices, true);
    }

    /**
     * One LIST page as a {@link FileList}. Partition columns and types come from the resolver
     * {@code schema}; per-file values are reparsed from each path with the same parser
     * {@link #detectPartitions} uses. The page does not re-detect the schema.
     */
    public static FileList pageFileListOf(
        List<StorageEntry> entries,
        String pattern,
        @Nullable PartitionMetadata schema,
        @Nullable PartitionConfig partitionConfig,
        boolean truncated
    ) {
        FileList names = truncated ? truncatedFileListOf(entries, pattern) : fileListOf(entries, pattern);
        // An empty page must not inherit the resolver sample's fileCount: valuedOver returns
        // that sample unchanged, and GenericFileList then fails coversFileCount. The fit
        // warning also treats missing metadata as "listing agrees with none".
        if (schema == null || schema.isEmpty() || entries.isEmpty()) {
            return names;
        }
        PartitionMetadata values = schema.valuedOver(names, partitionConfig);
        return truncated ? truncatedFileListOf(entries, pattern, values) : fileListOf(entries, pattern, values);
    }

    /** The per-entry filters of a {@link ListingDrain}, also used alone by {@link #observeFirstKept}. */
    record EntryFilter(
        String prefixStr,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        PartitionValueFilter valueFilter,
        FileMetadataFilter fileHints,
        FolderPostFilter postFilter
    ) {
        /** The path the filters see, or {@code null} for a directory placeholder or a key the glob does not match. */
        @Nullable
        String globMatch(StorageEntry entry) {
            String entryPath = entry.path().toString();
            String relativePath = entryPath.startsWith(prefixStr) ? entryPath.substring(prefixStr.length()) : entry.path().objectName();
            return relativePath.isEmpty() || relativePath.endsWith("/") || matcher.matches(relativePath) == false ? null : relativePath;
        }

        /** Whether {@link ListingDrain#accept} would count {@code entry} in its kept files; retains and charges nothing. */
        boolean keeps(StorageEntry entry) {
            String relativePath = globMatch(entry);
            return relativePath != null
                && nameFilter.excludedBy(relativePath) == null
                && valueFilter.excludes(entry) == false
                && (fileHints.isEmpty() || fileHints.matches(entry))
                && postFilter.dropsAlone(entry) == false;
        }
    }

    /**
     * Per-entry drain used by the eager iterator and by one-page listing. Placeholder skip, glob match,
     * name filter, value filter, {@code postFilter.dropsAlone}, reservation, and caps live here so the
     * two paths cannot disagree. The file-set bound stays with the caller, checked before {@code hasNext()}.
     */
    static final class ListingDrain {
        private final EntryFilter filter;
        private final PlanningMemory memory;
        private final BooleanSupplier cancelled;
        private final int maxListedObjects;
        private final int maxDiscoveredFiles;
        /** Prior files that still count toward {@code max_discovered_files}: cumulative kept, or resident unclaimed. */
        private final int capPrior;
        private final boolean midStream;
        @Nullable
        private final WalkDiagnostics walkDiagnostics;
        @Nullable
        private final AtomicInteger sharedListedCount;
        @Nullable
        private final List<StorageEntry> walkValidationEntries;

        final List<StorageEntry> matched = new ArrayList<>();
        final List<StorageEntry> valueExcluded = new ArrayList<>();
        final BitSet valueExcludedAt = new BitSet();
        int postFilterDropped;
        int listed;
        int keptPrior;
        int reserved;
        int excludedCount;
        int globKeptCount;
        @Nullable
        String excludedExample;
        @Nullable
        String excludedExampleEntry;
        @Nullable
        StorageEntry fileHintAnchor;

        ListingDrain(
            String prefixStr,
            GlobMatcher matcher,
            ExclusionConfig.NameFilter nameFilter,
            PartitionValueFilter valueFilter,
            FileMetadataFilter fileHints,
            FolderPostFilter postFilter,
            PlanningMemory memory,
            BooleanSupplier cancelled,
            int maxListedObjects,
            int maxDiscoveredFiles,
            @Nullable WalkDiagnostics walkDiagnostics,
            int listedSoFar,
            int keptSoFar,
            int discoveredCapPrior
        ) {
            this(
                prefixStr,
                matcher,
                nameFilter,
                valueFilter,
                fileHints,
                postFilter,
                memory,
                cancelled,
                maxListedObjects,
                maxDiscoveredFiles,
                walkDiagnostics,
                listedSoFar,
                keptSoFar,
                discoveredCapPrior,
                null
            );
        }

        ListingDrain(
            String prefixStr,
            GlobMatcher matcher,
            ExclusionConfig.NameFilter nameFilter,
            PartitionValueFilter valueFilter,
            FileMetadataFilter fileHints,
            FolderPostFilter postFilter,
            PlanningMemory memory,
            BooleanSupplier cancelled,
            int maxListedObjects,
            int maxDiscoveredFiles,
            @Nullable WalkDiagnostics walkDiagnostics,
            int listedSoFar,
            int keptSoFar,
            int discoveredCapPrior,
            @Nullable AtomicInteger sharedListedCount
        ) {
            this(
                prefixStr,
                matcher,
                nameFilter,
                valueFilter,
                fileHints,
                postFilter,
                memory,
                cancelled,
                maxListedObjects,
                maxDiscoveredFiles,
                walkDiagnostics,
                listedSoFar,
                keptSoFar,
                discoveredCapPrior,
                sharedListedCount,
                null
            );
        }

        ListingDrain(
            String prefixStr,
            GlobMatcher matcher,
            ExclusionConfig.NameFilter nameFilter,
            PartitionValueFilter valueFilter,
            FileMetadataFilter fileHints,
            FolderPostFilter postFilter,
            PlanningMemory memory,
            BooleanSupplier cancelled,
            int maxListedObjects,
            int maxDiscoveredFiles,
            @Nullable WalkDiagnostics walkDiagnostics,
            int listedSoFar,
            int keptSoFar,
            int discoveredCapPrior,
            @Nullable AtomicInteger sharedListedCount,
            @Nullable List<StorageEntry> walkValidationEntries
        ) {
            this.filter = new EntryFilter(prefixStr, matcher, nameFilter, valueFilter, fileHints, postFilter);
            this.memory = memory;
            this.cancelled = cancelled;
            this.maxListedObjects = maxListedObjects;
            this.maxDiscoveredFiles = maxDiscoveredFiles;
            this.capPrior = discoveredCapPrior;
            this.midStream = listedSoFar > 0;
            this.walkDiagnostics = walkDiagnostics;
            this.sharedListedCount = sharedListedCount;
            this.walkValidationEntries = walkValidationEntries;
            this.listed = listedSoFar;
            this.keptPrior = keptSoFar;
        }

        int keptFiles() {
            return keptPrior + matched.size() - postFilterDropped;
        }

        int discoveredForCap() {
            return capPrior + matched.size() - postFilterDropped;
        }

        /** Keep the decision in sync with {@link EntryFilter#keeps}, which restates it without the bookkeeping. */
        void accept(StorageEntry entry) {
            listed++;
            int countForLimit = sharedListedCount != null ? sharedListedCount.incrementAndGet() : listed;
            checkListedObjectsLimit(countForLimit, maxListedObjects, walkDiagnostics, midStream);
            String relativePath = filter.globMatch(entry);
            if (relativePath == null) {
                return;
            }
            String excludedBy = filter.nameFilter().excludedBy(relativePath);
            if (excludedBy != null) {
                excludedCount++;
                if (excludedExample == null) {
                    excludedExample = relativePath;
                    excludedExampleEntry = excludedBy;
                }
                return;
            }
            reserved = reserveRetained(memory, matched.size() + valueExcluded.size(), reserved, false);
            throwIfCancelled(cancelled);
            if (filter.valueFilter().excludes(entry)) {
                if (walkValidationEntries != null && (filter.fileHints().isEmpty() || filter.fileHints().matches(entry))) {
                    walkValidationEntries.add(entry);
                }
                valueExcludedAt.set(matched.size() + valueExcluded.size());
                valueExcluded.add(entry);
                return;
            }
            globKeptCount++;
            if (filter.fileHints().isEmpty() || filter.fileHints().matches(entry)) {
                if (walkValidationEntries != null) {
                    walkValidationEntries.add(entry);
                }
                matched.add(entry);
                if (filter.postFilter().dropsAlone(entry)) {
                    postFilterDropped++;
                } else {
                    checkDiscoveredFilesLimit(discoveredForCap(), maxDiscoveredFiles, walkDiagnostics, midStream);
                }
            } else if (fileHintAnchor == null) {
                fileHintAnchor = entry;
            }
        }
    }

    /**
     * Files one LIST page keeps, plus the counters a later page resumes from. Not a cacheable listing.
     */
    public record FilteredListing(List<StorageEntry> kept, int listed, int keptCount, @Nullable String nextToken, List<String> warnings) {
        public FilteredListing {
            kept = List.copyOf(kept);
            warnings = warnings == null ? List.of() : List.copyOf(warnings);
        }
    }

    /**
     * Applies the eager drain's per-entry filters to one {@link StorageProvider.ListingPage}.
     * {@code listedSoFar} is cumulative for {@code max_listed_objects}. {@code keptSoFar} is the
     * resume counter. {@code discoveredCapPrior} is what {@code max_discovered_files} already
     * counts: cumulative kept on eager/LIMIT paging, resident unclaimed under streamed reducers.
     */
    public static FilteredListing filterListingPage(
        StorageProvider.ListingPage page,
        StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxListedObjects,
        int maxDiscoveredFiles,
        long listedSoFar,
        long keptSoFar,
        int discoveredCapPrior
    ) {
        return filterListingEntries(
            page.entries(),
            page.nextToken(),
            prefix,
            glob,
            hints,
            partitionConfig,
            nameFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            listedSoFar,
            keptSoFar,
            discoveredCapPrior,
            null
        );
    }

    /**
     * Same per-entry filter as {@link #filterListingPage}, over raw entries with an optional shared
     * {@code max_listed_objects} counter across concurrent fan-out slots. When
     * {@code sharedListedCount} is non-null, callers must count {@link Slot.File} entries in
     * {@code sharedListedCount} via {@link #buildFanOutSlots} rather than passing {@code skipCounting}
     * — {@link Slot.File} batches pass {@code null} here because {@code buildSlots} already counted them.
     */
    public static FilteredListing filterListingEntries(
        List<StorageEntry> entries,
        @Nullable String nextToken,
        StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxListedObjects,
        int maxDiscoveredFiles,
        long listedSoFar,
        long keptSoFar,
        int discoveredCapPrior,
        @Nullable AtomicInteger sharedListedCount
    ) {
        return filterListingEntries(
            entries,
            nextToken,
            prefix,
            glob,
            hints,
            partitionConfig,
            nameFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            listedSoFar,
            keptSoFar,
            discoveredCapPrior,
            sharedListedCount,
            null
        );
    }

    /** Result of filtering one post-walk survivor page, including pre-filter entries for partition validation. */
    public record WalkFilterResult(FilteredListing filtered, List<StorageEntry> validationEntries) {}

    /**
     * Same as {@link #filterListingEntries(List, String, StoragePath, String, List, PartitionConfig,
     * ExclusionConfig.NameFilter, PlanningMemory, BooleanSupplier, int, int, long, long, int, AtomicInteger)}
     * with an optional {@link FolderRangePredicate} applied to each page entry (used by post-walk survivor
     * paging so boundary ranges match the eager walk).
     */
    public static FilteredListing filterListingEntries(
        List<StorageEntry> entries,
        @Nullable String nextToken,
        StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxListedObjects,
        int maxDiscoveredFiles,
        long listedSoFar,
        long keptSoFar,
        int discoveredCapPrior,
        @Nullable AtomicInteger sharedListedCount,
        @Nullable FolderRangePredicate folderRange
    ) {
        return filterListingEntriesImpl(
            entries,
            nextToken,
            prefix,
            glob,
            hints,
            partitionConfig,
            nameFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            listedSoFar,
            keptSoFar,
            discoveredCapPrior,
            sharedListedCount,
            folderRange,
            null
        );
    }

    /**
     * Filters one post-walk survivor page. When {@code collectValidation} is {@code true}, retains every
     * glob-matching, name-filter-kept entry before value-hint, file-metadata, or folder post-filters drop
     * anything, so {@link #validateWalkPage} cannot miss drift hidden behind an excluded entry.
     */
    public static WalkFilterResult filterListingEntriesForWalk(
        List<StorageEntry> entries,
        @Nullable String nextToken,
        StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxListedObjects,
        int maxDiscoveredFiles,
        long listedSoFar,
        long keptSoFar,
        int discoveredCapPrior,
        @Nullable AtomicInteger sharedListedCount,
        @Nullable FolderRangePredicate folderRange,
        boolean collectValidation
    ) {
        return filterListingEntriesForWalk(
            entries,
            nextToken,
            prefix,
            glob,
            hints,
            partitionConfig,
            nameFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            listedSoFar,
            keptSoFar,
            discoveredCapPrior,
            sharedListedCount,
            folderRange,
            collectValidation,
            Map.of()
        );
    }

    public static WalkFilterResult filterListingEntriesForWalk(
        List<StorageEntry> entries,
        @Nullable String nextToken,
        StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxListedObjects,
        int maxDiscoveredFiles,
        long listedSoFar,
        long keptSoFar,
        int discoveredCapPrior,
        @Nullable AtomicInteger sharedListedCount,
        @Nullable FolderRangePredicate folderRange,
        boolean collectValidation,
        Map<String, DataType> walkColumnFullTypes
    ) {
        List<StorageEntry> validationEntries = collectValidation ? new ArrayList<>() : null;
        FilteredListing filtered = filterListingEntriesImpl(
            entries,
            nextToken,
            prefix,
            glob,
            hints,
            partitionConfig,
            nameFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            listedSoFar,
            keptSoFar,
            discoveredCapPrior,
            sharedListedCount,
            folderRange,
            validationEntries,
            walkColumnFullTypes
        );
        return new WalkFilterResult(filtered, validationEntries != null ? validationEntries : List.of());
    }

    private static FilteredListing filterListingEntriesImpl(
        List<StorageEntry> entries,
        @Nullable String nextToken,
        StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxListedObjects,
        int maxDiscoveredFiles,
        long listedSoFar,
        long keptSoFar,
        int discoveredCapPrior,
        @Nullable AtomicInteger sharedListedCount,
        @Nullable FolderRangePredicate folderRange,
        @Nullable List<StorageEntry> walkValidationEntries
    ) {
        return filterListingEntriesImpl(
            entries,
            nextToken,
            prefix,
            glob,
            hints,
            partitionConfig,
            nameFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            listedSoFar,
            keptSoFar,
            discoveredCapPrior,
            sharedListedCount,
            folderRange,
            walkValidationEntries,
            Map.of()
        );
    }

    private static FilteredListing filterListingEntriesImpl(
        List<StorageEntry> entries,
        @Nullable String nextToken,
        StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxListedObjects,
        int maxDiscoveredFiles,
        long listedSoFar,
        long keptSoFar,
        int discoveredCapPrior,
        @Nullable AtomicInteger sharedListedCount,
        @Nullable FolderRangePredicate folderRange,
        @Nullable List<StorageEntry> walkValidationEntries,
        Map<String, DataType> walkColumnFullTypes
    ) {
        // Keep partitionConfig untouched so folderPostFilterHints retains user-declared/identityBind safeguards;
        // pass merged walk+declared types only to value/post-filter evaluation.
        Map<String, DataType> filterTypes = walkColumnFullTypes.isEmpty()
            ? partitionConfig.declaredTypes()
            : mergeDeclaredOverWalkTypes(partitionConfig.declaredTypes(), walkColumnFullTypes);
        FolderPostFilter postFilter = FolderPostFilter.forGlob(glob, hints, partitionConfig, filterTypes);
        ListingDrain drain = new ListingDrain(
            prefix.toString(),
            new GlobMatcher(glob),
            nameFilter,
            PartitionValueFilter.forGlob(glob, hints, partitionConfig, folderRange, filterTypes),
            FileMetadataFilter.resolve(hints),
            postFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            null,
            Math.toIntExact(listedSoFar),
            Math.toIntExact(keptSoFar),
            discoveredCapPrior,
            sharedListedCount,
            walkValidationEntries
        );
        for (StorageEntry entry : entries) {
            drain.accept(entry);
        }
        reserveRetained(memory, drain.matched.size() + drain.valueExcluded.size(), drain.reserved, true);
        List<StorageEntry> kept = new ArrayList<>();
        for (StorageEntry entry : drain.matched) {
            if (postFilter.dropsAlone(entry) == false) {
                kept.add(entry);
            }
        }
        int reportedListed = sharedListedCount != null ? sharedListedCount.get() : drain.listed;
        return new FilteredListing(kept, reportedListed, drain.keptFiles(), nextToken, List.of());
    }

    public record WalkSurvivors(
        List<StoragePath> survivingDirs,
        Set<String> prunedColumns,
        Map<String, DataType> columnFullTypes,
        List<StoragePath> prunedDirs,
        int probedDirIndex,
        @Nullable StorageProvider.ListingPage probedPage,
        @Nullable Releasable probedReservation,
        int secondProbedDirIndex,
        @Nullable StorageProvider.ListingPage secondProbedPage,
        @Nullable Releasable secondProbedReservation,
        int listedObjects,
        @Nullable WalkLayout templateLayout,
        boolean flattenFallback
    ) implements Releasable {
        private static final WalkSurvivors FLATTEN_FALLBACK = new WalkSurvivors(
            List.of(),
            Set.of(),
            Map.of(),
            List.of(),
            -1,
            null,
            null,
            -1,
            null,
            null,
            0,
            null,
            true
        );

        /** Signals that the walk decided flattening is cheaper than finishing, so callers should list flat directly. */
        public static WalkSurvivors flatten() {
            return FLATTEN_FALLBACK;
        }

        /** Captures a completed or declined walk outcome so callers can finish eager fallback without re-walking. */
        public static final class WalkFallback {
            private final AtomicReference<WalkDiagnostics> diagnostics = new AtomicReference<>();
            private final AtomicReference<PartitionPruningWalk.WalkResult> completed = new AtomicReference<>();

            public boolean isComputed() {
                WalkDiagnostics diag = diagnostics.get();
                return completed.get() != null
                    || (diag != null
                        && diag.stopReason() != null
                        && diag.stopReason() != WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED);
            }

            @Nullable
            WalkDiagnostics diagnostics() {
                return diagnostics.get();
            }

            @Nullable
            PartitionPruningWalk.WalkResult completed() {
                return completed.get();
            }
        }

        @Override
        public void close() {
            Releasables.close(probedReservation, secondProbedReservation);
        }
    }

    /**
     * Walks the tree under {@code prefix} and stops after the finish cost check without draining surviving
     * directories. Returns {@link WalkSurvivors#flatten()} when the finish cost check chooses flattening
     * over finishing, or {@code null} when the walk withdraws, finds no surviving directories, collects files
     * directly at walked levels, or encounters a store without {@code listObjectsPage}.
     */
    @Nullable
    public static WalkSurvivors discoverSurvivors(
        StorageProvider provider,
        StoragePath prefix,
        String glob,
        ExclusionConfig.NameFilter nameFilter,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange,
        int maxListedObjects,
        int maxDiscoveredFiles,
        BooleanSupplier cancelled,
        PlanningMemory probeMemory,
        boolean allowSecondProbe
    ) throws IOException {
        return discoverSurvivors(
            provider,
            prefix,
            glob,
            nameFilter,
            hints,
            partitionConfig,
            folderRange,
            maxListedObjects,
            maxDiscoveredFiles,
            cancelled,
            probeMemory,
            allowSecondProbe,
            null
        );
    }

    @Nullable
    public static WalkSurvivors discoverSurvivors(
        StorageProvider provider,
        StoragePath prefix,
        String glob,
        ExclusionConfig.NameFilter nameFilter,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange,
        int maxListedObjects,
        int maxDiscoveredFiles,
        BooleanSupplier cancelled,
        PlanningMemory probeMemory,
        boolean allowSecondProbe,
        @Nullable WalkSurvivors.WalkFallback fallbackOut
    ) throws IOException {
        return discoverSurvivors(
            provider,
            prefix,
            glob,
            nameFilter,
            hints,
            partitionConfig,
            folderRange,
            maxListedObjects,
            maxDiscoveredFiles,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            cancelled,
            probeMemory,
            allowSecondProbe,
            fallbackOut
        );
    }

    @Nullable
    public static WalkSurvivors discoverSurvivors(
        StorageProvider provider,
        StoragePath prefix,
        String glob,
        ExclusionConfig.NameFilter nameFilter,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange,
        int maxListedObjects,
        int maxDiscoveredFiles,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        PlanningMemory probeMemory,
        boolean allowSecondProbe,
        @Nullable WalkSurvivors.WalkFallback fallbackOut
    ) throws IOException {
        return PartitionPruningWalk.discoverSurvivors(
            provider,
            prefix,
            new GlobMatcher(glob),
            nameFilter,
            partitionPruningHints(hints),
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeepPredicate(hints),
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            walkPathTemplate(partitionConfig),
            partitionConfig.declaredTypes(),
            Integer.MAX_VALUE,
            fallbackOut != null ? fallbackOut.diagnostics : null,
            fallbackOut != null ? fallbackOut.completed : null,
            probeMemory,
            allowSecondProbe
        );
    }

    /**
     * Async counterpart of {@link #discoverSurvivors}. Runs BFS levels and retroactive peeks concurrently on
     * {@code executor}, then runs the bounded finish probe on the executor thread without draining surviving
     * directories.
     */
    public static void discoverSurvivorsAsync(
        StorageProvider provider,
        StoragePath prefix,
        String glob,
        ExclusionConfig.NameFilter nameFilter,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange,
        int maxListedObjects,
        int maxDiscoveredFiles,
        BooleanSupplier cancelled,
        PlanningMemory probeMemory,
        boolean allowSecondProbe,
        int concurrency,
        Executor executor,
        ActionListener<WalkSurvivors> listener
    ) {
        discoverSurvivorsAsync(
            provider,
            prefix,
            glob,
            nameFilter,
            hints,
            partitionConfig,
            folderRange,
            maxListedObjects,
            maxDiscoveredFiles,
            cancelled,
            probeMemory,
            allowSecondProbe,
            concurrency,
            executor,
            null,
            listener
        );
    }

    public static void discoverSurvivorsAsync(
        StorageProvider provider,
        StoragePath prefix,
        String glob,
        ExclusionConfig.NameFilter nameFilter,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange,
        int maxListedObjects,
        int maxDiscoveredFiles,
        BooleanSupplier cancelled,
        PlanningMemory probeMemory,
        boolean allowSecondProbe,
        int concurrency,
        Executor executor,
        @Nullable WalkSurvivors.WalkFallback fallbackOut,
        ActionListener<WalkSurvivors> listener
    ) {
        discoverSurvivorsAsync(
            provider,
            prefix,
            glob,
            nameFilter,
            hints,
            partitionConfig,
            folderRange,
            maxListedObjects,
            maxDiscoveredFiles,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            cancelled,
            probeMemory,
            allowSecondProbe,
            concurrency,
            executor,
            fallbackOut,
            listener
        );
    }

    public static void discoverSurvivorsAsync(
        StorageProvider provider,
        StoragePath prefix,
        String glob,
        ExclusionConfig.NameFilter nameFilter,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange,
        int maxListedObjects,
        int maxDiscoveredFiles,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        PlanningMemory probeMemory,
        boolean allowSecondProbe,
        int concurrency,
        Executor executor,
        @Nullable WalkSurvivors.WalkFallback fallbackOut,
        ActionListener<WalkSurvivors> listener
    ) {
        PartitionPruningWalk.discoverSurvivorsAsync(
            provider,
            prefix,
            new GlobMatcher(glob),
            nameFilter,
            partitionPruningHints(hints),
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeepPredicate(hints),
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            concurrency,
            executor,
            listener,
            walkPathTemplate(partitionConfig),
            partitionConfig.declaredTypes(),
            Integer.MAX_VALUE,
            fallbackOut != null ? fallbackOut.diagnostics : null,
            fallbackOut != null ? fallbackOut.completed : null,
            probeMemory,
            allowSecondProbe
        );
    }

    /**
     * Wraps {@code provider} so that the first file a flat drain of {@code path} keeps is handed to {@code onFirstKept}
     * as soon as it is listed, before the listing completes: a caller can start work on the file the listing will most
     * likely put first (e.g. a schema anchor) while the rest of the listing runs. Only the first prefix LIST is watched,
     * and only up to its first kept file. It mirrors {@link #doExpandGlob}'s filters, so the guess is the listing's
     * first file unless {@link #finishListing} reorders (put-back, closed range, typed post-filter) or the order is not
     * the provider's: callers must still check the guess against the listing. Shapes listed other than by one prefix
     * LIST (comma lists, walks, fan-outs, key probes) return {@code provider} itself.
     */
    public static StorageProvider observeFirstKept(
        StorageProvider provider,
        String path,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        @Nullable FolderRangePredicate folderRange,
        Consumer<StorageEntry> onFirstKept
    ) {
        String pattern = normalizeFolders(path, config);
        if (isTopLevelCommaList(pattern)) {
            return provider;
        }
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        pattern = nameFilter.hasFormatFilter() ? normalizeFolderResources(pattern) : pattern;
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        StoragePath storagePath = StoragePath.of(effectivePattern(pattern, hints, partitionConfig));
        if (storagePath.isPattern() == false) {
            return provider;
        }
        StoragePath prefix = storagePath.patternPrefix();
        String glob = storagePath.globPart();
        if (wouldWalkOrFanOut(prefix, glob, hints, partitionConfig, folderRange)) {
            return provider;
        }
        EntryFilter probe = new EntryFilter(
            prefix.toString(),
            new GlobMatcher(glob),
            nameFilter,
            PartitionValueFilter.forGlob(glob, hints, partitionConfig, folderRange),
            FileMetadataFilter.resolve(hints),
            FolderPostFilter.forGlob(glob, hints, partitionConfig)
        );
        return new FirstKeptObserver(provider, prefix, probe, onFirstKept);
    }

    /** Feeds the first listing of {@code prefix} to {@code probe} until it keeps a file; does not own {@code inner}. */
    private static final class FirstKeptObserver extends DelegatingStorageProvider {
        private final StorageProvider inner;
        private final StoragePath prefix;
        private final EntryFilter probe;
        private final Consumer<StorageEntry> onFirstKept;
        private final AtomicBoolean armed = new AtomicBoolean(true);

        FirstKeptObserver(StorageProvider inner, StoragePath prefix, EntryFilter probe, Consumer<StorageEntry> onFirstKept) {
            this.inner = inner;
            this.prefix = prefix;
            this.probe = probe;
            this.onFirstKept = onFirstKept;
        }

        @Override
        protected StorageProvider delegate() {
            return inner;
        }

        @Override
        public StorageIterator listObjects(StoragePath dir, boolean recursive) throws IOException {
            return observe(dir, inner.listObjects(dir, recursive));
        }

        @Override
        public StorageIterator listObjects(StoragePath dir, String namePrefix, boolean recursive) throws IOException {
            return observe(dir, inner.listObjects(dir, namePrefix, recursive));
        }

        /**
         * Feeds entries obtained during a paged warm-start for {@code dir} so the first-kept
         * schema-anchor probe fires before parallel range slices start.
         */
        void observeWarmStartEntries(StoragePath dir, List<StorageEntry> entries) {
            if (dir.equals(prefix) == false || armed.compareAndSet(true, false) == false) {
                return;
            }
            for (StorageEntry entry : entries) {
                try {
                    if (probe.keeps(entry)) {
                        onFirstKept.accept(entry);
                        return;
                    }
                } catch (Exception e) {
                    logger.debug("first-kept probe of [{}] failed", ExternalFailures.redactHttpUrl(prefix.toString()), e);
                    return;
                }
            }
        }

        /** Watches the first listing of the probed prefix only, so re-lists and concurrent lists are never fed to the probe. */
        private StorageIterator observe(StoragePath dir, StorageIterator listing) {
            if (dir.equals(prefix) == false || armed.compareAndSet(true, false) == false) {
                return listing;
            }
            return new StorageIterator() {
                private boolean fired;

                @Override
                public boolean hasNext() {
                    return listing.hasNext();
                }

                @Override
                public StorageEntry next() {
                    StorageEntry entry = listing.next();
                    if (fired == false) {
                        try {
                            if (probe.keeps(entry)) {
                                fired = true;
                                onFirstKept.accept(entry);
                            }
                        } catch (Exception e) {
                            // Only a guess: a failing probe or callback must not fail the listing it watches.
                            fired = true;
                            logger.debug("first-kept probe of [{}] failed", ExternalFailures.redactHttpUrl(prefix.toString()), e);
                        }
                    }
                    return entry;
                }

                @Override
                public void close() throws IOException {
                    listing.close();
                }
            };
        }

        @Override
        public void close() {
            // The caller owns the inner provider (a leased one is returned, not closed).
        }
    }

    /**
     * Attempts to build parallel fan-out {@link Slot}s for {@code root}/{@code glob}. Returns
     * {@code null} when {@code listChildren} is unsupported or the slot budget is exhausted.
     */
    @Nullable
    public static List<Slot> buildFanOutSlots(
        StorageProvider provider,
        StoragePath root,
        String glob,
        int maxListedObjects,
        AtomicInteger sharedListedCount
    ) throws IOException {
        List<Slot> slots = buildSlots(provider, root, new GlobMatcher(glob), FAN_OUT_SLOT_BUDGET, sharedListedCount);
        if (slots != null) {
            checkListedObjectsLimit(sharedListedCount.get(), maxListedObjects);
        }
        return slots;
    }

    /** Compresses a raw file list into a compact representation (dictionary or Hive-partitioned). */
    public static FileList compact(FileList raw, String basePath) {
        if (raw instanceof GenericFileList generic) {
            return FileListCompactor.compact(basePath, generic);
        }
        return raw;
    }

    /**
     * Builds and compacts an eager-equivalent {@link FileList} from collected entries, sharing the same
     * folder normalization, partition detection, and compaction helper as {@link #expandAndCompact}.
     */
    public static FileList compactedListingOf(List<StorageEntry> entries, String pattern, @Nullable Map<String, Object> config) {
        String normalizedPath = normalizeFolders(pattern, config);
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        String basePath = StoragePath.of(normalizedPath).patternPrefix().toString();
        return compactIfResolved(detectedFileListOf(entries, normalizedPath, partitionConfig), basePath);
    }

    private static FileList compactIfResolved(FileList expanded, String basePath) {
        if (expanded.isResolved() == false || expanded.fileCount() == 0) {
            return expanded;
        }
        if (expanded instanceof GenericFileList raw) {
            return FileListCompactor.compact(basePath, raw);
        }
        return expanded;
    }

    /**
     * Expands a glob/comma pattern and compresses the result into a compact representation
     * (DictionaryFileList or DirectoryGroupedFileList). This is the primary entry point for the resolver.
     * Notices raised while listing ride on the returned {@link FileList#listingWarnings()}; nothing is emitted here
     * except the file-exclusion line, which is logged and rides the listing only from a segment that listed nothing.
     */
    public static FileList expandAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath
    ) throws IOException {
        return expandAndCompact(path, provider, hints, config, storagePath, Integer.MAX_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE);
    }

    /**
     * Expands a glob/comma pattern and compresses the result, with safety caps on discovery.
     * The two-int overload leaves the listing walk uncapped so tests can isolate the kept-files cap.
     */
    public static FileList expandAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion
    ) throws IOException {
        return expandAndCompact(path, provider, hints, config, storagePath, maxDiscoveredFiles, maxGlobExpansion, Integer.MAX_VALUE);
    }

    /**
     * Expands a glob/comma pattern and compresses the result, with safety caps on kept files, brace expansion,
     * and objects visited while listing.
     */
    public static FileList expandAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects
    ) throws IOException {
        return expandAndCompact(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            NEVER_CANCELLED
        );
    }

    /**
     * As below, for a caller with no query behind the listing: nothing is waiting on it, so nothing cancels it.
     * <p>
     * The bound truncates where {@code maxListedObjects} fails: reaching it is the expected outcome, not an error.
     * The result is a prefix of the matching files in listing order, flagged {@link FileList#isTruncated()}, and it
     * is left uncompacted, because neither compacted encoding carries the truncation flag — see
     * {@link FileListCompactor#compact}, which refuses a truncated list for that reason. Schema discovery passes a
     * bound for its first attempt; the scan also bounds its first attempt. {@code Integer.MAX_VALUE} is the
     * unbounded path.
     */
    public static FileList expandAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory
    ) throws IOException {
        return expandAndCompact(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            NEVER_CANCELLED
        );
    }

    public static FileList expandAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled
    ) throws IOException {
        return expandAndCompact(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            cancelled,
            null
        );
    }

    public static FileList expandAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        return expandAndCompact(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            cancelled,
            folderRange,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
    }

    public static FileList expandAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) throws IOException {
        String normalizedPath = normalizeFolders(path, config);
        FileList expanded = expand(
            normalizedPath,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            cancelled,
            folderRange,
            maxDirectoryListings
        );
        return compactIfResolved(expanded, patternPrefixOf(normalizedPath, path, storagePath));
    }

    /**
     * Flat-lists and compacts a pattern without running {@link PartitionPruningWalk}. Used after a post-walk
     * finish cost check selects flattening, so the fallback does not repeat directory-listing calls.
     */
    public static FileList expandFlatAndCompact(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        String normalizedPath = normalizeFolders(path, config);
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        FileOrderConfig fileOrder = FileOrderConfig.fromConfig(config);
        FileList expanded = expandGlobFlatWithRewriteFallback(
            normalizedPath,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            cancelled,
            folderRange,
            null,
            null
        );
        return compactIfResolved(expanded, patternPrefixOf(normalizedPath, path, storagePath));
    }

    /**
     * Finishes eager expansion by reusing a precomputed {@link WalkSurvivors.WalkFallback} from a completed
     * or declined survivor discovery walk without repeating the directory walk.
     */
    public static FileList finishWalkFallback(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        WalkSurvivors.WalkFallback fallback
    ) throws IOException {
        String normalizedPath = normalizeFolders(path, config);
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        FileOrderConfig fileOrder = FileOrderConfig.fromConfig(config);
        FileList expanded = expandGlobFlatWithRewriteFallback(
            normalizedPath,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            cancelled,
            folderRange,
            fallback.completed(),
            fallback.diagnostics()
        );
        return compactIfResolved(expanded, patternPrefixOf(normalizedPath, path, storagePath));
    }

    /**
     * Runs {@link #doExpandGlob} with {@code walkComputed = true} while preserving the original-glob retry
     * when a Hive rewrite returns empty or throws a missing-prefix error and no completed walk result is held.
     */
    private static FileList expandGlobFlatWithRewriteFallback(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        @Nullable PartitionPruningWalk.WalkResult precomputedWalk,
        @Nullable WalkDiagnostics precomputedWalkDiagnostics
    ) throws IOException {
        if (precomputedWalk != null) {
            return doExpandGlob(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                cancelled,
                true,
                folderRange,
                PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                precomputedWalk,
                true,
                precomputedWalkDiagnostics
            );
        }
        String effective = effectivePattern(pattern, hints, partitionConfig);
        boolean rewritten = effective.equals(pattern) == false;
        if (rewritten == false) {
            return doExpandGlob(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                cancelled,
                true,
                folderRange,
                PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                null,
                true,
                precomputedWalkDiagnostics
            );
        }
        FileList narrowed = null;
        IOException failure = null;
        try {
            narrowed = doExpandGlob(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                cancelled,
                true,
                folderRange,
                PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                null,
                true,
                precomputedWalkDiagnostics
            );
        } catch (IOException e) {
            if (keepExactTemplatePrefix(partitionConfig) && isMissingPrefix(e)) {
                narrowed = FileList.EMPTY;
            } else {
                failure = e;
            }
        }
        if (failure == null && (narrowed.isResolved() == false || narrowed.fileCount() > 0)) {
            return narrowed;
        }
        if (failure == null && retryOriginalGlobOnEmpty(true, partitionConfig) == false) {
            FileList anchored = narrowed.isTruncated()
                ? null
                : exactPrefixInferenceAnchor(
                    pattern,
                    effective,
                    provider,
                    hints,
                    partitionConfig,
                    nameFilter,
                    fileOrder,
                    memory,
                    cancelled,
                    maxDiscoveredFiles,
                    maxListedObjects
                );
            return anchored != null ? anchored : narrowed;
        }
        if (failure != null && (keepExactTemplatePrefix(partitionConfig) || isMissingPrefix(failure) == false)) {
            throw failure;
        }
        final IOException narrowedFailure = failure;
        logger.debug(
            () -> "Narrowed listing of ["
                + ExternalFailures.redactHttpUrl(pattern)
                + "] yielded no files; re-listing the original glob with the partition filter",
            narrowedFailure
        );
        try {
            return doExpandGlob(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                cancelled,
                false,
                folderRange,
                PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                null,
                true,
                null
            );
        } catch (IOException retryFailure) {
            SuppressedFailures.attach(retryFailure, failure);
            throw retryFailure;
        }
    }

    /**
     * Async counterpart of {@link #finishWalkFallback}.
     */
    public static void finishWalkFallbackAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        WalkSurvivors.WalkFallback fallback,
        Executor executor,
        ActionListener<FileList> listener
    ) {
        executor.execute(
            () -> ActionListener.completeWith(
                listener,
                () -> finishWalkFallback(
                    path,
                    provider,
                    hints,
                    config,
                    storagePath,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    extents,
                    memory,
                    cancelled,
                    folderRange,
                    fallback
                )
            )
        );
    }

    /**
     * Async counterpart of {@link #expandFlatAndCompact}. Runs the flat listing off the calling thread on
     * {@code executor} without repeating {@link PartitionPruningWalk}.
     */
    public static void expandFlatAndCompactAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        Executor executor,
        ActionListener<FileList> listener
    ) {
        executor.execute(
            () -> ActionListener.completeWith(
                listener,
                () -> expandFlatAndCompact(
                    path,
                    provider,
                    hints,
                    config,
                    storagePath,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    extents,
                    memory,
                    cancelled,
                    folderRange
                )
            )
        );
    }

    /**
     * Async equivalent of
     * {@link #expandAndCompact(String, StorageProvider, List, Map, StoragePath, int, int, int, ListingExtents, PlanningMemory,
     * BooleanSupplier)}.
     * Uses a parallel prefix fan-out (via {@link ThrottledIterator}) when the provider supports key-ordered listing
     * ({@link StorageProvider#listsInKeyOrder()}) and the listing is unbounded. The fan-out submits each folder drain
     * to {@code fanOutExecutor}, so the calling thread is not blocked waiting for the drains to complete; the
     * {@code listener} fires on the executor thread that completes the last drain.
     */
    public static void expandAndCompactAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener
    ) {
        expandAndCompactAsync(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            listener,
            null
        );
    }

    public static void expandAndCompactAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange
    ) {
        final String normalizedPath = normalizeFolders(path, config);
        final String basePath = patternPrefixOf(normalizedPath, path, storagePath);
        expandAsync(
            normalizedPath,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            ActionListener.wrap(expanded -> listener.onResponse(compactIfResolved(expanded, basePath)), listener::onFailure),
            folderRange
        );
    }

    public static void expandAndCompactAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) {
        expandAndCompactAsync(
            path,
            provider,
            hints,
            config,
            storagePath,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            listener,
            folderRange,
            maxDirectoryListings,
            0
        );
    }

    /**
     * Async-only expansion overload enabling key-range splitting when {@code keyRangeConcurrency > 1}.
     * Synchronous entry points ({@link #expand}, {@link #expandGlob}, {@link #doExpandGlob}) stay
     * strictly serial so {@code esql_external_io} tasks never join their own fan-out (permit count
     * equals thread count) and {@code InFlightCache} sync/async flight isolation is preserved.
     */
    public static void expandAndCompactAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        StoragePath storagePath,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        int keyRangeConcurrency
    ) {
        final String basePath = storagePath.patternPrefix().toString();
        expandAsync(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            ActionListener.wrap(expanded -> listener.onResponse(compactIfResolved(expanded, basePath)), listener::onFailure),
            folderRange,
            maxDirectoryListings,
            keyRangeConcurrency
        );
    }

    /**
     * Expands a whole path — glob or comma-separated list — applying the filter hints. Each glob (a lone pattern, or
     * every segment of a comma list) is expanded through {@link #expandGlobWithRewriteFallback}, which recovers the
     * files a glob rewrite can hide behind a value-spelling mismatch. A comma list is handled per segment so one
     * segment's rewrite-to-empty cannot be masked by another segment that still matches.
     * Objects matching the dataset's {@code file_exclusions} patterns are excluded — by default names beginning
     * with {@code _} or {@code .}, see {@link ExclusionConfig}. Directory placeholder keys (paths ending in
     * {@code /}, and the prefix's own marker) are always skipped.
     */
    public static FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion
    ) throws IOException {
        return expand(path, provider, hints, config, maxDiscoveredFiles, maxGlobExpansion, (FolderRangePredicate) null);
    }

    public static FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        return expand(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            NEVER_CANCELLED,
            folderRange
        );
    }

    public static FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects
    ) throws IOException {
        return expand(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            NEVER_CANCELLED
        );
    }

    /** As below, for a caller with no query behind the listing: nothing is waiting on it, so nothing cancels it. */
    public static FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory
    ) throws IOException {
        return expand(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            NEVER_CANCELLED
        );
    }

    public static FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled
    ) throws IOException {
        return expand(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            cancelled,
            null
        );
    }

    public static FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        return expand(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            cancelled,
            folderRange,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
    }

    public static FileList expand(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) throws IOException {
        path = normalizeFolders(path, config);
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        FileOrderConfig fileOrder = FileOrderConfig.forListing(config);
        // A comma list is several globs; a key budget has no single meaning across them, so it resolves unbounded.
        return isTopLevelCommaList(path)
            ? doExpandCommaSeparated(
                path,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                memory,
                cancelled,
                folderRange,
                maxDirectoryListings
            )
            : expandGlobWithRewriteFallback(
                path,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                cancelled,
                folderRange,
                maxDirectoryListings
            );
    }

    /**
     * Async equivalent of
     * {@link #expand(String, StorageProvider, List, Map, int, int, int, ListingExtents, PlanningMemory, BooleanSupplier)}.
     * Walk-eligible globs with concurrency &gt; 1 list directories on {@code fanOutExecutor} even when
     * the provider does not list in key order. Prefix fan-out still requires key order. Comma-separated
     * paths expand each glob segment through the same async walk, sharing one directory-listing budget.
     */
    public static void expandAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener
    ) {
        expandAsync(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            listener,
            null
        );
    }

    public static void expandAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange
    ) {
        expandAsync(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            listener,
            folderRange,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
    }

    public static void expandAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) {
        expandAsync(
            path,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            listener,
            folderRange,
            maxDirectoryListings,
            0
        );
    }

    /** Async-only expansion overload enabling key-range splitting when {@code keyRangeConcurrency > 1}. */
    public static void expandAsync(
        String path,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        int keyRangeConcurrency
    ) {
        path = normalizeFolders(path, config);
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        FileOrderConfig fileOrder = FileOrderConfig.forListing(config);
        if (isTopLevelCommaList(path)) {
            doExpandCommaSeparatedAsync(
                path,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                memory,
                concurrency,
                isCancelled,
                fanOutExecutor,
                listener,
                folderRange,
                maxDirectoryListings
            );
        } else {
            expandGlobWithRewriteFallbackAsync(
                path,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                concurrency,
                isCancelled,
                fanOutExecutor,
                listener,
                folderRange,
                maxDirectoryListings,
                keyRangeConcurrency
            );
        }
    }

    /**
     * Expands a single glob, re-listing without narrowing if — and only if — a narrowed listing came back empty.
     *
     * <p>Two things narrow a listing, and neither is allowed to decide that a dataset is empty. A Hive
     * {@link #rewriteSegment} may splice an exact string folder name into {@code key=*}, and that folder can
     * still miss a typed match stored under another spelling. And a bound stops the drain early — but it counts
     * only the files the listing keeps, after the partition-value filter, the {@code _file.*} hints and the folder
     * post-filter, so a bounded listing that kept nothing read to the end of the pattern and is as conclusive as
     * an unbounded one. A bound alone is therefore never retried.
     *
     * <p>So emptiness after a Hive rewrite is decided by listing the original glob once more, with the rewrite
     * skipped, while the partition hints and the caller's extents stay: a sample that came back empty is still a
     * sample, and re-listing it unbounded would enumerate everything the hints match and trip
     * {@code max_discovered_files} on files the caller never asked for. Numeric and boolean hints never splice; the first listing
     * already walks {@code key=*} and {@link PartitionValueMatcher} keeps every typed spelling
     * ({@code month=6}/{@code 06}/{@code 006}, {@code true}/{@code TRUE}). Where a value filter runs on the original
     * pattern, {@link PartitionValueMatcher} keeps those spellings and drops folders the typed comparison excludes;
     * where {@code PartitionValueFilter#forGlob} declines the pattern, the only partition hints re-applied are the
     * ones {@link #folderPostFilterHints} keeps: a closed integral range and an equality whose printed form is not
     * the unique on-disk spelling (non-integral, integer, boolean, or a declared keyword). The equality an exact-string
     * splice carried is
     * not one of them, and neither is a {@code NOT_EQUALS} or a range that is not a closed integral span, so the
     * retry lists a superset rather than a subset. The {@code _file.*} filters stay too — they are exact and can
     * hide nothing.
     *
     * <p>TEMPLATE does not print a typed value into a {@code *} slot; only an exact string folder name is spliced.
     * The narrowed glob is already the longest exact prefix (string account/region still in the path, numeric
     * month/day/hour left as {@code *}). Matches stay on that prefix. An untruncated empty listing is a miss of
     * that folder, not of the dataset: one inference-anchor file is probed from the parent prefix so the
     * resolver can return zero rows with schema instead of “matched no files”. The probe is one LIST of the
     * parent, not a flatten of the original glob.
     *
     * <p>A spelling miss with survivors is not an unfiltered re-list. A value filter that keeps nothing still
     * keeps one inference-anchor file from the excluded set when that prune is trusted, so that pass is not
     * the caller's "matched no files" error. The cap fires only when matching files (or an untrusted superset)
     * exceed it. A matching partition that itself exceeds the cap still throws with the typed filter applied.
     * A multi-value hint does not rewrite the glob, so this method does not retry it. Hints stay on the query,
     * so the row filter still yields zero rows from an anchor the listing kept.
     *
     * <p>Narrowing is only ever an optimisation: the query's filter still runs on the rows, so listing a superset
     * is always correct while listing a subset is a wrong answer. When nothing narrowed the glob there is nothing
     * to disambiguate and this expands once, with no retry. A non-empty Hive splice is not retried; only an exact
     * string folder name is spliced, so a typed numeric or boolean comparison cannot hide a sibling spelling.
     */
    private static FileList expandGlobWithRewriteFallback(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) throws IOException {
        String effective = effectivePattern(pattern, hints, partitionConfig);
        boolean rewritten = effective.equals(pattern) == false;
        boolean bounded = extents.boundsFileSet();
        int leftover = remainingDirectoryListings(provider, maxDirectoryListings);
        if (provider instanceof DirectoryListingCounter && leftover <= 0) {
            // Comma leftover 0: skip rather than walk with max=0 (finishSurvivors of the prefix).
            return FileList.EMPTY;
        }
        if (rewritten == false && bounded == false) {
            return doExpandGlob(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                ListingExtents.UNBOUNDED,
                memory,
                cancelled,
                true,
                folderRange,
                leftover
            );
        }

        FileList narrowed = null;
        // A rewritten prefix may name a folder that does not exist; the local filesystem throws where object stores
        // return empty. Hive treats that throw as empty and retries the original glob. TEMPLATE's exact prefix is
        // the dataset at that folder: a missing prefix is empty (same as S3) and must not list the original glob.
        // Any other listing IO still fails.
        IOException failure = null;
        try {
            narrowed = doExpandGlob(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                cancelled,
                true,
                folderRange,
                leftover
            );
        } catch (IOException e) {
            // Only a rewritten prefix is a folder we invented. A bound on the original glob that throws
            // is the storage's own missing directory and must not be mapped to empty.
            if (rewritten && keepExactTemplatePrefix(partitionConfig) && isMissingPrefix(e)) {
                narrowed = FileList.EMPTY;
            } else {
                failure = e;
            }
        }
        if (failure == null && (narrowed.isResolved() == false || narrowed.fileCount() > 0)) {
            return narrowed;
        }
        // Only a Hive splice is retried: it may have missed a spelling, so the original glob is listed. A bound
        // on its own is not: the drain counts survivors, so an empty bounded listing read to the end of the
        // pattern and listing it again is the same call. TEMPLATE keeps the exact prefix for matches; an empty
        // miss still probes one parent-prefix file as a schema anchor so the resolver is not “matched no files”.
        if (failure == null && retryOriginalGlobOnEmpty(rewritten, partitionConfig) == false) {
            FileList anchored = narrowed.isTruncated()
                ? null
                : exactPrefixInferenceAnchor(
                    pattern,
                    effective,
                    provider,
                    hints,
                    partitionConfig,
                    nameFilter,
                    fileOrder,
                    memory,
                    cancelled,
                    maxDiscoveredFiles,
                    maxListedObjects
                );
            return anchored != null ? anchored : narrowed;
        }
        // Only the rewrite can throw spuriously — it may name a folder that does not exist, where the local
        // filesystem throws and object stores return empty. A bound cannot invent an IOException, so when it was
        // the only narrowing the error is the storage's own and is surfaced rather than retried. TEMPLATE already
        // mapped a missing prefix to empty above; any other throw is the storage's own and is surfaced.
        // Hive may retry a missing rewritten folder (padded sibling). A store failure is not a miss.
        if (failure != null && (rewritten == false || keepExactTemplatePrefix(partitionConfig) || isMissingPrefix(failure) == false)) {
            throw failure;
        }

        final IOException narrowedFailure = failure;
        logger.debug(
            () -> "Narrowed listing of ["
                + ExternalFailures.redactHttpUrl(pattern)
                + "] yielded no files; re-listing the original glob with the partition filter",
            narrowedFailure
        );
        leftover = remainingDirectoryListings(provider, maxDirectoryListings);
        if (provider instanceof DirectoryListingCounter && leftover <= 0) {
            return narrowed != null ? narrowed : FileList.EMPTY;
        }
        try {
            // Skip the splice so the folder that missed is not listed again. The caller's extents stay: a
            // sample that came back empty is still a sample, never an enumeration of what the hints match.
            return doExpandGlob(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                extents,
                memory,
                cancelled,
                false,
                folderRange,
                leftover
            );
        } catch (IOException retryFailure) {
            SuppressedFailures.attach(retryFailure, failure);
            throw retryFailure;
        }
    }

    /**
     * TEMPLATE splice is an exact string folder name, so the narrowed glob is already the longest exact prefix.
     * Hive still retries the original glob because an exact-string {@link #rewriteSegment} listed a prefix that
     * may not be the only typed match.
     * Requires a non-null template: that is the same gate {@link #rewriteGlobWithHints} uses, so a
     * {@code TEMPLATE} config with no template (unreachable via {@link PartitionConfig#fromConfig}) cannot
     * Hive-splice then skip the original-glob retry.
     */
    private static boolean keepExactTemplatePrefix(PartitionConfig partitionConfig) {
        return partitionConfig != null
            && PartitionConfig.Strategy.TEMPLATE == partitionConfig.strategy()
            && partitionConfig.pathTemplate() != null;
    }

    /**
     * Local filesystems throw when a directory is absent; object stores list the prefix as empty.
     * {@link NoSuchFileException} and {@link FileNotFoundException} are that absence. Other listing IO is
     * still a failure.
     */
    private static boolean isMissingPrefix(Throwable e) {
        return e instanceof NoSuchFileException || e instanceof FileNotFoundException;
    }

    /**
     * Whether an empty rewrite should list the original glob. TEMPLATE already listed the exact
     * prefix; retrying the original glob would drop string splices and flatten the dataset. An empty miss
     * still takes {@link #exactPrefixInferenceAnchor} instead of returning {@link FileList#EMPTY}.
     */
    private static boolean retryOriginalGlobOnEmpty(boolean rewritten, PartitionConfig partitionConfig) {
        return rewritten && keepExactTemplatePrefix(partitionConfig) == false;
    }

    /**
     * One glob-matching file under the parent of the last spliced TEMPLATE folder. The leftover is a
     * schema-inference anchor, not a flatten of the original glob. Never lists above the original
     * pattern prefix. {@code null} when the parent cannot be listed or holds no glob match — then the
     * empty prefix listing stands.
     * <p>
     * Cost: one extra {@code listObjects} on every untruncated empty TEMPLATE miss. When the splice is
     * the first glob directory, the parent is the dataset prefix and the probe lists recursively until
     * the first glob-and-literal match, capped by {@code maxListedObjects} (usually one page).
     */
    @Nullable
    private static FileList exactPrefixInferenceAnchor(
        String pattern,
        String effective,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        int maxDiscoveredFiles,
        int maxListedObjects
    ) throws IOException {
        if (keepExactTemplatePrefix(partitionConfig) == false || maxDiscoveredFiles <= 0 || effective.equals(pattern)) {
            return null;
        }
        StoragePath original = StoragePath.of(pattern);
        WalkLayout layout = TemplatePartitionDetector.walkLayout(
            original.patternPrefix(),
            original.globPart(),
            partitionConfig.pathTemplate()
        );
        StoragePath parent = inferenceAnchorParent(pattern, effective, layout);
        if (parent == null) {
            return null;
        }
        StorageEntry found = findAnchor(
            provider,
            List.of(parent),
            original.patternPrefix(),
            new GlobMatcher(original.globPart()),
            nameFilter,
            FileMetadataFilter.resolve(hints),
            Set.of(),
            cancelled,
            maxListedObjects,
            layout
        );
        if (found == null) {
            return null;
        }
        List<StorageEntry> kept = new ArrayList<>(1);
        kept.add(found);
        fileOrder.apply(kept);
        List<String> notices = new ArrayList<>();
        PartitionMetadata meta = detectPartitions(kept, partitionConfig, notices::add);
        reserveRetained(memory, 1, 0, true);
        return inferenceAnchorListing(kept, pattern, meta, notices);
    }

    /**
     * Directory to probe for one schema-inference file after an empty exact-string TEMPLATE prefix.
     * Parent of the last rewritten <em>placeholder</em> folder (not a trailing template literal),
     * never above {@code pattern}'s listing prefix, and never a glob (a wildcard before the splice
     * clamps to that dataset prefix). Repeated slashes in the rewritten path are kept.
     */
    @Nullable
    static StoragePath inferenceAnchorParent(String pattern, String effective, @Nullable WalkLayout layout) {
        StoragePath original = StoragePath.of(pattern);
        StoragePath datasetPrefix = original.patternPrefix();
        String origPath = original.path();
        String effPath = StoragePath.of(effective).path();
        if (origPath == null || origPath.isEmpty() || effPath == null || effPath.isEmpty()) {
            return null;
        }
        String[] origRaw = origPath.split("/");
        String[] effRaw = effPath.split("/");
        List<Integer> origDirs = globDirectoryIndices(origRaw);
        List<Integer> effDirs = globDirectoryIndices(effRaw);
        int n = Math.min(origDirs.size(), effDirs.size());
        int prefixDirCount = nonEmptySegmentCount(datasetPrefix.path());
        int lastPlaceholder = -1;
        int lastAny = -1;
        int lastPrefixSplice = -1;
        for (int d = 0; d < n; d++) {
            String origSlot = origRaw[origDirs.get(d)];
            String effSlot = effRaw[effDirs.get(d)];
            if (origSlot.equals(effSlot) == false) {
                if (effSlot.endsWith("*")) {
                    lastPrefixSplice = d;
                } else {
                    lastAny = d;
                    int globLevel = d - prefixDirCount;
                    if (layout == null || globLevel < 0) {
                        lastPlaceholder = d;
                    } else if (globLevel < layout.depth() && layout.level(globLevel).isPlaceholder()) {
                        lastPlaceholder = d;
                    }
                }
            }
        }
        int splice = lastPlaceholder >= 0 ? lastPlaceholder : (lastAny >= 0 ? lastAny : lastPrefixSplice);
        if (splice < 0) {
            return null;
        }
        String loc = original.toString();
        String root = loc.endsWith(origPath) ? loc.substring(0, loc.length() - origPath.length()) : loc;
        int cut = effDirs.get(splice);
        StringBuilder parentPath = new StringBuilder(root);
        for (int i = 0; i < cut; i++) {
            if (i > 0) {
                parentPath.append('/');
            }
            parentPath.append(effRaw[i]);
        }
        parentPath.append('/');
        StoragePath parent = StoragePath.of(parentPath.toString());
        if (parent.isPattern()) {
            return datasetPrefix;
        }
        String parentLoc = parent.toString();
        String datasetLoc = datasetPrefix.toString();
        if (datasetLoc.startsWith(parentLoc) && parentLoc.equals(datasetLoc) == false) {
            return datasetPrefix;
        }
        return parent;
    }

    /** Non-empty glob-directory indices; the last non-empty raw slot is the filename. */
    private static List<Integer> globDirectoryIndices(String[] raw) {
        List<Integer> idx = new ArrayList<>();
        for (int i = 0; i < raw.length; i++) {
            if (raw[i].isEmpty() == false) {
                idx.add(i);
            }
        }
        if (idx.isEmpty() == false) {
            idx.remove(idx.size() - 1);
        }
        return idx;
    }

    private static int nonEmptySegmentCount(String path) {
        return nonEmptyPathSegments(path).size();
    }

    private static List<String> nonEmptyPathSegments(String path) {
        if (path == null || path.isEmpty()) {
            return List.of();
        }
        List<String> segs = new ArrayList<>();
        for (String segment : path.split("/")) {
            if (segment.isEmpty() == false) {
                segs.add(segment);
            }
        }
        return segs;
    }

    /**
     * {@code true} when every TEMPLATE literal on {@code entry} matches {@code layout}, right-aligned
     * to the directories above the filename the same way {@link TemplatePartitionDetector} binds.
     */
    private static boolean matchesTemplateLiterals(WalkLayout layout, StorageEntry entry) {
        if (layout == null) {
            return true;
        }
        List<String> dirs = nonEmptyPathSegments(entry.path().path());
        if (dirs.size() <= 1) {
            return false;
        }
        dirs = dirs.subList(0, dirs.size() - 1);
        List<TemplateSegment> segments = layout.segments();
        if (dirs.size() < segments.size()) {
            return false;
        }
        int offset = dirs.size() - segments.size();
        for (int t = 0; t < segments.size(); t++) {
            switch (segments.get(t)) {
                case TemplateSegment.Literal(String value) -> {
                    if (value.equals(dirs.get(offset + t)) == false) {
                        return false;
                    }
                }
                case TemplateSegment.Placeholder ignored -> {
                }
                case TemplateSegment.Composite ignored -> {
                    // Composite mismatches bind null partition values and still remain valid files and schema anchors.
                }
            }
        }
        return true;
    }

    /**
     * The single place that decides which detector a resolved {@link PartitionConfig} selects. Takes a non-null
     * config: the listing boundary always resolves one, so a null here is a programming error rather than a
     * user-reachable state.
     */
    public static PartitionDetector resolveDetector(PartitionConfig config) {
        return switch (config.strategy()) {
            case NONE -> null;
            case HIVE -> HivePartitionDetector.of(config.declaredTypes());
            case TEMPLATE -> {
                String template = config.pathTemplate();
                // A template that names no columns (whole-segment or composite) cannot build a detector:
                // TemplatePartitionDetector's constructor rejects empty column lists. Falling back to Hive
                // preserves columns for stored legacy templates that named no placeholders.
                if (template == null || TemplatePartitionDetector.parseTemplateColumns(template).isEmpty()) {
                    yield HivePartitionDetector.of(config.declaredTypes());
                }
                yield new TemplatePartitionDetector(template, config.declaredTypes());
            }
            case AUTO -> AutoPartitionDetector.fromConfig(config);
        };
    }

    /**
     * Returns true if the given path string represents multiple files — either because it contains
     * glob metacharacters in the path component, or because it is a comma-separated list.
     *
     * IPv6 host literals in URL authorities (e.g. {@code http://[::1]/data/*.parquet}) use bracket
     * notation per RFC 3986 §3.2.2. Those brackets are parsed as part of the authority, not the
     * path, so they are not treated as glob character-class syntax.
     *
     * For {@code http}/{@code https}, commas are never treated as list separators — the scheme does
     * not support glob expansion or multi-resource lists. {@link StoragePath} strips the query string
     * from the path for those schemes, so metacharacters in the query are invisible to
     * {@link StoragePath#isPattern()}.
     */
    public static boolean isMultiFile(String path) {
        if (path == null) {
            return false;
        }
        try {
            StoragePath sp = StoragePath.of(path);
            // For http/https the query string is stripped by StoragePath.of(), so isPattern()
            // sees only the resource path. Commas and glob metacharacters in the query are
            // structural URL delimiters, not list separators or wildcards.
            if (sp.scheme().equalsIgnoreCase("http") || sp.scheme().equalsIgnoreCase("https")) {
                return sp.isPattern();
            }
            return hasTopLevelComma(path) || sp.isPattern();
        } catch (IllegalArgumentException e) {
            // Not a parseable URL; fall back to scanning the whole string
            return hasTopLevelComma(path) || StoragePath.containsGlobMetacharacter(path);
        }
    }

    /**
     * The schemes of storage providers that list objects under a prefix. Folder semantics belong to these only:
     * {@code flight}/{@code grpc} are connectors whose resource is a source, not a folder, and {@code http}/{@code https}
     * cannot list.
     */
    // Keep in step with the storage providers that list: S3StorageProvider (s3, s3a, s3n), GcsStorageProvider (gs),
    // AzureStorageProvider (wasb, wasbs), LocalStorageProvider (file), BlobStoreStorageProvider (s3x). A new listing
    // scheme must be added here, or a folder resource on it is read as one object.
    private static final Set<String> FOLDER_SCHEMES = Set.of("s3", "s3a", "s3n", "s3x", "gs", "wasb", "wasbs", "file");

    /**
     * Whether {@code resource} names a folder: a single resource with no glob characters that ends in {@code /}, on a
     * store that lists. A comma list is never itself a folder; see {@link #normalizeFolderResources}.
     */
    public static boolean isFolderResource(String resource) {
        if (resource == null || resource.endsWith("/") == false || hasTopLevelComma(resource)) {
            return false;
        }
        try {
            StoragePath sp = StoragePath.of(resource);
            return sp.isPattern() == false && FOLDER_SCHEMES.contains(sp.scheme().toLowerCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Rewrites a folder resource to the recursive pattern it means, {@code <folder>**}, and does the same for every
     * folder segment of a comma list. Any other resource comes back unchanged (the same instance). The one place a
     * folder is turned into a pattern, applied before listing, cache keying and classification, so all of them see the
     * same pattern. Idempotent: the result ends in {@code **}, not {@code /}.
     */
    public static String normalizeFolderResources(String resource) {
        return rewriteFolders(resource);
    }

    /**
     * {@link #normalizeFolderResources} for a caller that holds the dataset config: a trailing slash is a folder only
     * once the resolver has stamped the format filter into it, which it does only under a declared file format. Any
     * other config leaves the resource as written, so a listing never reads a folder unfiltered.
     */
    public static String normalizeFolders(String resource, @Nullable Map<String, Object> config) {
        return config != null && config.containsKey(ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY) ? rewriteFolders(resource) : resource;
    }

    private static String rewriteFolders(String resource) {
        if (resource == null) {
            return null;
        }
        if (hasTopLevelComma(resource) == false || isTopLevelCommaList(resource) == false) {
            return isFolderResource(resource) ? resource + "**" : resource;
        }
        List<String> segments = commaSegments(resource);
        boolean changed = false;
        List<String> out = new ArrayList<>(segments.size());
        for (String segment : segments) {
            if (isFolderResource(segment)) {
                out.add(segment + "**");
                changed = true;
            } else {
                out.add(segment);
            }
        }
        return changed ? String.join(",", out) : resource;
    }

    /**
     * Whether the resource is a folder, or a comma list whose every segment is one. Only then may a format filter be
     * applied to the whole listing: in a mixed list it would also drop files that a glob segment asked for.
     */
    public static boolean isFoldersOnly(String resource) {
        if (resource == null) {
            return false;
        }
        if (isTopLevelCommaList(resource) == false) {
            return isFolderResource(resource);
        }
        List<String> segments = commaSegments(resource);
        for (String segment : segments) {
            if (isFolderResource(segment) == false) {
                return false;
            }
        }
        return segments.isEmpty() == false;
    }

    /**
     * The error for a list mixing a folder with other resources, shared by registration and the resolver. It leaves the
     * resource out: a resolver failure's detail is withheld from the user when it carries a storage location.
     */
    public static final String MIXED_FOLDER_LIST_MESSAGE = "[resource] cannot mix a folder (ends in '/') with other resources in one list";

    /** Whether the resource is a comma list with at least one folder segment and at least one segment that is not. */
    public static boolean isMixedFolderList(String resource) {
        if (resource == null || isTopLevelCommaList(resource) == false) {
            return false;
        }
        boolean folder = false;
        boolean other = false;
        for (String segment : commaSegments(resource)) {
            if (isFolderResource(segment)) {
                folder = true;
            } else {
                other = true;
            }
        }
        return folder && other;
    }

    /** The compaction base: the pattern prefix of the path actually listed, which a folder rewrite moves with it. */
    private static String patternPrefixOf(String normalizedPath, String originalPath, StoragePath originalStoragePath) {
        return normalizedPath.equals(originalPath)
            ? originalStoragePath.patternPrefix().toString()
            : StoragePath.of(normalizedPath).patternPrefix().toString();
    }

    public static FileList expandGlob(String pattern, StorageProvider provider) throws IOException {
        return expandGlob(pattern, provider, null, (Map<String, Object>) null);
    }

    public static FileList expandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config
    ) throws IOException {
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        FileOrderConfig fileOrder = FileOrderConfig.forListing(config);
        return doExpandGlob(
            pattern,
            provider,
            hints,
            PartitionConfig.fromConfig(config),
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            nameFilter,
            fileOrder,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            NEVER_CANCELLED
        );
    }

    public static FileList expandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion
    ) throws IOException {
        return expandGlob(pattern, provider, hints, config, maxDiscoveredFiles, maxGlobExpansion, Integer.MAX_VALUE);
    }

    public static FileList expandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects
    ) throws IOException {
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        FileOrderConfig fileOrder = FileOrderConfig.forListing(config);
        return doExpandGlob(
            pattern,
            provider,
            hints,
            PartitionConfig.fromConfig(config),
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            NEVER_CANCELLED
        );
    }

    /** As below, for a caller with no query behind the listing: nothing is waiting on it, so nothing cancels it. */
    static FileList doExpandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory
    ) throws IOException {
        return doExpandGlob(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            NEVER_CANCELLED
        );
    }

    static FileList doExpandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled
    ) throws IOException {
        return doExpandGlob(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            cancelled,
            true,
            null
        );
    }

    /**
     * Lists {@code pattern}, splicing hint values into it only when {@code allowRewrite} is true. The empty-rewrite
     * retry passes false so a second pass cannot splice {@code month=6} again. Hints still feed the walk, the value
     * filter, and {@code _file.*} either way. The flag is not a query input, so it stays off {@link ListingIdentity}.
     */
    static FileList doExpandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        boolean allowRewrite
    ) throws IOException {
        return doExpandGlob(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            cancelled,
            allowRewrite,
            null
        );
    }

    static FileList doExpandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        boolean allowRewrite,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        return doExpandGlob(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            cancelled,
            allowRewrite,
            folderRange,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
    }

    static FileList doExpandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        boolean allowRewrite,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) throws IOException {
        return doExpandGlob(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            cancelled,
            allowRewrite,
            folderRange,
            maxDirectoryListings,
            null,
            false,
            null
        );
    }

    static FileList doExpandGlob(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        boolean allowRewrite,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        @Nullable PartitionPruningWalk.WalkResult precomputedWalk,
        boolean walkComputed
    ) throws IOException {
        return doExpandGlob(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            cancelled,
            allowRewrite,
            folderRange,
            maxDirectoryListings,
            precomputedWalk,
            walkComputed,
            null
        );
    }

    static FileList doExpandGlob(
        String requestedPattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        boolean allowRewrite,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        @Nullable PartitionPruningWalk.WalkResult precomputedWalk,
        boolean walkComputed,
        @Nullable WalkDiagnostics precomputedWalkDiagnostics
    ) throws IOException {
        Check.notNull(requestedPattern, "pattern cannot be null");
        Check.notNull(provider, "provider cannot be null");
        // A new local, not a reassignment: the walk diagnostics below capture it in a lambda.
        final String pattern = nameFilter.hasFormatFilter() ? normalizeFolderResources(requestedPattern) : requestedPattern;

        String effectivePattern = allowRewrite ? effectivePattern(pattern, hints, partitionConfig) : pattern;

        StoragePath storagePath = StoragePath.of(effectivePattern);

        if (storagePath.isPattern() == false) {
            if (effectivePattern.equals(pattern)) {
                return FileList.UNRESOLVED;
            }
            // Hints resolved all wildcards to a concrete path — resolve via exists()
            var obj = provider.newObject(storagePath);
            if (obj.exists()) {
                StorageEntry entry = new StorageEntry(storagePath, obj.length(), obj.lastModified(), obj.probedVersion());
                List<String> notices = new ArrayList<>();
                PartitionMetadata partitionMetadata = detectPartitions(List.of(entry), partitionConfig, notices::add);
                return new GenericFileList(List.of(entry), pattern, partitionMetadata, notices);
            }
            return FileList.EMPTY;
        }

        StoragePath prefix = storagePath.patternPrefix();
        String glob = storagePath.globPart();

        // One reader of the pattern. The matcher is built first, and it answers whether the pattern names a finite
        // set of keys — which is a property of the parse, not something to rediscover by scanning the characters
        // again. A second scan was a second opinion that had to agree with the matcher by hand; when the two drifted
        // the only symptom was silently choosing the wrong strategy.
        GlobMatcher matcher = new GlobMatcher(glob);
        FileMetadataFilter fileHints = FileMetadataFilter.resolve(hints);

        // Enumerable pattern: probe each key with exists() instead of listing a prefix that may hold millions.
        List<String> candidates = matcher.enumerateKeys(maxGlobExpansion);
        if (candidates != null) {
            List<StorageEntry> matched = new ArrayList<>();
            StorageEntry fileHintAnchor = null;
            String prefixStr = prefix.toString();
            for (String candidate : candidates) {
                StoragePath fullPath = StoragePath.of(prefixStr + candidate);
                var obj = provider.newObject(fullPath);
                if (obj.exists()) {
                    StorageEntry entry = new StorageEntry(fullPath, obj.length(), obj.lastModified(), obj.probedVersion());
                    fileHintAnchor = addOrStashAnchor(entry, fileHints, matched, fileHintAnchor, maxDiscoveredFiles);
                }
            }
            if (matched.isEmpty() && fileHintAnchor != null && maxDiscoveredFiles > 0) {
                matched.add(fileHintAnchor);
            }
            if (matched.isEmpty()) {
                return FileList.EMPTY;
            }
            matched = withoutFoldersOutsideClosedRange(matched, hints, partitionConfig, glob);
            if (matched.isEmpty()) {
                return FileList.EMPTY;
            }
            fileOrder.apply(matched);
            List<String> notices = new ArrayList<>();
            PartitionMetadata partitionMetadata = detectPartitions(matched, partitionConfig, notices::add);
            return new GenericFileList(matched, pattern, partitionMetadata, notices);
        }

        boolean recursive = matcher.needsRecursion();

        // A globstar, or a leading Hive key=*, names a partition level the textual rewrite cannot always narrow
        // (a multi-value hint leaves key=*). The walk narrows the enumeration itself. Every declined shape
        // (unprovable narrowing) falls through to the flat listing below; a store failure or discovery-cap
        // error does not. See PartitionPruningWalk for the fail-closed rules and the trust boundary.
        // There is no brace retry: a guessed spelling drops percent-encoded folders.
        // A file-set bound does not skip the walk: the walk is what keeps a time filter from prefix-draining
        // the dataset. After a successful walk the bound keeps the first matching files in listing order.
        // A walk that withdraws still falls through to the bounded flat drain below.
        // A rejected walk (type mismatch, stray file) must re-list the superset. Re-applying the value filter
        // or the folder post-filter would prune again and undo the rejection.
        boolean suppressValueFilter = false;
        WalkDiagnostics walkDiagnostics = precomputedWalkDiagnostics;
        if (walkComputed || wouldWalk(prefix, glob, hints, partitionConfig, folderRange)) {
            List<PartitionFilterHint> partitionHints = partitionPruningHints(hints);
            PartitionPruningWalk.WalkResult walk;
            if (walkComputed) {
                walk = precomputedWalk;
            } else {
                AtomicReference<WalkDiagnostics> diagnosticsOut = new AtomicReference<>();
                // A limit error from the walk propagates, bounded or not: falling back to the flat listing
                // would drain the prefix the walk was there to avoid. A bounded walk stops at
                // max_discovered_files and marks the listing truncated, so it has nothing to throw.
                walk = PartitionPruningWalk.tryWalk(
                    provider,
                    prefix,
                    matcher,
                    nameFilter,
                    partitionHints,
                    maxDiscoveredFiles,
                    glob,
                    folderRange,
                    fileHints.isEmpty() ? null : fileHints::matches,
                    maxListedObjects,
                    maxDirectoryListings,
                    cancelled,
                    walkPathTemplate(partitionConfig),
                    partitionConfig.declaredTypes(),
                    extents.maxFiles(),
                    diagnosticsOut
                );
                walkDiagnostics = diagnosticsOut.get();
            }
            if (walk == null && (walkDiagnostics == null || walkDiagnostics.stopReason() != WalkDiagnostics.StopReason.FINISHED)) {
                if (walkDiagnostics != null) {
                    WalkDiagnostics withdrawn = walkDiagnostics;
                    logger.debug(() -> "Walk of [" + ExternalFailures.redactHttpUrl(pattern) + "] withdrew: " + withdrawn.describe());
                } else {
                    logger.debug("Walk of [{}] withdrew", ExternalFailures.redactHttpUrl(pattern));
                }
            }
            // An all-pruned walk keeps one inference-anchor file from a pruned folder. The row filter still
            // yields zero matching rows; the resolver needs the file to infer schema. A probe miss falls
            // through to the flat listing with the value filter still on — Stage 2 keeps one excluded file.
            if (walk != null && walk.matched().isEmpty()) {
                if (walk.truncated()) {
                    // Listed-objects overflow with no glob match. Fail closed so the user can raise the
                    // limit; a silent empty truncated listing looks like "no files".
                    if (walk.listed() > maxListedObjects) {
                        throw new ListedObjectsLimitException(walk.listed(), maxListedObjects, walkDiagnostics);
                    }
                    // Stopped with nothing kept (a zero discovery cap); a match may sit past it. Do not
                    // promote a stash or inference anchor, and do not suppress the value filter.
                    return emptyListing(pattern, null, true);
                }
                // _file.* rejected every glob match in surviving folders. Keep that stash — not a file
                // from a pruned directory, which would be the partition-all-pruned inference path.
                if (walk.fileKeepStash() != null && maxDiscoveredFiles > 0) {
                    List<StorageEntry> walked = new ArrayList<>(1);
                    walked.add(walk.fileKeepStash());
                    fileOrder.apply(walked);
                    List<String> walkNotices = new ArrayList<>();
                    PartitionMetadata walkedMetadata = detectPartitions(walked, partitionConfig, walkNotices::add);
                    if (walkPruningProven(walk.prunedColumns(), walkedMetadata) && walkTypesConsistent(walk, walkedMetadata)) {
                        throwIfCancelled(cancelled);
                        reserveRetained(memory, walked.size(), 0, true);
                        if (walk.excludedCount() > 0) {
                            logger.debug(
                                "{}",
                                exclusionNotice(
                                    walk.excludedCount(),
                                    walk.globKeptCount(),
                                    prefix.toString(),
                                    walk.excludedExample(),
                                    walk.excludedExampleEntry()
                                )
                            );
                        }
                        return new GenericFileList(walked, pattern, walkedMetadata, walkNotices);
                    }
                    // Walk pruning was not trusted. Do not re-apply the partition hint on the flat retry.
                    suppressValueFilter = true;
                } else if (fileOrder.equals(FileOrderConfig.DEFAULT) && walk.prunedColumns().isEmpty() == false && maxDiscoveredFiles > 0) {
                    StorageEntry anchor = findAnchor(
                        provider,
                        walk.prunedDirs(),
                        prefix,
                        matcher,
                        nameFilter,
                        fileHints,
                        walk.columnFullTypes().keySet(),
                        cancelled,
                        maxListedObjects,
                        null
                    );
                    if (anchor != null) {
                        List<String> walkNotices = new ArrayList<>();
                        PartitionMetadata detected = detectPartitions(List.of(anchor), partitionConfig, walkNotices::add);
                        if (walkPruningProven(walk.prunedColumns(), detected)) {
                            PartitionMetadata metadata = overlayWalkTypes(detected, walk.columnFullTypes());
                            if (metadata != null) {
                                metadata = metadata.valuedOver(fileListOf(List.of(anchor), pattern), partitionConfig);
                            }
                            throwIfCancelled(cancelled);
                            reserveRetained(memory, 1, 0, true);
                            return inferenceAnchorListing(List.of(anchor), pattern, metadata, walkNotices);
                        }
                    }
                }
            } else if (walk != null) {
                List<StorageEntry> walked = walk.matched();
                fileOrder.apply(walked);
                List<String> walkNotices = new ArrayList<>();
                PartitionMetadata walkedMetadata = detectPartitions(walked, partitionConfig, walkNotices::add);
                if (walkPruningProven(walk.prunedColumns(), walkedMetadata)) {
                    // A truncated sample can look narrower than folder-level types. Rejecting then
                    // suppressValueFilter prefix-drains unfiltered. Keep the walked sample instead.
                    if (walkTypesConsistent(walk, walkedMetadata) || walk.truncated()) {
                        // Prove the walk on the full matched set, then apply the file-set bound. Truncating first
                        // can hide a type-widening folder past the prefix and reject a correct walk, after which
                        // the bounded flat drain prefix-lists unfiltered.
                        boolean truncated = walk.truncated() || (extents.boundsFileSet() && walked.size() > extents.maxFiles());
                        if (extents.boundsFileSet() && walked.size() > extents.maxFiles()) {
                            walked = new ArrayList<>(walked.subList(0, extents.maxFiles()));
                            walkedMetadata = detectPartitions(walked, partitionConfig, ignored -> {});
                        }
                        // Overlay folder-level types only when the walk stopped early. A completed walk
                        // that is then sliced to maxFiles must keep the sample schema: later folders
                        // are outside partition_sample_size.
                        if (walk.truncated()) {
                            walkedMetadata = overlayWalkTypes(walkedMetadata, walk.columnFullTypes());
                        }
                        reserveRetained(memory, walked.size(), 0, true);
                        // globKeptCount is glob matches after exclusion, before _file.*, matching the flat path.
                        if (walk.excludedCount() > 0) {
                            String exclusionNotice = exclusionNotice(
                                walk.excludedCount(),
                                walk.globKeptCount(),
                                prefix.toString(),
                                walk.excludedExample(),
                                walk.excludedExampleEntry()
                            );
                            logger.debug("{}", exclusionNotice);
                            if (walked.isEmpty()) {
                                walkNotices.add(exclusionNotice);
                            }
                        }
                        return new GenericFileList(walked, pattern, walkedMetadata, walkNotices, truncated);
                    }
                    logger.debug(
                        "Walked listing of [{}] would narrow the type of partition column(s); re-listing flat",
                        ExternalFailures.redactHttpUrl(pattern)
                    );
                    suppressValueFilter = true;
                } else {
                    logger.debug(
                        "Walked listing of [{}] does not detect the pruned-on partition columns {}; re-listing flat",
                        ExternalFailures.redactHttpUrl(pattern),
                        walk.prunedColumns()
                    );
                    suppressValueFilter = true;
                }
            }
        }
        if (suppressValueFilter && walkDiagnostics != null) {
            walkDiagnostics = walkDiagnostics.withoutPrunedClaim();
        }

        // Value-filter before the discovery cap. A brace used to hide non-matching folders from this loop; without
        // it, counting them would trip max_discovered_files on files the query will not read. When the filter keeps
        // nothing, one excluded file is promoted as a schema-inference anchor if the prune is trusted. A truncated
        // page is not promoted; a match may sit past the bound. Files the value filter drops are held aside. The
        // walk's proven-column and type checks do not run when the
        // walk withdraws, so a kept subset can hide a stray (the column is file data) or narrow a type. Those files
        // go back. A closed range is then applied again, the same post-filter main already had — except on an
        // untrusted put-back or a rejected walk, where re-applying it would empty or re-prune the listing.
        PartitionValueFilter valueFilter = suppressValueFilter
            ? PartitionValueFilter.NONE
            : PartitionValueFilter.forGlob(glob, hints, partitionConfig, folderRange);

        // The folder post-filter runs in finishListing, over everything the drain kept, because it types a folder
        // level across the files it is given. Until then `matched` can hold files it will drop, and those must
        // neither fill the bound nor trip the discovery cap. So the drain counts only the files that pass it
        // when typed alone. That is a lower bound on what finishListing keeps: the pass drops a file only when
        // it is excluded both under the level's type and under its own. The files not counted stay in `matched`,
        // in listing order, and are reserved like the value-excluded files: both are held until the drain ends
        // and are bounded by `maxListedObjects`. A rejected walk keeps every file, so this count must not
        // pretend the post-filter will drop them.
        FolderPostFilter postFilter = suppressValueFilter ? FolderPostFilter.NONE : FolderPostFilter.forGlob(glob, hints, partitionConfig);
        String prefixStr = prefix.toString();
        ListingDrain drain = new ListingDrain(
            prefixStr,
            matcher,
            nameFilter,
            valueFilter,
            fileHints,
            postFilter,
            memory,
            cancelled,
            maxListedObjects,
            maxDiscoveredFiles,
            walkDiagnostics,
            0,
            0,
            0
        );

        // Set below, once the drain has stopped: true when it stopped at the file-set extent rather than exhausting.
        boolean truncated = false;
        // The literal run the pattern requires after the prefix. `patternPrefix` stops at the last separator
        // because that is the widest thing every provider lists; this is the rest, so a flat-namespace store can
        // exclude what this loop would otherwise drop. A provider that cannot narrow ignores it, and the filtering
        // below is unchanged either way.
        String namePrefix = storagePath.literalNamePrefix();
        try (StorageIterator iterator = provider.listObjects(prefix, namePrefix, recursive)) {
            // Files the listing keeps, not keys the store handed over: a selective glob lists its whole parent, so
            // counting keys made the bound a property of unrelated data sharing the prefix, and counting files a
            // value filter or a _file.* hint then drops made it a property of the folders that sort first. A bound
            // that fills with those has found nothing and has to keep going; stopping there used to be repaired
            // by listing again without the bound, which enumerates everything the hints match. Keys stay capped
            // by `maxListedObjects`, which is the setting for that.
            //
            // Tested before hasNext() because on S3 hasNext() fetches the next page, which reaching the bound would
            // then discard. So the bound marks the listing truncated without establishing more matches exist: a
            // dataset of exactly the extent is flagged truncated when it is not, costing it a cache entry and
            // saving every larger one a request. Cancel is the same: a keep-only check lets a sparse glob keep
            // issuing LIST pages after the query is gone.
            while (cancelled.getAsBoolean() == false && drain.keptFiles() < extents.maxFiles() && iterator.hasNext()) {
                drain.accept(iterator.next());
            }
        }
        truncated = drain.keptFiles() >= extents.maxFiles();

        return finishListing(
            pattern,
            prefixStr,
            glob,
            drain.matched,
            drain.valueExcluded,
            drain.valueExcludedAt,
            drain.fileHintAnchor,
            fileHints,
            drain.excludedCount,
            drain.globKeptCount,
            drain.excludedExample,
            drain.excludedExampleEntry,
            truncated,
            drain.reserved,
            suppressValueFilter ? null : hints,
            partitionConfig,
            maxDiscoveredFiles,
            fileOrder,
            memory,
            cancelled,
            walkDiagnostics,
            extents.maxFiles()
        );
    }

    /**
     * Turns what a drain kept into the listing: the exclusion notice, the value filter's proof check, the schema anchor,
     * the folder post-filters, the heap reservation and the partition detection. Shared by the flat drain and the
     * fan-out so the two cannot disagree about what a listing is; they differ only in how the entries were gathered.
     *
     * @param valueExcludedAt which positions the {@code valueExcluded} files held, in listing order, among those and {@code matched}
     * @param reserved how many of the retained entries the drain has already reserved heap for
     * @param maxFiles the file-set bound the drain ran under; {@code matched} may still hold files the folder
     *                 post-filter drops, which the drain counted against neither the bound nor {@code maxDiscoveredFiles}
     * @param drainTruncated whether the drain stopped at the bound rather than reading to the end of the pattern
     * @param hints {@code null} after a rejected walk: its re-list is the superset, which the closed-range pass would prune again
     */
    private static FileList finishListing(
        String pattern,
        String prefixStr,
        String glob,
        List<StorageEntry> matched,
        List<StorageEntry> valueExcluded,
        BitSet valueExcludedAt,
        @Nullable StorageEntry fileHintAnchor,
        FileMetadataFilter fileHints,
        int excludedCount,
        int globKeptCount,
        @Nullable String excludedExample,
        @Nullable String excludedExampleEntry,
        boolean drainTruncated,
        int reserved,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable WalkDiagnostics walk,
        int maxFiles
    ) {
        boolean truncated = drainTruncated;
        // The exclusion notice rides the listing only when this segment lists nothing, where the resolver's
        // "matched no files" error names it as the reason. A segment with files logs it and carries nothing.
        List<String> listingWarnings = new ArrayList<>();
        String exclusionNotice = null;
        if (excludedCount > 0) {
            exclusionNotice = exclusionNotice(excludedCount, globKeptCount, prefixStr, excludedExample, excludedExampleEntry);
            logger.debug("{}", exclusionNotice);
        }

        if (cancelled.getAsBoolean()) {
            throw new TaskCancelledException("listing cancelled");
        }
        // Only once the drain has stopped, and only when it kept something.
        // A data-column hint never binds a folder, so it is not something the kept files have to detect.
        boolean restoredUntrusted = false;
        if (valueExcluded.isEmpty() == false && matched.isEmpty() == false) {
            List<String> prunedColumns = observedPrunedColumns(matched, valueExcluded, partitionConfig, hints);
            if (prunedColumns.isEmpty() == false && valueFilterTrusted(matched, valueExcluded, partitionConfig, prunedColumns) == false) {
                logger.debug(
                    "Value-filtered listing of [{}] does not prove partition column(s) {}; keeping the filtered-out files",
                    ExternalFailures.redactHttpUrl(pattern),
                    prunedColumns
                );
                restoredUntrusted = true;
            }
        } else if (matched.isEmpty()
            && fileHintAnchor == null
            && valueExcluded.isEmpty() == false
            && truncated == false
            && maxDiscoveredFiles > 0) {
                List<String> prunedColumns = observedPrunedColumns(List.of(), valueExcluded, partitionConfig, hints);
                // valueFilterTrusted cannot run here: matched is empty so filteredMeta would be null.
                PartitionMetadata excludedMeta = detectPartitions(valueExcluded, partitionConfig, ignored -> {});
                boolean trusted = prunedColumns.isEmpty() == false && walkPruningProven(Set.copyOf(prunedColumns), excludedMeta);
                if (trusted) {
                    fileOrder.apply(valueExcluded);
                    List<StorageEntry> kept = new ArrayList<>(1);
                    StorageEntry stash = null;
                    for (StorageEntry candidate : valueExcluded) {
                        stash = addOrStashAnchor(candidate, fileHints, kept, stash, maxDiscoveredFiles, walk);
                        if (kept.isEmpty() == false) {
                            break;
                        }
                    }
                    StorageEntry anchor = kept.isEmpty() == false ? kept.get(0) : stash;
                    if (anchor != null) {
                        detectPartitions(List.of(anchor), partitionConfig, listingWarnings::add);
                        PartitionMetadata oneFile = excludedMeta.valuedOver(fileListOf(List.of(anchor), pattern), partitionConfig);
                        // The loop reserved the excluded buffer as it grew. Reservation is one-way, so this
                        // flush cannot drop it to 1; it only avoids charging another N on top.
                        // exclusionNotice rides empty listings only; an inference-anchor is not empty.
                        reserveRetained(memory, 1, reserved, true);
                        return inferenceAnchorListing(List.of(anchor), pattern, oneFile, listingWarnings);
                    }
                } else {
                    logger.debug(
                        "Value-filtered listing of [{}] does not prove partition column(s) {}; keeping the filtered-out files",
                        ExternalFailures.redactHttpUrl(pattern),
                        prunedColumns
                    );
                    restoredUntrusted = true;
                }
            }
        if (restoredUntrusted) {
            walk = walk == null ? null : walk.withoutPrunedClaim();
            // A rejected prune lists what no prune would have: the dropped files go back where the store listed them,
            // and a bound keeps the front of that. Past it a put-back would answer to max_discovered_files for files
            // a bounded listing was not asked for. Only a file the listing would return marks it truncated.
            assert valueExcludedAt.cardinality() == valueExcluded.size();
            List<StorageEntry> restored = new ArrayList<>(Math.min(maxFiles, matched.size() + valueExcluded.size()));
            Iterator<StorageEntry> kept = matched.iterator(), dropped = valueExcluded.iterator();
            for (int i = 0; kept.hasNext() || dropped.hasNext(); i++) {
                StorageEntry entry = valueExcludedAt.get(i) ? dropped.next() : kept.next();
                if (restored.size() < maxFiles) {
                    fileHintAnchor = addOrStashAnchor(entry, fileHints, restored, fileHintAnchor, maxDiscoveredFiles, walk);
                } else if (fileHints.matches(entry)) {
                    truncated = true;
                    break;
                }
            }
            matched = restored;
        }

        // Same truncated guard as the partition-value branch above. A listing that stopped short has not
        // seen the rest of the pattern; a match may sit past it. A bounded drain counts only the files it
        // keeps, so one that kept nothing read to the end and a genuine all-miss still promotes.
        if (matched.isEmpty() && fileHintAnchor != null && truncated == false && maxDiscoveredFiles > 0) {
            matched.add(fileHintAnchor);
        }

        if (matched.isEmpty()) {
            // FileList.EMPTY is a shared sentinel and cannot carry per-listing warnings. Litter-only
            // prefixes still need the exclusion text on a cacheable empty listing.
            // Carries `truncated` even when nothing matched: the shared EMPTY sentinel cannot hold it, so a
            // bounded empty listing takes the GenericFileList branch whether or not there are warnings.
            return emptyListing(pattern, exclusionNotice, truncated);
        }

        // The put-back restored files the closed-range pass would drop again.
        if (restoredUntrusted == false) {
            List<StorageEntry> inRange = withoutFoldersOutsideClosedRange(matched, hints, partitionConfig, glob);
            if (inRange.isEmpty() && truncated == false && maxDiscoveredFiles > 0) {
                // The whole pattern was read and the post-filter kept none of it. Same answer as a value filter
                // that excludes everything: one file for the schema, zero rows from the query's own filter.
                FileList anchored = postFilterInferenceAnchor(
                    matched,
                    pattern,
                    glob,
                    hints,
                    partitionConfig,
                    fileOrder,
                    memory,
                    reserved,
                    listingWarnings
                );
                if (anchored != null) {
                    return anchored;
                }
            }
            matched = inRange;
            if (matched.size() > maxFiles) {
                // Typed together, a wider folder type can keep files the drain did not count, even after it
                // read to the end. The bound is on what the listing returns, so it is a prefix again; without
                // this a sample that fits would answer to max_discovered_files for files it was not asked for.
                matched = new ArrayList<>(matched.subList(0, maxFiles));
                truncated = true;
            }
        }
        // The drain held this back for the files the post-filter was going to drop; what is left is the listing.
        checkDiscoveredFilesLimit(matched.size(), maxDiscoveredFiles, walk);
        if (matched.isEmpty()) {
            // A bound that then filters to nothing is still truncated. EMPTY cannot carry the flag, and caching
            // it as a complete empty listing would hide files past the bound that fall inside the range.
            return emptyListing(pattern, exclusionNotice, truncated);
        }

        // Charge the listing that is kept. valueExcluded was reserved as the drain grew; putting those files
        // into matched must not charge them a second time.
        reserveRetained(memory, matched.size(), reserved, true);

        fileOrder.apply(matched);

        // Every path kept, not a sample of them: ordinal-aligned partition metadata has to cover the listing it hangs off
        // (PartitionMetadata#coversFileCount) — a narrower sample would describe a listing that cannot be built.
        PartitionMetadata partitionMetadata = detectPartitions(matched, partitionConfig, listingWarnings::add);

        return new GenericFileList(matched, pattern, partitionMetadata, listingWarnings, truncated);
    }

    /**
     * One schema-inference file out of a complete listing the folder post-filter emptied, or {@code null} when the
     * prune is not proven: the files it dropped have to detect every pruned-on column as a partition column, the
     * same proof the value-excluded anchor in {@link #finishListing} asks for. Without it the empty listing stands.
     */
    @Nullable
    private static FileList postFilterInferenceAnchor(
        List<StorageEntry> dropped,
        String pattern,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        int reserved,
        List<String> listingWarnings
    ) {
        List<String> prunedColumns = observedPrunedColumns(
            List.of(),
            dropped,
            partitionConfig,
            folderPostFilterHints(hints, partitionConfig, glob)
        );
        PartitionMetadata droppedMeta = detectPartitions(dropped, partitionConfig, ignored -> {});
        if (prunedColumns.isEmpty() || walkPruningProven(Set.copyOf(prunedColumns), droppedMeta) == false) {
            return null;
        }
        fileOrder.apply(dropped);
        List<StorageEntry> anchor = List.of(dropped.get(0));
        detectPartitions(anchor, partitionConfig, listingWarnings::add);
        PartitionMetadata oneFile = droppedMeta.valuedOver(fileListOf(anchor, pattern), partitionConfig);
        // Reservation is one-way, so this cannot drop what the drain reserved; it only avoids charging on top.
        reserveRetained(memory, 1, reserved, true);
        return inferenceAnchorListing(anchor, pattern, oneFile, listingWarnings);
    }

    private static FileList emptyListing(String pattern, @Nullable String exclusionNotice, boolean truncated) {
        if (exclusionNotice == null && truncated == false) {
            return FileList.EMPTY;
        }
        return new GenericFileList(List.of(), pattern, null, exclusionNotice == null ? List.of() : List.of(exclusionNotice), truncated);
    }

    /**
     * Async counterpart of {@link #expandGlobWithRewriteFallback}. Uses the same two-step logic (narrow then
     * retry on empty) but chains the steps through {@link ActionListener} so the calling thread is not blocked
     * when fan-out or the async walk is active. Bounded walk-eligible globs with concurrency &gt; 1 list
     * directories on {@code fanOutExecutor}; the file-set bound is applied to the walked files. Callers
     * with no walk and no fan-out still see the flat drain run synchronously on the calling thread.
     */
    private static void expandGlobWithRewriteFallbackAsync(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        int keyRangeConcurrency
    ) {
        String effective = effectivePattern(pattern, hints, partitionConfig);
        boolean rewritten = effective.equals(pattern) == false;
        boolean bounded = extents.boundsFileSet();
        int leftover = remainingDirectoryListings(provider, maxDirectoryListings);
        if (provider instanceof DirectoryListingCounter && leftover <= 0) {
            listener.onResponse(FileList.EMPTY);
            return;
        }
        if (rewritten == false && bounded == false) {
            doExpandGlobAsync(
                pattern,
                provider,
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                ListingExtents.UNBOUNDED,
                memory,
                concurrency,
                isCancelled,
                fanOutExecutor,
                true,
                folderRange,
                leftover,
                keyRangeConcurrency,
                listener
            );
            return;
        }

        // Narrowed attempt first; on empty or IOException from the rewrite, retry without Hive narrowing.
        // TEMPLATE keeps the exact-string prefix (or surfaces the error) and never lists the original glob.
        final boolean finalRewritten = rewritten;
        final boolean keepExactPrefix = keepExactTemplatePrefix(partitionConfig);
        doExpandGlobAsync(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            true,
            folderRange,
            leftover,
            keyRangeConcurrency,
            ActionListener.wrap(narrowed -> {
                if (narrowed.isResolved() == false || narrowed.fileCount() > 0) {
                    listener.onResponse(narrowed);
                    return;
                }
                // Same rule as the synchronous fallback: only a Hive splice is retried, and a TEMPLATE empty
                // miss probes an inference anchor.
                // Blocking listObjects here, same as the walk callback in doExpandGlob. fanOutExecutor
                // (or DIRECT) is an ES thread, not an S3 SDK event loop.
                if (retryOriginalGlobOnEmpty(finalRewritten, partitionConfig) == false) {
                    try {
                        FileList anchored = narrowed.isTruncated()
                            ? null
                            : exactPrefixInferenceAnchor(
                                pattern,
                                effective,
                                provider,
                                hints,
                                partitionConfig,
                                nameFilter,
                                fileOrder,
                                memory,
                                isCancelled,
                                maxDiscoveredFiles,
                                maxListedObjects
                            );
                        listener.onResponse(anchored != null ? anchored : narrowed);
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                    return;
                }
                logger.debug(
                    () -> "Narrowed listing of ["
                        + ExternalFailures.redactHttpUrl(pattern)
                        + "] yielded no files; re-listing the original glob with the partition filter"
                );
                int retryLeftover = remainingDirectoryListings(provider, maxDirectoryListings);
                if (provider instanceof DirectoryListingCounter && retryLeftover <= 0) {
                    listener.onResponse(narrowed);
                    return;
                }
                doExpandGlobAsync(
                    pattern,
                    provider,
                    hints,
                    partitionConfig,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    nameFilter,
                    fileOrder,
                    extents,
                    memory,
                    concurrency,
                    isCancelled,
                    fanOutExecutor,
                    false,
                    folderRange,
                    retryLeftover,
                    keyRangeConcurrency,
                    listener
                );
            }, narrowFailure -> {
                // Local-filesystem missing prefix is empty, same as the sync path and same as S3. Other listing
                // IO still fails. Neither case lists the original glob.
                if (finalRewritten && keepExactPrefix && isMissingPrefix(narrowFailure)) {
                    // Blocking listObjects; same ES-thread contract as the empty-narrowed branch above.
                    try {
                        FileList anchored = exactPrefixInferenceAnchor(
                            pattern,
                            effective,
                            provider,
                            hints,
                            partitionConfig,
                            nameFilter,
                            fileOrder,
                            memory,
                            isCancelled,
                            maxDiscoveredFiles,
                            maxListedObjects
                        );
                        listener.onResponse(anchored != null ? anchored : FileList.EMPTY);
                    } catch (Exception e) {
                        listener.onFailure(e);
                    }
                    return;
                }
                // Only the rewrite can throw spuriously (a folder that does not exist on a local filesystem).
                // A bound cannot invent an IOException from a path that exists, so when it was the only narrowing
                // the error is the storage's own and is surfaced rather than retried.
                if (finalRewritten == false || keepExactPrefix || isMissingPrefix(narrowFailure) == false) {
                    listener.onFailure(narrowFailure);
                    return;
                }
                logger.debug(
                    () -> "Narrowed listing of ["
                        + ExternalFailures.redactHttpUrl(pattern)
                        + "] failed; re-listing without the narrowing that produced it",
                    narrowFailure
                );
                int retryLeftover = remainingDirectoryListings(provider, maxDirectoryListings);
                if (provider instanceof DirectoryListingCounter && retryLeftover <= 0) {
                    listener.onResponse(FileList.EMPTY);
                    return;
                }
                doExpandGlobAsync(
                    pattern,
                    provider,
                    hints,
                    partitionConfig,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    nameFilter,
                    fileOrder,
                    extents,
                    memory,
                    concurrency,
                    isCancelled,
                    fanOutExecutor,
                    false,
                    folderRange,
                    retryLeftover,
                    keyRangeConcurrency,
                    ActionListener.wrap(listener::onResponse, retryFailure -> {
                        retryFailure.addSuppressed(narrowFailure);
                        listener.onFailure(retryFailure);
                    })
                );
            })
        );
    }

    /**
     * Async counterpart of {@link #doExpandGlob}. Walk-eligible globs with concurrency &gt; 1 run
     * {@link PartitionPruningWalk#tryWalkAsync} on {@code fanOutExecutor} even when
     * {@link StorageProvider#listsInKeyOrder()} is false — the walk merges by slot, not by store key order.
     * A file-set bound does not skip that walk; {@link #doExpandGlob} keeps at most the bound. Concurrency 1
     * stays on the sequential walk inside {@link #doExpandGlob}.
     *
     * <p>After an async walk the rest of {@link #doExpandGlob} (anchor probe, flat fallback) runs on a
     * {@code fanOutExecutor} thread — {@code esql_external_io} / {@code metadataReadExecutor}. That pool
     * is for listing I/O; ThreadPool submission preserves thread context. The caller never joins the pool.
     *
     * <p>Prefix fan-out still needs key order, unbounded listing, and concurrency &gt; 1. Non-walk paths that
     * miss those gates complete synchronously on the calling thread via {@link #doExpandGlob}.
     *
     * <p>A glob with an active partition value filter still walks (or flat-drains) rather than prefix-fan-out:
     * the folder drains do not apply the value filter or re-list unfiltered for a schema anchor.
     */
    static void doExpandGlobAsync(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        boolean allowRewrite,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        ActionListener<FileList> listener
    ) {
        doExpandGlobAsync(
            pattern,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            extents,
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            allowRewrite,
            folderRange,
            maxDirectoryListings,
            0,
            listener
        );
    }

    static void doExpandGlobAsync(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        boolean allowRewrite,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        int keyRangeConcurrency,
        ActionListener<FileList> listener
    ) {
        // Fan-out is only beneficial when: unbounded, concurrency available, and the provider guarantees key order
        // (so concatenating per-prefix results reproduces the flat listing's ordering without a sort).
        boolean fanOutEligible = concurrency > 1 && extents.boundsFileSet() == false && provider.listsInKeyOrder();
        // Key-range splitting also applies to bounded listings with _file.* hints (checked below once fileHints
        // are resolved), so highly selective filters like _file.name == "missing" do not walk the entire bucket
        // serially after warm-start fails to fill the sample bound.
        boolean keyRangeEligible = keyRangeConcurrency > 1 && provider.listsInKeyOrder() && provider.supportsKeyRangeListing();

        String effectivePattern = allowRewrite ? effectivePattern(pattern, hints, partitionConfig) : pattern;
        StoragePath storagePath;
        try {
            storagePath = StoragePath.of(effectivePattern);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }

        // Walk is independent of prefix fan-out: it lists directories and merges by slot, so it does not
        // need listsInKeyOrder(). A file-set bound still walks (same gate as doExpandGlob). Concurrency 1
        // stays on the sequential walk inside doExpandGlob below.
        if (concurrency > 1 && storagePath.isPattern()) {
            GlobMatcher walkMatcher = new GlobMatcher(storagePath.globPart());
            if (walkMatcher.enumerateKeys(maxGlobExpansion) == null
                && wouldWalk(storagePath.patternPrefix(), storagePath.globPart(), hints, partitionConfig, folderRange)) {
                FileMetadataFilter walkFileHints = FileMetadataFilter.resolve(hints);
                AtomicReference<WalkDiagnostics> diagnosticsOut = new AtomicReference<>();
                PartitionPruningWalk.tryWalkAsync(
                    provider,
                    storagePath.patternPrefix(),
                    walkMatcher,
                    nameFilter,
                    partitionPruningHints(hints),
                    maxDiscoveredFiles,
                    storagePath.globPart(),
                    folderRange,
                    walkFileHints.isEmpty() ? null : walkFileHints::matches,
                    maxListedObjects,
                    maxDirectoryListings,
                    isCancelled,
                    concurrency,
                    fanOutExecutor,
                    new ActionListener<>() {
                        @Override
                        public void onResponse(PartitionPruningWalk.WalkResult walk) {
                            ActionListener.completeWith(
                                listener,
                                () -> doExpandGlob(
                                    pattern,
                                    provider,
                                    hints,
                                    partitionConfig,
                                    maxDiscoveredFiles,
                                    maxGlobExpansion,
                                    maxListedObjects,
                                    nameFilter,
                                    fileOrder,
                                    extents,
                                    memory,
                                    isCancelled,
                                    allowRewrite,
                                    folderRange,
                                    maxDirectoryListings,
                                    walk,
                                    true,
                                    diagnosticsOut.get()
                                )
                            );
                        }

                        @Override
                        public void onFailure(Exception e) {
                            // Limit errors included: no flat-listing fallback, same as the sequential walk.
                            listener.onFailure(e);
                        }
                    },
                    walkPathTemplate(partitionConfig),
                    partitionConfig.declaredTypes(),
                    extents.maxFiles(),
                    diagnosticsOut
                );
                return;
            }
        }

        if (fanOutEligible == false && keyRangeEligible == false) {
            ActionListener.completeWith(
                listener,
                () -> doExpandGlob(
                    pattern,
                    provider,
                    hints,
                    partitionConfig,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    nameFilter,
                    fileOrder,
                    extents,
                    memory,
                    isCancelled,
                    allowRewrite,
                    folderRange,
                    maxDirectoryListings
                )
            );
            return;
        }

        // Fan-out path: non-pattern and enumerable are cheaper as a sync drain.
        if (storagePath.isPattern() == false) {
            ActionListener.completeWith(
                listener,
                () -> doExpandGlob(
                    pattern,
                    provider,
                    hints,
                    partitionConfig,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    nameFilter,
                    fileOrder,
                    extents,
                    memory,
                    isCancelled,
                    allowRewrite,
                    folderRange,
                    maxDirectoryListings
                )
            );
            return;
        }

        GlobMatcher matcher = new GlobMatcher(storagePath.globPart());
        if (matcher.enumerateKeys(maxGlobExpansion) != null) {
            ActionListener.completeWith(
                listener,
                () -> doExpandGlob(
                    pattern,
                    provider,
                    hints,
                    partitionConfig,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    nameFilter,
                    fileOrder,
                    extents,
                    memory,
                    isCancelled,
                    allowRewrite,
                    folderRange,
                    maxDirectoryListings
                )
            );
            return;
        }

        // Fan-out: try to build slots for the parallel drain.
        StoragePath prefix = storagePath.patternPrefix();
        boolean recursive = matcher.needsRecursion();
        FileMetadataFilter fileHints = FileMetadataFilter.resolve(hints);

        // Count objects seen during slot construction so fan-out drains start from a correct baseline.
        AtomicInteger sharedListedCount = new AtomicInteger();
        List<Slot> slots = null;
        // The folder drain does not apply the partition value filter (nor re-list unfiltered for a schema anchor),
        // so an active value filter keeps the flat listing, which does both. Nor does fanning out buy anything for a
        // glob that does not descend: the flat listing is then one request for the prefix.
        boolean valueFilterActive = PartitionValueFilter.forGlob(
            storagePath.globPart(),
            hints,
            partitionConfig,
            folderRange
        ) != PartitionValueFilter.NONE;
        try {
            if (fanOutEligible && valueFilterActive == false && recursive) {
                slots = buildSlots(provider, prefix, matcher, FAN_OUT_SLOT_BUDGET, sharedListedCount);
            }
        } catch (IOException e) {
            logger.debug(
                "Prefix fan-out for [{}] could not build slots; falling back to flat listing",
                ExternalFailures.redactHttpUrl(pattern),
                e
            );
        }

        // buildSlots yields either no folder slots (files only: the slots are the whole listing, so reuse them rather
        // than listing the prefix again) or at least two.
        if (slots != null) {
            try {
                checkListedObjectsLimit(sharedListedCount.get(), maxListedObjects);
            } catch (Exception e) {
                listener.onFailure(e);
                return;
            }
            fanOutAsync(
                pattern,
                storagePath.globPart(),
                prefix.toString(),
                provider,
                matcher,
                nameFilter,
                slots,
                null,
                hints,
                fileHints,
                maxDiscoveredFiles,
                maxListedObjects,
                recursive,
                partitionConfig,
                fileOrder,
                concurrency,
                keyRangeConcurrency,
                memory,
                isCancelled,
                captureListingContext(fanOutExecutor),
                listener,
                sharedListedCount,
                new AtomicInteger(),
                Integer.MAX_VALUE
            );
        } else if (keyRangeEligible
            && (extents.boundsFileSet() == false || (fileHints.isEmpty() == false && extents.maxFiles() < maxDiscoveredFiles))
            && valueFilterActive == false) {
                // Async-only key-range rail: all synchronous entry points stay serial so esql_external_io
                // threads never join their own fan-out and InFlightCache keeps sync/async flights isolated.
                keyRangeExpandAsync(
                    pattern,
                    storagePath.globPart(),
                    prefix,
                    storagePath.literalNamePrefix(),
                    provider,
                    matcher,
                    nameFilter,
                    hints,
                    fileHints,
                    maxDiscoveredFiles,
                    maxGlobExpansion,
                    maxListedObjects,
                    recursive,
                    partitionConfig,
                    fileOrder,
                    extents,
                    memory,
                    keyRangeConcurrency,
                    isCancelled,
                    captureListingContext(fanOutExecutor),
                    allowRewrite,
                    folderRange,
                    maxDirectoryListings,
                    listener
                );
            } else {
                // Slots unavailable (listChildren unsupported, budget exhausted, or a value filter): use the flat drain.
                ActionListener.completeWith(
                    listener,
                    () -> doExpandGlob(
                        pattern,
                        provider,
                        hints,
                        partitionConfig,
                        maxDiscoveredFiles,
                        maxGlobExpansion,
                        maxListedObjects,
                        nameFilter,
                        fileOrder,
                        extents,
                        memory,
                        isCancelled,
                        allowRewrite,
                        folderRange,
                        maxDirectoryListings
                    )
                );
            }
    }

    /**
     * Descends from {@code root} via {@link StorageProvider#listChildren} to produce the slot list for
     * parallel fan-out. Single-directory levels are tunnelled through (collecting any files alongside them as
     * {@link Slot.File} entries). The first level with more than one directory yields one {@link Slot.Folder}
     * per directory, interleaved with {@link Slot.File} entries at the same level in provider listing order.
     *
     * <p>Returns {@code null} when the provider does not support {@code listChildren} (it returned null),
     * when the budget is exhausted, or when the root has only files (no directories). The caller falls back
     * to the flat drain in all these cases.
     *
     * <p>A directory the pattern cannot match is not given a slot, and that is what keeps the fan-out's cost a
     * property of the glob rather than of the prefix it happens to sit under. One slot is one {@code listObjects},
     * so enumerating every child of the pattern prefix means a selective glob pays a request per sibling it can
     * never match: {@code patternPrefix} cuts at the last {@code /} before the first metacharacter, so
     * {@code date=2024-01-0*} roots at the parent of every date partition the dataset has ever had. Nine matching
     * folders under four thousand cost four thousand requests to answer, where the flat drain this fan-out is meant
     * to beat would have paged the same keys in a fraction of that. Skipping them is sound rather than an
     * approximation — {@code couldContainMatch} excludes a directory only when the pattern excludes it at its own
     * depth, and then no key beneath it is addressable by the pattern at any depth.
     */
    @Nullable
    private static List<Slot> buildSlots(
        StorageProvider provider,
        StoragePath root,
        GlobMatcher matcher,
        int budget,
        AtomicInteger listedCount
    ) throws IOException {
        List<Slot> prefixFileSlots = new ArrayList<>();
        String rootPrefixStr = root.toString();
        StoragePath current = root;
        int remaining = budget;
        while (remaining > 0) {
            remaining--;
            StorageChildren children = provider.listChildren(current, PartitionPruningWalk.MAX_LISTED_CHILDREN);
            if (children == null) {
                // Provider does not support listChildren
                return null;
            }
            // Only objects count toward the cap: a folder is a prefix, which the flat listing never sees as a key.
            listedCount.addAndGet(children.files().size());
            List<StorageEntry> files = children.files();
            List<StoragePath> dirs = matchableDirectories(children.directories(), rootPrefixStr, matcher);

            if (dirs.isEmpty()) {
                // No subdirectories: files here are the entire listing at this prefix.
                // Return them as File slots so the caller can skip the redundant flat LIST.
                for (StorageEntry f : files) {
                    prefixFileSlots.add(new Slot.File(f));
                }
                // Files collected from the ancestors tunnelled through sort anywhere relative to this level's.
                prefixFileSlots.sort(GlobExpander::compareSlotKeys);
                return prefixFileSlots;
            }

            if (dirs.size() == 1) {
                // Single-child tunnel: collect files and descend.
                for (StorageEntry f : files) {
                    prefixFileSlots.add(new Slot.File(f));
                }
                current = dirs.get(0);
                continue;
            }

            // Multiple directories: build the final slot list by merging all three sequences in key order.
            // prefixFileSlots are files from ancestor levels (tunnel-through) whose paths may sort anywhere
            // relative to the current-level dirs, so a sort over all entries gives correct flat-listing order.
            List<Slot> slots = new ArrayList<>(prefixFileSlots.size() + files.size() + dirs.size());
            slots.addAll(prefixFileSlots);
            for (StorageEntry f : files) {
                slots.add(new Slot.File(f));
            }
            for (StoragePath d : dirs) {
                slots.add(new Slot.Folder(d, slotNamePrefix(d, rootPrefixStr, matcher)));
            }
            slots.sort(GlobExpander::compareSlotKeys);
            return slots;
        }
        // Budget exhausted
        return null;
    }

    /**
     * The subset of {@code dirs} the pattern could match something under, each tested at its own depth below
     * {@code rootPrefix}. Returns {@code dirs} itself when none was excluded, so the common case of a glob that
     * matches its whole prefix allocates nothing.
     */
    private static List<StoragePath> matchableDirectories(List<StoragePath> dirs, String rootPrefixStr, GlobMatcher matcher) {
        List<StoragePath> matchable = null;
        for (int i = 0; i < dirs.size(); i++) {
            StoragePath dir = dirs.get(i);
            if (couldContainMatch(dir, rootPrefixStr, matcher)) {
                if (matchable != null) {
                    matchable.add(dir);
                }
            } else if (matchable == null) {
                matchable = new ArrayList<>(dirs.subList(0, i));
            }
        }
        return matchable == null ? dirs : matchable;
    }

    /**
     * Relativises {@code dir} against {@code rootPrefixStr} and strips a trailing {@code '/'}. Returns
     * {@code null} when {@code dir} does not sit under {@code rootPrefixStr}.
     */
    @Nullable
    private static String relativizeDir(StoragePath dir, String rootPrefixStr) {
        String dirPath = dir.toString();
        if (dirPath.startsWith(rootPrefixStr) == false) {
            return null;
        }
        String relative = dirPath.substring(rootPrefixStr.length());
        // Every provider here strips the separator a store's own listing puts on a directory before building the
        // path, so this normalizes a spelling the interface permits rather than one any of them returns. Kept
        // because its absence does not cost a request: the separator would split into a trailing empty segment
        // that no pattern segment matches, excluding every directory and returning no files.
        if (relative.endsWith("/")) {
            relative = relative.substring(0, relative.length() - 1);
        }
        return relative;
    }

    /**
     * Whether {@code dir} is worth a slot. Keeps it whenever its path does not sit under the listing prefix, which
     * is the same case the flat drain handles defensively: without the prefix there is no depth to test the pattern
     * at, and skipping on a path nobody could relativise would drop files rather than requests.
     */
    private static boolean couldContainMatch(StoragePath dir, String rootPrefixStr, GlobMatcher matcher) {
        String relative = relativizeDir(dir, rootPrefixStr);
        return relative == null || matcher.couldContainMatch(relative);
    }

    /**
     * The literal prefix every matching key immediately under {@code dir} must start with, or {@code ""} when
     * {@code dir} cannot be relativised or its depth has no guaranteed literal prefix (e.g. a wildcard or
     * {@code **} at or before that depth).
     */
    private static String slotNamePrefix(StoragePath dir, String rootPrefixStr, GlobMatcher matcher) {
        String relative = relativizeDir(dir, rootPrefixStr);
        return relative == null || relative.isEmpty() ? "" : matcher.literalPrefixForDirectory(relative);
    }

    /**
     * Orders slots as the provider orders the keys they stand for: a file by its key, a folder by its prefix and the
     * separator, since every key under the folder sorts together right there. Object stores order keys by UTF-8 bytes,
     * which is code point order, not the UTF-16 order of {@link String#compareTo}: they differ between a supplementary
     * character and one in the range above the surrogates.
     */
    private static int compareSlotKeys(Slot a, Slot b) {
        return compareByCodePoint(slotKey(a), slotKey(b));
    }

    private static String slotKey(Slot slot) {
        return switch (slot) {
            case Slot.File file -> file.entry().path().toString();
            case Slot.Folder folder -> folder.prefix().toString() + StoragePath.PATH_SEPARATOR;
            case Slot.Range range -> range.startAfter();
        };
    }

    private static int compareByCodePoint(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int ca = a.codePointAt(i);
            int cb = b.codePointAt(j);
            if (ca != cb) {
                return Integer.compare(ca, cb);
            }
            i += Character.charCount(ca);
            j += Character.charCount(cb);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }

    /**
     * Processes one pre-materialised {@link StorageEntry} (from the {@code listChildren} descent) through the
     * same per-entry rules as the flat drain. No I/O; runs inline.
     */
    private static SlotResult processFileEntry(
        StorageEntry entry,
        String rootPrefixStr,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        FileMetadataFilter fileHints,
        FolderPostFilter postFilter,
        int maxDiscoveredFiles,
        AtomicInteger sharedKeptCount
    ) {
        String entryPath = entry.path().toString();
        String relativePath = entryPath.startsWith(rootPrefixStr) ? entryPath.substring(rootPrefixStr.length()) : entry.path().objectName();
        if (relativePath.isEmpty() || relativePath.endsWith("/")) {
            return SlotResult.empty();
        }
        if (matcher.matches(relativePath)) {
            String excludedBy = nameFilter.excludedBy(relativePath);
            if (excludedBy == null) {
                if (fileHints.isEmpty() || fileHints.matches(entry)) {
                    if (postFilter.dropsAlone(entry) == false) {
                        checkDiscoveredFilesLimit(sharedKeptCount.incrementAndGet(), maxDiscoveredFiles);
                    }
                    return new SlotResult(new ArrayList<>(List.of(entry)), null, 0, 1, null, null);
                } else {
                    // Filtered by _file.* hint: stash as anchor (not a kept entry).
                    return new SlotResult(new ArrayList<>(), entry, 0, 1, null, null);
                }
            } else {
                return new SlotResult(new ArrayList<>(), null, 1, 0, relativePath, excludedBy);
            }
        }
        return SlotResult.empty();
    }

    /**
     * Captures ambient planning, cache-insertion, and retry-cancellation thread-locals from the
     * calling thread and re-activates them on every task submitted to {@code fanOutExecutor} while
     * preserving {@link org.elasticsearch.common.util.concurrent.AbstractRunnable} identity.
     */
    private static Executor captureListingContext(Executor fanOutExecutor) {
        ExternalPlanningIo planningIo = ExternalPlanningIo.current();
        CacheInsertionObserver cacheObserver = CacheInsertionObserver.current();
        List<Releasable> cancelHooks = StorageRetryCancellation.currentCancelHooks();
        if (planningIo == null && cacheObserver == null && cancelHooks == null) {
            return fanOutExecutor;
        }
        return ExternalIoExecutors.preserving(fanOutExecutor, command -> {
            try (
                Releasable ignoredIo = ExternalPlanningIo.activate(planningIo);
                Releasable ignoredCache = CacheInsertionObserver.activate(cacheObserver)
            ) {
                StorageRetryCancellation.callWithCancelHooks(cancelHooks, () -> {
                    command.run();
                    return null;
                });
            }
        });
    }

    /**
     * Accumulates entries from a slot or warm-start page using the exact filtering, limit, and
     * request-breaker rules of the flat drain.
     */
    private static final class SlotAccumulator {
        static final int ACCEPT_CONTINUE = 0;
        static final int ACCEPT_SLICE_CAP = 1;
        static final int ACCEPT_OBSOLETE = 2;

        private final String rootPrefixStr;
        private final GlobMatcher matcher;
        private final ExclusionConfig.NameFilter nameFilter;
        private final FileMetadataFilter fileHints;
        private final FolderPostFilter postFilter;
        private final int maxDiscoveredFiles;
        private final int maxListedObjects;
        private final int maxSliceKept;
        private final AtomicInteger sharedListedCount;
        private final AtomicInteger sharedKeptCount;
        @Nullable
        private final AtomicInteger sliceListed;
        @Nullable
        private final AtomicInteger sliceKept;
        @Nullable
        private final AtomicInteger sliceTargetKept;
        private final PlanningMemory memory;

        private final List<StorageEntry> localMatched = new ArrayList<>();
        private int reserved;
        private int localListed;
        private int localKept;
        @Nullable
        private int[] listedAtKept;
        private StorageEntry fileHintAnchor;
        private int excludedCount;
        private int globKeptCount;
        private String excludedExample;
        private String excludedExampleEntry;

        SlotAccumulator(
            String rootPrefixStr,
            GlobMatcher matcher,
            ExclusionConfig.NameFilter nameFilter,
            FileMetadataFilter fileHints,
            FolderPostFilter postFilter,
            int maxDiscoveredFiles,
            int maxListedObjects,
            AtomicInteger sharedListedCount,
            AtomicInteger sharedKeptCount,
            PlanningMemory memory
        ) {
            this(
                rootPrefixStr,
                matcher,
                nameFilter,
                fileHints,
                postFilter,
                maxDiscoveredFiles,
                maxListedObjects,
                Integer.MAX_VALUE,
                sharedListedCount,
                sharedKeptCount,
                null,
                null,
                null,
                memory
            );
        }

        SlotAccumulator(
            String rootPrefixStr,
            GlobMatcher matcher,
            ExclusionConfig.NameFilter nameFilter,
            FileMetadataFilter fileHints,
            FolderPostFilter postFilter,
            int maxDiscoveredFiles,
            int maxListedObjects,
            int maxSliceKept,
            AtomicInteger sharedListedCount,
            AtomicInteger sharedKeptCount,
            @Nullable AtomicInteger sliceListed,
            @Nullable AtomicInteger sliceKept,
            @Nullable AtomicInteger sliceTargetKept,
            PlanningMemory memory
        ) {
            this.rootPrefixStr = rootPrefixStr;
            this.matcher = matcher;
            this.nameFilter = nameFilter;
            this.fileHints = fileHints;
            this.postFilter = postFilter;
            this.maxDiscoveredFiles = maxDiscoveredFiles;
            this.maxListedObjects = maxListedObjects;
            this.maxSliceKept = maxSliceKept;
            this.sharedListedCount = sharedListedCount;
            this.sharedKeptCount = sharedKeptCount;
            this.sliceListed = sliceListed;
            this.sliceKept = sliceKept;
            this.sliceTargetKept = sliceTargetKept;
            this.memory = memory;
            this.listedAtKept = maxSliceKept < Integer.MAX_VALUE ? new int[Math.min(maxSliceKept + 1, 256)] : null;
        }

        private void recordListedAtKept(int keptIndex, int listedCount) {
            if (listedAtKept == null) {
                return;
            }
            if (keptIndex >= listedAtKept.length) {
                int newLen = (int) Math.min((long) maxSliceKept + 1L, Math.max((long) keptIndex + 1L, (long) listedAtKept.length * 2L));
                listedAtKept = Arrays.copyOf(listedAtKept, newLen);
            }
            listedAtKept[keptIndex] = listedCount;
        }

        int localListed() {
            return localListed;
        }

        int localKept() {
            return localKept;
        }

        @Nullable
        int[] listedAtKept() {
            return listedAtKept == null ? null : Arrays.copyOf(listedAtKept, Math.min(localKept + 1, listedAtKept.length));
        }

        void accept(StorageEntry entry) {
            checkListedObjectsLimit(sharedListedCount.incrementAndGet(), maxListedObjects);
            localListed++;
            if (sliceListed != null) {
                sliceListed.set(localListed);
            }
            String entryPath = entry.path().toString();
            String relativePath = entryPath.startsWith(rootPrefixStr)
                ? entryPath.substring(rootPrefixStr.length())
                : entry.path().objectName();
            if (relativePath.isEmpty() || relativePath.endsWith("/")) {
                return;
            }
            if (matcher.matches(relativePath)) {
                String excludedBy = nameFilter.excludedBy(relativePath);
                if (excludedBy == null) {
                    globKeptCount++;
                    if (fileHints.isEmpty() || fileHints.matches(entry)) {
                        localMatched.add(entry);
                        // Reserved as the drain grows, as the flat listing does, so a dataset too large for the node
                        // trips partway through rather than after the list exists.
                        reserved = reserveRetained(memory, localMatched.size(), reserved, false);
                        if (postFilter.dropsAlone(entry) == false) {
                            checkDiscoveredFilesLimit(sharedKeptCount.incrementAndGet(), maxDiscoveredFiles);
                            localKept++;
                            recordListedAtKept(localKept, localListed);
                            if (sliceKept != null) {
                                sliceKept.set(localKept);
                            }
                        }
                    } else {
                        fileHintAnchor = fileHintAnchor != null ? fileHintAnchor : entry;
                    }
                } else {
                    excludedCount++;
                    if (excludedExample == null) {
                        excludedExample = relativePath;
                        excludedExampleEntry = excludedBy;
                    }
                }
            }
        }

        void acceptAll(List<StorageEntry> entries, BooleanSupplier isCancelled) {
            for (StorageEntry entry : entries) {
                if (isCancelled.getAsBoolean()) {
                    throw new TaskCancelledException("listing cancelled");
                }
                accept(entry);
            }
        }

        int acceptAllBounded(List<StorageEntry> entries, BooleanSupplier isCancelled, BooleanSupplier isObsolete) {
            if (localKept >= maxSliceKept || (sliceTargetKept != null && localKept >= sliceTargetKept.get())) {
                return ACCEPT_SLICE_CAP;
            }
            for (StorageEntry entry : entries) {
                if (isObsolete.getAsBoolean()) {
                    return ACCEPT_OBSOLETE;
                }
                if (isCancelled.getAsBoolean()) {
                    throw new TaskCancelledException("listing cancelled");
                }
                accept(entry);
                if (localKept >= maxSliceKept || (sliceTargetKept != null && localKept >= sliceTargetKept.get())) {
                    return ACCEPT_SLICE_CAP;
                }
            }
            return ACCEPT_CONTINUE;
        }

        SlotResult finish(BooleanSupplier isCancelled) {
            if (isCancelled.getAsBoolean()) {
                throw new TaskCancelledException("listing cancelled");
            }
            reserveRetained(memory, localMatched.size(), reserved, true);
            return new SlotResult(localMatched, fileHintAnchor, excludedCount, globKeptCount, excludedExample, excludedExampleEntry);
        }
    }

    /**
     * Drains a single folder prefix via {@link StorageProvider#listObjects}, applying the same per-entry rules
     * as the flat drain. Checks cancellation before each {@code hasNext()} so retry backoff inside the iterator
     * is not started after cancellation.
     */
    private static SlotResult drainFolderSlot(
        StoragePath drainPrefix,
        String namePrefix,
        String rootPrefixStr,
        StorageProvider provider,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        FileMetadataFilter fileHints,
        FolderPostFilter postFilter,
        int maxDiscoveredFiles,
        int maxListedObjects,
        boolean recursive,
        AtomicInteger sharedListedCount,
        AtomicInteger sharedKeptCount,
        PlanningMemory memory,
        BooleanSupplier isCancelled
    ) throws IOException {
        SlotAccumulator accumulator = new SlotAccumulator(
            rootPrefixStr,
            matcher,
            nameFilter,
            fileHints,
            postFilter,
            maxDiscoveredFiles,
            maxListedObjects,
            sharedListedCount,
            sharedKeptCount,
            memory
        );
        try (StorageIterator iterator = provider.listObjects(drainPrefix, namePrefix, recursive)) {
            while (isCancelled.getAsBoolean() == false && iterator.hasNext()) {
                accumulator.accept(iterator.next());
            }
        }
        return accumulator.finish(isCancelled);
    }

    private static SlotResult drainRangeSlot(
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String startAfter,
        @Nullable String endInclusive,
        String rootPrefixStr,
        StorageProvider provider,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        FileMetadataFilter fileHints,
        FolderPostFilter postFilter,
        int maxDiscoveredFiles,
        int maxListedObjects,
        AtomicInteger sharedListedCount,
        AtomicInteger sharedKeptCount,
        PlanningMemory memory,
        BooleanSupplier isCancelled
    ) throws IOException {
        SlotAccumulator accumulator = new SlotAccumulator(
            rootPrefixStr,
            matcher,
            nameFilter,
            fileHints,
            postFilter,
            maxDiscoveredFiles,
            maxListedObjects,
            sharedListedCount,
            sharedKeptCount,
            memory
        );
        String token = null;
        do {
            if (isCancelled.getAsBoolean()) {
                throw new TaskCancelledException("listing cancelled");
            }
            StorageProvider.ListingPage page = provider.listObjectsRangePage(
                dir,
                namePrefix,
                recursive,
                startAfter,
                endInclusive,
                0,
                token
            );
            if (page == null) {
                throw new KeyRangeUnsupportedException("Provider returned null for listObjectsRangePage");
            }
            // Providers apply two-sided UTF-8 trim before returning page entries, so counting here
            // counts only entries inside (startAfter, endInclusive].
            accumulator.acceptAll(page.entries(), isCancelled);
            token = page.nextToken();
        } while (token != null);
        return accumulator.finish(isCancelled);
    }

    /**
     * Tracks bytes reserved against {@code delegate} during a speculative parallel attempt so a
     * retry fallback can reuse those non-refundable bytes instead of double-charging the breaker.
     * Refundable {@link #reservePage(long)} leases delegate directly and are never added to
     * {@code totalReserved}, so already-refunded slice charges can never be reused as fallback credit.
     */
    private static final class CreditPlanningMemory implements PlanningMemory {
        private final PlanningMemory delegate;
        private final AtomicLong totalReserved = new AtomicLong();
        private final AtomicLong credit = new AtomicLong();

        CreditPlanningMemory(PlanningMemory delegate) {
            this.delegate = delegate;
        }

        @Override
        public void reserve(long bytes) {
            if (bytes <= 0) {
                return;
            }
            while (true) {
                long available = credit.get();
                if (available <= 0) {
                    delegate.reserve(bytes);
                    totalReserved.addAndGet(bytes);
                    return;
                }
                long consume = Math.min(available, bytes);
                if (credit.compareAndSet(available, available - consume)) {
                    long remainder = bytes - consume;
                    if (remainder > 0) {
                        delegate.reserve(remainder);
                        totalReserved.addAndGet(remainder);
                    }
                    return;
                }
            }
        }

        @Override
        public Releasable reservePage(long bytes) {
            if (bytes <= 0) {
                return () -> {};
            }
            Releasable lease = delegate.reservePage(bytes);
            AtomicBoolean closed = new AtomicBoolean();
            return () -> {
                if (closed.compareAndSet(false, true)) {
                    lease.close();
                }
            };
        }

        /** Moves non-refundable bytes reserved during the discarded parallel attempt into credit for the fallback. */
        void creditReservedForFallback() {
            credit.set(totalReserved.get());
        }
    }

    /**
     * Tracks page-scoped reservations for a single speculative bounded slice so bytes can be
     * refunded immediately if an earlier key-ordered prefix satisfies {@code maxFiles}.
     */
    private static final class SlicePlanningMemory implements PlanningMemory, Releasable {
        private final PlanningMemory delegate;
        private final List<Releasable> leases = new ArrayList<>();
        private final AtomicBoolean closed = new AtomicBoolean();

        SlicePlanningMemory(PlanningMemory delegate) {
            this.delegate = delegate;
        }

        @Override
        public void reserve(long bytes) {
            if (bytes <= 0) {
                return;
            }
            leases.add(delegate.reservePage(bytes));
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                Releasables.closeWhileHandlingException(leases.toArray(Releasable[]::new));
                leases.clear();
            }
        }
    }

    /** Context shared across warm-start, probes, range fan-out, and sticky serial fallback. */
    private record KeyRangeRequest(
        String pattern,
        String glob,
        StoragePath prefix,
        String namePrefix,
        String rootPrefixStr,
        StorageProvider provider,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        FileMetadataFilter fileHints,
        FolderPostFilter postFilter,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxListedObjects,
        boolean recursive,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        SlotResult warmResult,
        String warmNextToken,
        int warmListedBaseline,
        int warmKeptBaseline,
        int maxFiles,
        ActionListener<FileList> listener
    ) {
        void fallbackToSerial(PlanningMemory fallbackMemory) {
            drainSerialFromWarmStart(this, fallbackMemory);
        }

        void onKeyRangeUnsupported(Exception failure, @Nullable CreditPlanningMemory attemptMemory) {
            if (failure instanceof KeyRangeUnsupportedException) {
                logger.debug(
                    "Key-range listing unsupported for [{}]; falling back to serial pagination",
                    ExternalFailures.redactHttpUrl(pattern),
                    failure
                );
                if (attemptMemory != null) {
                    attemptMemory.creditReservedForFallback();
                    fallbackToSerial(attemptMemory);
                } else {
                    fallbackToSerial(memory);
                }
            } else {
                listener.onFailure(failure);
            }
        }
    }

    /** Concatenates {@code leadingResult} (if non-null) and {@code results} in iteration order. */
    private static SlotResult mergeSlotResults(@Nullable SlotResult leadingResult, Iterable<SlotResult> results) {
        int totalMatched = leadingResult != null ? leadingResult.matched().size() : 0;
        for (SlotResult r : results) {
            if (r != null) {
                totalMatched += r.matched().size();
            }
        }
        List<StorageEntry> allMatched = new ArrayList<>(totalMatched);
        StorageEntry mergedAnchor = leadingResult != null ? leadingResult.fileHintAnchor() : null;
        int mergedExcluded = leadingResult != null ? leadingResult.excludedCount() : 0;
        int mergedKept = leadingResult != null ? leadingResult.globKeptCount() : 0;
        String mergedExcludedExample = leadingResult != null ? leadingResult.excludedExample() : null;
        String mergedExcludedExampleEntry = leadingResult != null ? leadingResult.excludedExampleEntry() : null;
        if (leadingResult != null) {
            allMatched.addAll(leadingResult.matched());
        }
        for (SlotResult r : results) {
            if (r != null) {
                allMatched.addAll(r.matched());
                if (mergedAnchor == null) {
                    mergedAnchor = r.fileHintAnchor();
                }
                mergedExcluded += r.excludedCount();
                mergedKept += r.globKeptCount();
                if (mergedExcludedExample == null) {
                    mergedExcludedExample = r.excludedExample();
                    mergedExcludedExampleEntry = r.excludedExampleEntry();
                }
            }
        }
        return new SlotResult(allMatched, mergedAnchor, mergedExcluded, mergedKept, mergedExcludedExample, mergedExcludedExampleEntry);
    }

    private static SlotResult mergeSlotResults(@Nullable SlotResult leadingResult, AtomicReferenceArray<SlotResult> results) {
        List<SlotResult> list = new ArrayList<>(results.length());
        for (int i = 0; i < results.length(); i++) {
            list.add(results.get(i));
        }
        return mergeSlotResults(leadingResult, list);
    }

    /**
     * Async-only coordinator for key-range listing:
     * <ol>
     *   <li>Reads up to 2 serial pages via {@code listObjectsPage}; if exhausted, finishes with 0 extra requests.</li>
     *   <li>Finds the global split position via bounded stride-refined {@code MaxKeys=1} probes.</li>
     *   <li>Runs 1 parallel upper-anchor round ({@code <= 16} probes) at that split position.</li>
     *   <li>Builds contiguous mixed-radix {@link Slot.Range} slices plus an unbounded tail and drains them
     *       through {@link #fanOutAsync}.</li>
     * </ol>
     * Any {@link KeyRangeUnsupportedException} during probes or slices triggers a sticky serial fallback from
     * the warm-start continuation token with zero duplicate or missed keys.
     */
    private static void keyRangeExpandAsync(
        String pattern,
        String glob,
        StoragePath prefix,
        String namePrefix,
        StorageProvider provider,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        @Nullable List<PartitionFilterHint> hints,
        FileMetadataFilter fileHints,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        boolean recursive,
        PartitionConfig partitionConfig,
        FileOrderConfig fileOrder,
        ListingExtents extents,
        PlanningMemory memory,
        int keyRangeConcurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        boolean allowRewrite,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings,
        ActionListener<FileList> listener
    ) {
        String rootPrefixStr = prefix.toString();
        String keyPrefix = KeyRangeSplitter.listingKeyPrefix(prefix, namePrefix);
        FolderPostFilter postFilter = FolderPostFilter.forGlob(glob, hints, partitionConfig);

        // Warm-start runs on fanOutExecutor so the caller thread never blocks on network I/O.
        runOnExecutor(fanOutExecutor, listener, () -> {
            if (isCancelled.getAsBoolean()) {
                listener.onFailure(new TaskCancelledException("listing cancelled"));
                return;
            }
            StorageProvider.ListingPage page1 = provider.listObjectsPage(prefix, namePrefix, recursive, null);
            if (page1 == null) {
                listener.onResponse(
                    doExpandGlob(
                        pattern,
                        provider,
                        hints,
                        partitionConfig,
                        maxDiscoveredFiles,
                        maxGlobExpansion,
                        maxListedObjects,
                        nameFilter,
                        fileOrder,
                        extents,
                        memory,
                        isCancelled,
                        allowRewrite,
                        folderRange,
                        maxDirectoryListings
                    )
                );
                return;
            }
            boolean bounded = extents.boundsFileSet();
            int maxFiles = extents.maxFiles();
            // For bounded _file.* scans, finishListing always truncates to maxFiles (< maxDiscoveredFiles);
            // avoid spuriously tripping maxDiscoveredFiles during parallel slice drains while keeping
            // maxListedObjects and planning memory reservations enforced on every entry.
            int drainMaxDiscovered = bounded ? Integer.MAX_VALUE : maxDiscoveredFiles;

            List<StorageEntry> warmEntries = new ArrayList<>(page1.entries());
            String warmNextToken = page1.nextToken();
            AtomicInteger warmListedCount = new AtomicInteger();
            AtomicInteger warmKeptCount = new AtomicInteger();
            SlotAccumulator warmAcc = new SlotAccumulator(
                rootPrefixStr,
                matcher,
                nameFilter,
                fileHints,
                postFilter,
                drainMaxDiscovered,
                maxListedObjects,
                bounded ? maxFiles : Integer.MAX_VALUE,
                warmListedCount,
                warmKeptCount,
                null,
                null,
                null,
                memory
            );
            boolean warmSatisfiedBound;
            if (bounded) {
                int outcome = warmAcc.acceptAllBounded(page1.entries(), isCancelled, () -> false);
                warmSatisfiedBound = outcome == SlotAccumulator.ACCEPT_SLICE_CAP || warmKeptCount.get() >= maxFiles;
            } else {
                warmAcc.acceptAll(page1.entries(), isCancelled);
                warmSatisfiedBound = false;
            }
            if (warmNextToken != null && warmSatisfiedBound == false && isCancelled.getAsBoolean() == false) {
                StorageProvider.ListingPage page2 = provider.listObjectsPage(prefix, namePrefix, recursive, warmNextToken);
                if (page2 == null) {
                    throw new IllegalStateException("Provider returned null for listObjectsPage with non-null continuation token");
                }
                warmEntries.addAll(page2.entries());
                if (bounded) {
                    int outcome = warmAcc.acceptAllBounded(page2.entries(), isCancelled, () -> false);
                    warmSatisfiedBound = outcome == SlotAccumulator.ACCEPT_SLICE_CAP || warmKeptCount.get() >= maxFiles;
                } else {
                    warmAcc.acceptAll(page2.entries(), isCancelled);
                }
                warmNextToken = page2.nextToken();
            }
            if (isCancelled.getAsBoolean()) {
                listener.onFailure(new TaskCancelledException("listing cancelled"));
                return;
            }
            if (provider instanceof FirstKeptObserver observer) {
                observer.observeWarmStartEntries(prefix, warmEntries);
            }

            SlotResult warmResult = warmAcc.finish(isCancelled);

            if (warmNextToken == null || warmSatisfiedBound) {
                // Dataset fit in <= 2 warm-start pages (or bounded walk reached maxFiles): finish with 0 extra requests.
                listener.onResponse(
                    finishFromSlotResult(
                        pattern,
                        rootPrefixStr,
                        glob,
                        warmResult,
                        fileHints,
                        hints,
                        partitionConfig,
                        maxDiscoveredFiles,
                        fileOrder,
                        memory,
                        isCancelled,
                        warmSatisfiedBound,
                        maxFiles
                    )
                );
                return;
            }

            KeyRangeRequest req = new KeyRangeRequest(
                pattern,
                glob,
                prefix,
                namePrefix,
                rootPrefixStr,
                provider,
                matcher,
                nameFilter,
                fileHints,
                postFilter,
                hints,
                partitionConfig,
                drainMaxDiscovered,
                maxListedObjects,
                recursive,
                fileOrder,
                memory,
                isCancelled,
                fanOutExecutor,
                warmResult,
                warmNextToken,
                warmListedCount.get(),
                warmKeptCount.get(),
                maxFiles,
                listener
            );

            if (warmEntries.isEmpty()) {
                logger.debug(
                    "Key-range listing [{}] fell back to serial after probe (reason [empty_warm_page])",
                    ExternalFailures.redactHttpUrl(pattern)
                );
                req.fallbackToSerial(memory);
                return;
            }

            String firstKey = KeyRangeSplitter.rawKey(warmEntries.get(0).path());
            String lastKey = KeyRangeSplitter.rawKey(warmEntries.get(warmEntries.size() - 1).path());
            int lcpEnd = KeyRangeSplitter.lcpLength(firstKey, lastKey);
            int[] candidates = KeyRangeSplitter.candidatePositions(lastKey, keyPrefix.length(), lcpEnd);
            if (candidates.length == 0) {
                logger.debug(
                    "Key-range listing [{}] fell back to serial after probe (reason [no_candidate_positions])",
                    ExternalFailures.redactHttpUrl(pattern)
                );
                req.fallbackToSerial(memory);
                return;
            }

            List<String> warmKeys = KeyRangeSplitter.rawKeys(warmEntries);
            List<String> witnesses = Collections.synchronizedList(new ArrayList<>());

            findGlobalSplitPositionAsync(
                provider,
                prefix,
                namePrefix,
                recursive,
                lastKey,
                candidates,
                0,
                candidates.length - 1,
                -1,
                null,
                keyRangeConcurrency,
                isCancelled,
                fanOutExecutor,
                witnesses,
                ActionListener.wrap(jStar -> {
                    if (jStar < 0) {
                        logger.debug(
                            "Key-range listing [{}] fell back to serial after probe (reason [no_split_position])",
                            ExternalFailures.redactHttpUrl(pattern)
                        );
                        req.fallbackToSerial(memory);
                        return;
                    }
                    String prefixAtJ = lastKey.substring(0, jStar);
                    char c0 = lastKey.charAt(jStar);
                    char[] anchorChars = KeyRangeSplitter.upperAnchorProbes(c0, warmKeys, prefixAtJ, jStar);
                    runUpperAnchorRoundAsync(
                        provider,
                        prefix,
                        namePrefix,
                        recursive,
                        prefixAtJ,
                        jStar,
                        c0,
                        anchorChars,
                        keyRangeConcurrency,
                        isCancelled,
                        fanOutExecutor,
                        witnesses,
                        ActionListener.wrap(cMax -> {
                            List<String> boundaries = KeyRangeSplitter.buildBoundaries(
                                lastKey,
                                prefixAtJ,
                                jStar,
                                cMax,
                                warmKeys,
                                witnesses,
                                2 * keyRangeConcurrency
                            );
                            if (boundaries.isEmpty()) {
                                logger.debug(
                                    "Key-range listing [{}] fell back to serial after probe (reason [no_boundaries])",
                                    ExternalFailures.redactHttpUrl(pattern)
                                );
                                req.fallbackToSerial(memory);
                                return;
                            }
                            List<Slot> rangeSlots = new ArrayList<>(boundaries.size() + 1);
                            String prev = lastKey;
                            for (String boundary : boundaries) {
                                rangeSlots.add(new Slot.Range(prefix, namePrefix, prev, boundary));
                                prev = boundary;
                            }
                            rangeSlots.add(new Slot.Range(prefix, namePrefix, prev, null));

                            logger.debug(
                                "Key-range listing [{}] split at pos [{}] into [{}] ranges (concurrency [{}])",
                                ExternalFailures.redactHttpUrl(pattern),
                                jStar,
                                rangeSlots.size(),
                                keyRangeConcurrency
                            );

                            CreditPlanningMemory attemptMemory = new CreditPlanningMemory(memory);
                            fanOutAsync(
                                pattern,
                                glob,
                                rootPrefixStr,
                                provider,
                                matcher,
                                nameFilter,
                                rangeSlots,
                                warmResult,
                                hints,
                                fileHints,
                                drainMaxDiscovered,
                                maxListedObjects,
                                recursive,
                                partitionConfig,
                                fileOrder,
                                keyRangeConcurrency,
                                keyRangeConcurrency,
                                attemptMemory,
                                isCancelled,
                                fanOutExecutor,
                                ActionListener.wrap(
                                    listener::onResponse,
                                    fanOutFailure -> req.onKeyRangeUnsupported(fanOutFailure, attemptMemory)
                                ),
                                new AtomicInteger(req.warmListedBaseline()),
                                new AtomicInteger(req.warmKeptBaseline()),
                                maxFiles
                            );
                        }, anchorFailure -> req.onKeyRangeUnsupported(anchorFailure, null))
                    );
                }, probeFailure -> req.onKeyRangeUnsupported(probeFailure, null))
            );
        });
    }

    /**
     * Bounded stride-refined binary search over {@code candidates[lo..hi]} for the smallest global
     * split position {@code j*} where a key strictly greater than
     * {@code lastKey[0..j*) + succ(lastKey[j*])} exists. Probes never increment listed/kept counts.
     */
    private static void findGlobalSplitPositionAsync(
        StorageProvider provider,
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String lastKey,
        int[] candidates,
        int lo,
        int hi,
        int knownTrueCandIdx,
        @Nullable String knownTrueWitness,
        int budget,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        List<String> witnesses,
        ActionListener<Integer> listener
    ) {
        if (lo > hi) {
            listener.onResponse(knownTrueCandIdx >= 0 ? candidates[knownTrueCandIdx] : -1);
            return;
        }
        int span = hi - lo + 1;
        int[] offsets = KeyRangeSplitter.strideSampleIndices(span, budget);
        String[] hits = new String[offsets.length];
        AtomicReference<Exception> failure = new AtomicReference<>();

        ThrottledIterator.run(indexIterator(offsets.length), (releasable, k) -> {
            if (failure.get() != null || isCancelled.getAsBoolean()) {
                failure.compareAndSet(null, new TaskCancelledException("listing cancelled"));
                releasable.close();
                return;
            }
            int j = candidates[lo + offsets[k]];
            String bound = KeyRangeSplitter.probeBoundAt(lastKey, j);
            Runnable probe = () -> {
                try {
                    String witness = probeWitnessKey(provider, dir, namePrefix, recursive, bound, isCancelled, failure);
                    if (witness != null) {
                        hits[k] = witness;
                        witnesses.add(witness);
                    }
                } catch (Exception e) {
                    failure.compareAndSet(null, e);
                } finally {
                    PlanningCpuTracker.checkpointCurrentThread();
                    releasable.close();
                }
            };
            try {
                PlanningCpuTracker.checkpointCurrentThread();
                fanOutExecutor.execute(probe);
            } catch (Exception submitEx) {
                try {
                    failure.compareAndSet(null, submitEx);
                } finally {
                    releasable.close();
                }
            }
        }, Math.max(1, budget), () -> {
            Exception e = failure.get();
            if (e != null) {
                listener.onFailure(e);
                return;
            }
            int firstTrueOffsetIdx = -1;
            for (int k = 0; k < offsets.length; k++) {
                if (hits[k] != null) {
                    firstTrueOffsetIdx = k;
                    break;
                }
            }
            if (firstTrueOffsetIdx < 0) {
                listener.onResponse(knownTrueCandIdx >= 0 ? candidates[knownTrueCandIdx] : -1);
                return;
            }
            int foundCandIdx = lo + offsets[firstTrueOffsetIdx];
            if (span <= budget || firstTrueOffsetIdx == 0) {
                if (firstTrueOffsetIdx == 0 && lo + offsets[0] > lo) {
                    findGlobalSplitPositionAsync(
                        provider,
                        dir,
                        namePrefix,
                        recursive,
                        lastKey,
                        candidates,
                        lo,
                        foundCandIdx - 1,
                        foundCandIdx,
                        hits[firstTrueOffsetIdx],
                        budget,
                        isCancelled,
                        fanOutExecutor,
                        witnesses,
                        listener
                    );
                } else {
                    listener.onResponse(candidates[foundCandIdx]);
                }
                return;
            }
            int prevCandIdx = lo + offsets[firstTrueOffsetIdx - 1];
            findGlobalSplitPositionAsync(
                provider,
                dir,
                namePrefix,
                recursive,
                lastKey,
                candidates,
                prevCandIdx + 1,
                foundCandIdx - 1,
                foundCandIdx,
                hits[firstTrueOffsetIdx],
                budget,
                isCancelled,
                fanOutExecutor,
                witnesses,
                listener
            );
        }, fanOutExecutor, e -> failure.compareAndSet(null, e));
    }

    /** Runs one parallel round of up to 16 {@code MaxKeys=1} upper-anchor probes at {@code jStar}. */
    private static void runUpperAnchorRoundAsync(
        StorageProvider provider,
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String prefixAtJ,
        int jStar,
        char c0,
        char[] anchorChars,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        List<String> witnesses,
        ActionListener<Character> listener
    ) {
        if (anchorChars.length == 0) {
            listener.onResponse(c0);
            return;
        }
        String[] hits = new String[anchorChars.length];
        AtomicReference<Exception> failure = new AtomicReference<>();
        int probeConcurrency = Math.max(1, Math.min(concurrency, anchorChars.length));

        ThrottledIterator.run(indexIterator(anchorChars.length), (releasable, k) -> {
            if (failure.get() != null || isCancelled.getAsBoolean()) {
                failure.compareAndSet(null, new TaskCancelledException("listing cancelled"));
                releasable.close();
                return;
            }
            String bound = prefixAtJ + anchorChars[k];
            Runnable probe = () -> {
                try {
                    String witness = probeWitnessKey(provider, dir, namePrefix, recursive, bound, isCancelled, failure);
                    if (witness != null) {
                        hits[k] = witness;
                        witnesses.add(witness);
                    }
                } catch (Exception e) {
                    failure.compareAndSet(null, e);
                } finally {
                    PlanningCpuTracker.checkpointCurrentThread();
                    releasable.close();
                }
            };
            try {
                PlanningCpuTracker.checkpointCurrentThread();
                fanOutExecutor.execute(probe);
            } catch (Exception submitEx) {
                try {
                    failure.compareAndSet(null, submitEx);
                } finally {
                    releasable.close();
                }
            }
        }, probeConcurrency, () -> {
            Exception e = failure.get();
            if (e != null) {
                listener.onFailure(e);
                return;
            }
            char cMax = c0;
            for (int k = 0; k < anchorChars.length; k++) {
                if (hits[k] != null && anchorChars[k] > cMax) {
                    cMax = anchorChars[k];
                }
            }
            synchronized (witnesses) {
                for (String w : witnesses) {
                    if (w.length() > jStar && w.startsWith(prefixAtJ)) {
                        char wc = w.charAt(jStar);
                        if (wc < 0x7E && wc > cMax) {
                            cMax = wc;
                        }
                    }
                }
            }
            listener.onResponse(cMax);
        }, fanOutExecutor, e -> failure.compareAndSet(null, e));
    }

    /**
     * Bounds consecutive empty continuation pages per {@code maxKeys=1} probe so a provider that
     * emits unbounded fresh tokens falls back to serial instead of growing memory or looping.
     */
    private static final int MAX_EMPTY_PROBE_PAGES = 64;

    /**
     * Fetches the first key strictly after {@code bound} using {@code maxKeys=1}, following
     * continuation tokens across empty pages (for example, GCS filtering out an object equal to
     * its inclusive {@code startOffset}). Returns {@code null} when no key exists or aborted.
     */
    @Nullable
    private static String probeWitnessKey(
        StorageProvider provider,
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String bound,
        BooleanSupplier isCancelled,
        AtomicReference<Exception> failure
    ) throws IOException {
        String token = null;
        Set<String> seenTokens = null;
        int emptyPages = 0;
        while (true) {
            if (failure.get() != null || isCancelled.getAsBoolean()) {
                failure.compareAndSet(null, new TaskCancelledException("listing cancelled"));
                return null;
            }
            StorageProvider.ListingPage page = provider.listObjectsRangePage(dir, namePrefix, recursive, bound, null, 1, token);
            if (page == null) {
                throw new KeyRangeUnsupportedException("Provider returned null for listObjectsRangePage");
            }
            if (page.entries().isEmpty() == false) {
                return KeyRangeSplitter.rawKey(page.entries().get(0).path());
            }
            String nextToken = page.nextToken();
            if (nextToken == null || nextToken.isEmpty()) {
                return null;
            }
            if (seenTokens == null) {
                seenTokens = new HashSet<>();
            }
            if (seenTokens.add(nextToken) == false) {
                throw new KeyRangeUnsupportedException("Provider repeated continuation token during key-range probe");
            }
            emptyPages++;
            if (emptyPages >= MAX_EMPTY_PROBE_PAGES) {
                throw new KeyRangeUnsupportedException("Exceeded empty-page limit during key-range probe");
            }
            token = nextToken;
            PlanningCpuTracker.checkpointCurrentThread();
        }
    }

    /** Sticky serial pagination fallback continuing strictly from {@code req.warmNextToken()}. */
    private static void drainSerialFromWarmStart(KeyRangeRequest req, PlanningMemory fallbackMemory) {
        runOnExecutor(req.fanOutExecutor(), req.listener(), () -> {
            AtomicInteger sharedListed = new AtomicInteger(req.warmListedBaseline());
            AtomicInteger sharedKept = new AtomicInteger(req.warmKeptBaseline());
            boolean bounded = req.maxFiles() < Integer.MAX_VALUE;
            int remainingBound = bounded ? Math.max(0, req.maxFiles() - req.warmKeptBaseline()) : Integer.MAX_VALUE;
            SlotAccumulator tailAcc = new SlotAccumulator(
                req.rootPrefixStr(),
                req.matcher(),
                req.nameFilter(),
                req.fileHints(),
                req.postFilter(),
                req.maxDiscoveredFiles(),
                req.maxListedObjects(),
                remainingBound,
                sharedListed,
                sharedKept,
                null,
                null,
                null,
                fallbackMemory
            );
            String token = req.warmNextToken();
            boolean drainTruncated = false;
            while (token != null) {
                if (req.isCancelled().getAsBoolean()) {
                    throw new TaskCancelledException("listing cancelled");
                }
                if (bounded && sharedKept.get() >= req.maxFiles()) {
                    drainTruncated = true;
                    break;
                }
                StorageProvider.ListingPage page = req.provider().listObjectsPage(req.prefix(), req.namePrefix(), req.recursive(), token);
                if (page == null) {
                    throw new IllegalStateException("Provider returned null for listObjectsPage with non-null continuation token");
                }
                if (bounded) {
                    int outcome = tailAcc.acceptAllBounded(page.entries(), req.isCancelled(), () -> false);
                    token = page.nextToken();
                    if (outcome == SlotAccumulator.ACCEPT_SLICE_CAP || sharedKept.get() >= req.maxFiles()) {
                        drainTruncated = true;
                        break;
                    }
                } else {
                    tailAcc.acceptAll(page.entries(), req.isCancelled());
                    token = page.nextToken();
                }
            }
            SlotResult merged = req.warmResult().merge(tailAcc.finish(req.isCancelled()));
            req.listener()
                .onResponse(
                    finishFromSlotResult(
                        req.pattern(),
                        req.rootPrefixStr(),
                        req.glob(),
                        merged,
                        req.fileHints(),
                        req.hints(),
                        req.partitionConfig(),
                        req.maxDiscoveredFiles(),
                        req.fileOrder(),
                        fallbackMemory,
                        req.isCancelled(),
                        drainTruncated,
                        req.maxFiles()
                    )
                );
        });
    }

    private static FileList finishFromSlotResult(
        String pattern,
        String rootPrefixStr,
        String glob,
        SlotResult merged,
        FileMetadataFilter fileHints,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        BooleanSupplier isCancelled,
        boolean drainTruncated,
        int maxFiles
    ) throws IOException {
        return finishListing(
            pattern,
            rootPrefixStr,
            glob,
            merged.matched(),
            new ArrayList<>(),
            new BitSet(),
            merged.fileHintAnchor(),
            fileHints,
            merged.excludedCount(),
            merged.globKeptCount(),
            merged.excludedExample(),
            merged.excludedExampleEntry(),
            drainTruncated,
            merged.matched().size(),
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            fileOrder,
            memory,
            isCancelled,
            null,
            maxFiles
        );
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }

    private static void runOnExecutor(Executor executor, ActionListener<?> listener, CheckedRunnable body) {
        try {
            executor.execute(() -> {
                try {
                    body.run();
                } catch (Exception e) {
                    listener.onFailure(e);
                } finally {
                    PlanningCpuTracker.checkpointCurrentThread();
                }
            });
        } catch (Exception submitEx) {
            listener.onFailure(submitEx);
        }
    }

    /**
     * Async parallel fan-out over the given {@code slots}. {@link Slot.File} slots are processed inline
     * (no I/O); {@link Slot.Folder} and {@link Slot.Range} slots are drained on {@code fanOutExecutor}
     * so up to {@code concurrency} drains run at the same time. When {@code keyRangeConcurrency > 1}
     * and the provider supports key-range listing, idle capacity re-splits truncated slices and promotes
     * oversized {@link Slot.Folder} drains under the single shared {@code concurrency} budget.
     */
    private static void fanOutAsync(
        String pattern,
        String glob,
        String rootPrefixStr,
        StorageProvider provider,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<Slot> slots,
        @Nullable SlotResult leadingResult,
        @Nullable List<PartitionFilterHint> hints,
        FileMetadataFilter fileHints,
        int maxDiscoveredFiles,
        int maxListedObjects,
        boolean recursive,
        PartitionConfig partitionConfig,
        FileOrderConfig fileOrder,
        int concurrency,
        int keyRangeConcurrency,
        PlanningMemory memory,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        AtomicInteger sharedListedCount,
        AtomicInteger sharedKeptCount,
        int maxFiles
    ) {
        boolean hasRangeSlot = false;
        for (Slot slot : slots) {
            if (slot instanceof Slot.Range) {
                hasRangeSlot = true;
                break;
            }
        }
        boolean enableResplit = keyRangeConcurrency > 1 && provider.listsInKeyOrder() && provider.supportsKeyRangeListing();
        if (enableResplit || hasRangeSlot) {
            // Range rail uses keyRangeConcurrency; folder rail keeps full caller concurrency so
            // Hive layouts without giant leaves are never narrowed to the key-range cap.
            int effectiveConcurrency = hasRangeSlot ? Math.max(1, keyRangeConcurrency) : Math.max(1, concurrency);
            final boolean isFolderRail = hasRangeSlot == false;
            final int listedBaseline = sharedListedCount.get();
            final int keptBaseline = sharedKeptCount.get();
            final CreditPlanningMemory attemptMemory = isFolderRail ? new CreditPlanningMemory(memory) : null;
            runResplittableFanOutAsync(
                pattern,
                glob,
                rootPrefixStr,
                provider,
                matcher,
                nameFilter,
                slots,
                leadingResult,
                hints,
                fileHints,
                maxDiscoveredFiles,
                maxListedObjects,
                recursive,
                partitionConfig,
                fileOrder,
                effectiveConcurrency,
                enableResplit,
                attemptMemory != null ? attemptMemory : memory,
                isCancelled,
                fanOutExecutor,
                isFolderRail ? ActionListener.wrap(listener::onResponse, failure -> {
                    if (failure instanceof KeyRangeUnsupportedException) {
                        logger.debug(
                            "Giant-leaf range split unsupported for [{}]; retrying folder fan-out without splitting",
                            ExternalFailures.redactHttpUrl(pattern),
                            failure
                        );
                        attemptMemory.creditReservedForFallback();
                        fanOutAsync(
                            pattern,
                            glob,
                            rootPrefixStr,
                            provider,
                            matcher,
                            nameFilter,
                            slots,
                            leadingResult,
                            hints,
                            fileHints,
                            maxDiscoveredFiles,
                            maxListedObjects,
                            recursive,
                            partitionConfig,
                            fileOrder,
                            concurrency,
                            0,
                            attemptMemory,
                            isCancelled,
                            fanOutExecutor,
                            listener,
                            new AtomicInteger(listedBaseline),
                            new AtomicInteger(keptBaseline),
                            maxFiles
                        );
                    } else {
                        listener.onFailure(failure);
                    }
                }) : listener,
                sharedListedCount,
                sharedKeptCount,
                maxFiles
            );
            return;
        }

        int size = slots.size();
        AtomicReferenceArray<SlotResult> results = new AtomicReferenceArray<>(size);
        AtomicReference<Exception> failure = new AtomicReference<>();
        // The folder post-filter runs in finishListing, over the merged listing. The files it drops are not files
        // the listing keeps, so the drains do not count them toward the cap: only a file that passes the
        // post-filter typed alone is counted, as in the flat drain. finishListing checks the cap on what remains.
        FolderPostFilter postFilter = FolderPostFilter.forGlob(glob, hints, partitionConfig);

        // This thread's measurement only commits when it closes. Once a drain is dispatched, the last one to finish runs the
        // completion and can carry planning on to finish() before that, which would drop the slot listing's CPU. Commit it now.
        PlanningCpuTracker.checkpointCurrentThread();
        // Planning can only finish on another thread once the thread running the slot loop drops its reference, which it
        // does when the loop stops: the slots run out, or the permits do right after a folder dispatch. File slots release
        // their permit inline and cannot end the listing, so committing after the last slot and before each folder dispatch
        // covers them without a CPU clock read per file.
        ThrottledIterator.run(indexIterator(size), checkpointAfterLastSlot(size, (releasable, i) -> {
            if (failure.get() != null || isCancelled.getAsBoolean()) {
                // Record cancellation so the completion callback propagates TaskCancelledException rather
                // than returning an empty FileList that the caller would misread as "no files matched".
                failure.compareAndSet(null, new TaskCancelledException("listing cancelled"));
                releasable.close();
                return;
            }
            Slot slot = slots.get(i);
            switch (slot) {
                case Slot.File(StorageEntry entry) -> {
                    // File slots have no I/O — process inline and release the permit immediately.
                    try {
                        SlotResult fileResult = processFileEntry(
                            entry,
                            rootPrefixStr,
                            matcher,
                            nameFilter,
                            fileHints,
                            postFilter,
                            maxDiscoveredFiles,
                            sharedKeptCount
                        );
                        reserveRetained(memory, fileResult.matched().size(), 0, true);
                        results.set(i, fileResult);
                    } catch (Exception e) {
                        failure.compareAndSet(null, e);
                    } finally {
                        releasable.close();
                    }
                }
                case Slot.Folder(StoragePath prefix, String namePrefix) -> {
                    // Folder slots block on I/O — submit to the fan-out executor so the calling thread is free.
                    Runnable drain = () -> {
                        try {
                            if (failure.get() == null && isCancelled.getAsBoolean() == false) {
                                results.set(
                                    i,
                                    drainFolderSlot(
                                        prefix,
                                        namePrefix,
                                        rootPrefixStr,
                                        provider,
                                        matcher,
                                        nameFilter,
                                        fileHints,
                                        postFilter,
                                        maxDiscoveredFiles,
                                        maxListedObjects,
                                        recursive,
                                        sharedListedCount,
                                        sharedKeptCount,
                                        memory,
                                        isCancelled
                                    )
                                );
                            } else {
                                // Skipped: record cancellation, or the merge would read the null slot as "no files".
                                failure.compareAndSet(null, new TaskCancelledException("listing cancelled"));
                            }
                        } catch (Exception e) {
                            failure.compareAndSet(null, e);
                        } finally {
                            // Releasing the permit can let another drain complete the listing and finish planning
                            // before this drain's measurement settles, so commit its planning CPU first.
                            PlanningCpuTracker.checkpointCurrentThread();
                            releasable.close();
                        }
                    };
                    try {
                        // The permits can run out right after this dispatch, ending the loop on this thread.
                        PlanningCpuTracker.checkpointCurrentThread();
                        fanOutExecutor.execute(drain);
                    } catch (Exception submitEx) {
                        // Executor rejected the task (e.g. shutting down): record and release the permit
                        // so ThrottledIterator's ref count reaches zero and the completion callback fires.
                        try {
                            failure.compareAndSet(null, submitEx);
                        } finally {
                            releasable.close();
                        }
                    }
                }
                case Slot.Range(StoragePath prefix, String namePrefix, String startAfter, String endInclusive) -> {
                    BooleanSupplier slotCancelled = () -> isCancelled.getAsBoolean() || failure.get() != null;
                    Runnable drain = () -> {
                        try {
                            if (failure.get() == null && isCancelled.getAsBoolean() == false) {
                                results.set(
                                    i,
                                    drainRangeSlot(
                                        prefix,
                                        namePrefix,
                                        recursive,
                                        startAfter,
                                        endInclusive,
                                        rootPrefixStr,
                                        provider,
                                        matcher,
                                        nameFilter,
                                        fileHints,
                                        postFilter,
                                        maxDiscoveredFiles,
                                        maxListedObjects,
                                        sharedListedCount,
                                        sharedKeptCount,
                                        memory,
                                        slotCancelled
                                    )
                                );
                            } else {
                                failure.compareAndSet(null, new TaskCancelledException("listing cancelled"));
                            }
                        } catch (Exception e) {
                            failure.compareAndSet(null, e);
                        } finally {
                            PlanningCpuTracker.checkpointCurrentThread();
                            releasable.close();
                        }
                    };
                    try {
                        PlanningCpuTracker.checkpointCurrentThread();
                        fanOutExecutor.execute(drain);
                    } catch (Exception submitEx) {
                        try {
                            failure.compareAndSet(null, submitEx);
                        } finally {
                            releasable.close();
                        }
                    }
                }
            }
        }), Math.max(1, concurrency), () -> {
            Exception e = failure.get();
            if (e != null) {
                listener.onFailure(e);
                return;
            }
            // Every slot must have produced a result by now. A missing one means a drain ended without recording either
            // one or a failure; merging would silently drop a folder's files, so refuse rather than return a short listing.
            for (int i = 0; i < size; i++) {
                if (results.get(i) == null) {
                    listener.onFailure(
                        isCancelled.getAsBoolean()
                            ? new TaskCancelledException("listing cancelled")
                            : new IllegalStateException("listing of [" + pattern + "] ended without a result for slot [" + i + "]")
                    );
                    return;
                }
            }
            // Merge slot results in slot order (= flat listing key order for key-ordered providers).
            SlotResult merged = mergeSlotResults(leadingResult, results);
            try {
                // Every drain has already reserved heap for what it kept, so the rest of the listing is the flat
                // drain's own: same notice, anchor, folder post-filters and partition detection.
                listener.onResponse(
                    finishFromSlotResult(
                        pattern,
                        rootPrefixStr,
                        glob,
                        merged,
                        fileHints,
                        hints,
                        partitionConfig,
                        maxDiscoveredFiles,
                        fileOrder,
                        memory,
                        isCancelled,
                        false,
                        maxFiles
                    )
                );
            } catch (Exception finishFailure) {
                listener.onFailure(finishFailure);
            }
        }, fanOutExecutor, e -> {
            if (failure.compareAndSet(null, e) == false) {
                logger.debug("Additional failure during fan-out drain (suppressed by first failure)", e);
            }
        });
    }

    /**
     * Mutable state for one contiguous listing slice inside {@link #runResplittableFanOutAsync}.
     * Lock ordering is strictly {@code schedLock -> slice.lock}; neither lock is held during I/O.
     * {@link #originalHi} is immutable so continuation tokens always match their originating tuple,
     * while {@link #hi} shrinks monotonically under {@link #lock} whenever an idle worker splits
     * {@code (committedCur, hi]} at {@code mid}.
     */
    private static final class RangeSlice {
        final Object lock = new Object();
        final StoragePath dir;
        final String namePrefix;
        final String startAfter;
        @Nullable
        final String originalHi;
        final boolean isFolderPage;
        final int prefixLen;
        @Nullable
        String firstKey;
        @Nullable
        String hi;
        @Nullable
        String committedCur;
        @Nullable
        String nextToken;
        int pagesRead;
        boolean done;
        @Nullable
        RangeSlice nextSibling;
        @Nullable
        SlotResult result;
        final AtomicBoolean obsolete = new AtomicBoolean();
        final AtomicInteger liveListed = new AtomicInteger();
        final AtomicInteger liveKept = new AtomicInteger();
        final AtomicInteger targetKept;
        int listedCount;
        int keptCount;
        @Nullable
        int[] listedAtKept;
        @Nullable
        SlicePlanningMemory sliceMemory;

        RangeSlice(
            StoragePath dir,
            String namePrefix,
            String startAfter,
            @Nullable String originalHi,
            boolean isFolderPage,
            int prefixLen,
            int maxSliceKept
        ) {
            this.dir = dir;
            this.namePrefix = namePrefix;
            this.startAfter = startAfter;
            this.originalHi = originalHi;
            this.hi = originalHi;
            this.isFolderPage = isFolderPage;
            this.prefixLen = prefixLen;
            this.targetKept = new AtomicInteger(maxSliceKept);
        }

        void releaseMemory() {
            SlicePlanningMemory mem = sliceMemory;
            if (mem != null) {
                mem.close();
            }
        }
    }

    /**
     * Executes mixed {@link Slot.File}, {@link Slot.Folder}, and {@link Slot.Range} slots under a
     * single shared {@code maxActive} concurrency budget with bounded idle re-splitting (at most
     * {@code 4 * maxActive} I/O slices) and giant-leaf folder promotion.
     */
    private static void runResplittableFanOutAsync(
        String pattern,
        String glob,
        String rootPrefixStr,
        StorageProvider provider,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<Slot> slots,
        @Nullable SlotResult leadingResult,
        @Nullable List<PartitionFilterHint> hints,
        FileMetadataFilter fileHints,
        int maxDiscoveredFiles,
        int maxListedObjects,
        boolean recursive,
        PartitionConfig partitionConfig,
        FileOrderConfig fileOrder,
        int effectiveConcurrency,
        boolean allowResplit,
        PlanningMemory memory,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        AtomicInteger sharedListedCount,
        AtomicInteger sharedKeptCount,
        int maxFiles
    ) {
        int maxActive = Math.max(1, effectiveConcurrency);
        // Cap total key-range slices (initial Slot.Range roots + dynamically split slices) at
        // 4 * maxActive while keeping initial Slot.Folder roots exempt so large folder layouts
        // never starve giant-leaf promotion.
        int maxRangeSlices = 4 * maxActive;
        boolean bounded = maxFiles < Integer.MAX_VALUE;
        int maxSliceKept = bounded ? maxFiles : Integer.MAX_VALUE;
        int leadingListed = bounded ? sharedListedCount.get() : 0;
        int leadingKept = bounded ? sharedKeptCount.get() : 0;
        // For bounded scans, SlotAccumulator still receives Integer.MAX_VALUE so speculative
        // trailing slices never trigger false ListedObjectsLimitExceptions. Soft-stop each bounded
        // slice once its own listed count exceeds the remaining global budget so a stalled head
        // cannot let trailing slices drain unbounded pages.
        int boundedListedLimit = bounded ? Math.max(0, maxListedObjects - leadingListed) : Integer.MAX_VALUE;
        FolderPostFilter postFilter = FolderPostFilter.forGlob(glob, hints, partitionConfig);
        AtomicReference<Exception> failure = new AtomicReference<>();
        Object schedLock = new Object();
        Deque<RangeSlice> readyQueue = new ArrayDeque<>();
        List<RangeSlice> liveSlices = new ArrayList<>();
        List<RangeSlice> roots = new ArrayList<>(slots.size());
        int[] state = new int[3]; // [0]=activeWorkers, [1]=rangeSlicesCreated, [2]=inFlightTasks
        boolean[] completed = new boolean[1];
        boolean[] prefixSatisfied = new boolean[1];

        for (Slot slot : slots) {
            switch (slot) {
                case Slot.File(StorageEntry entry) -> {
                    RangeSlice fileSlice = new RangeSlice(StoragePath.of(rootPrefixStr), "", "", null, false, 0, maxSliceKept);
                    fileSlice.done = true;
                    try {
                        SlotResult fileResult = processFileEntry(
                            entry,
                            rootPrefixStr,
                            matcher,
                            nameFilter,
                            fileHints,
                            postFilter,
                            maxDiscoveredFiles,
                            sharedKeptCount
                        );
                        reserveRetained(memory, fileResult.matched().size(), 0, true);
                        fileSlice.result = fileResult;
                        fileSlice.listedCount = 1;
                        fileSlice.keptCount = fileResult.matched().size();
                    } catch (Exception e) {
                        failure.compareAndSet(null, e);
                    }
                    roots.add(fileSlice);
                }
                case Slot.Folder(StoragePath prefix, String namePrefix) -> {
                    int prefixLen = KeyRangeSplitter.listingKeyPrefix(prefix, namePrefix).length();
                    RangeSlice folderSlice = new RangeSlice(prefix, namePrefix, "", null, true, prefixLen, maxSliceKept);
                    roots.add(folderSlice);
                    readyQueue.addLast(folderSlice);
                }
                case Slot.Range(StoragePath prefix, String namePrefix, String startAfter, String endInclusive) -> {
                    int prefixLen = KeyRangeSplitter.listingKeyPrefix(prefix, namePrefix).length();
                    RangeSlice rangeSlice = new RangeSlice(prefix, namePrefix, startAfter, endInclusive, false, prefixLen, maxSliceKept);
                    roots.add(rangeSlice);
                    readyQueue.addLast(rangeSlice);
                    state[1]++;
                }
            }
        }

        // Must be called while holding schedLock. For bounded _file.* scans, marks slices past the
        // first key-ordered prefix holding >= maxFiles kept entries obsolete and enforces
        // maxListedObjects against the contiguous needed prefix only.
        Runnable refreshBoundedPrefixLocked = bounded ? () -> {
            int prefixKept = leadingKept;
            int prefixListed = leadingListed;
            boolean contiguous = true;
            boolean markObsolete = false;
            for (RangeSlice root : roots) {
                for (RangeSlice cur = root; cur != null; cur = cur.nextSibling) {
                    if (markObsolete) {
                        cur.obsolete.set(true);
                        continue;
                    }
                    if (cur.obsolete.get()) {
                        markObsolete = true;
                        continue;
                    }
                    boolean hasResult;
                    int curKept;
                    int curListed;
                    int[] curListedAtKept;
                    synchronized (cur.lock) {
                        hasResult = cur.result != null;
                        curKept = hasResult ? cur.keptCount : cur.liveKept.get();
                        curListed = hasResult ? cur.listedCount : cur.liveListed.get();
                        curListedAtKept = hasResult ? cur.listedAtKept : null;
                    }
                    int remaining = maxFiles - prefixKept;
                    if (contiguous && hasResult == false && remaining > 0) {
                        int prevTarget = cur.targetKept.get();
                        if (remaining < prevTarget) {
                            cur.targetKept.compareAndSet(prevTarget, remaining);
                        }
                    }
                    if (prefixKept + curKept >= maxFiles) {
                        if (contiguous && hasResult) {
                            int listedAtMatch = curListedAtKept != null && remaining >= 0 && remaining < curListedAtKept.length
                                ? curListedAtKept[remaining]
                                : curListed;
                            int exactListed = prefixListed + listedAtMatch;
                            if (exactListed > maxListedObjects) {
                                failure.compareAndSet(null, new ListedObjectsLimitException(exactListed, maxListedObjects));
                                markObsolete = true;
                                continue;
                            }
                        }
                        prefixSatisfied[0] = true;
                        markObsolete = true;
                        continue;
                    }
                    prefixKept += curKept;
                    if (contiguous) {
                        prefixListed += curListed;
                        if (prefixListed > maxListedObjects) {
                            failure.compareAndSet(null, new ListedObjectsLimitException(prefixListed, maxListedObjects));
                            markObsolete = true;
                            continue;
                        }
                        if (hasResult == false) {
                            contiguous = false;
                        }
                    }
                }
            }
            if (markObsolete) {
                readyQueue.removeIf(s -> s.obsolete.get());
            }
        } : () -> {};

        Runnable finishCallback = () -> {
            Exception e = failure.get();
            if (e != null) {
                if (bounded) {
                    for (RangeSlice root : roots) {
                        for (RangeSlice cur = root; cur != null; cur = cur.nextSibling) {
                            cur.releaseMemory();
                        }
                    }
                }
                listener.onFailure(e);
                return;
            }
            List<SlotResult> sliceResults = new ArrayList<>(roots.size());
            int prefixKept = leadingKept;
            boolean drainTruncated = false;
            boolean pastCutoff = false;
            for (RangeSlice root : roots) {
                for (RangeSlice cur = root; cur != null; cur = cur.nextSibling) {
                    if (bounded && pastCutoff) {
                        cur.releaseMemory();
                        continue;
                    }
                    if (cur.result == null) {
                        if (bounded) {
                            for (RangeSlice r : roots) {
                                for (RangeSlice c = r; c != null; c = c.nextSibling) {
                                    c.releaseMemory();
                                }
                            }
                        }
                        listener.onFailure(
                            isCancelled.getAsBoolean()
                                ? new TaskCancelledException("listing cancelled")
                                : new IllegalStateException("listing of [" + pattern + "] ended without a slice result")
                        );
                        return;
                    }
                    sliceResults.add(cur.result);
                    if (bounded) {
                        prefixKept += cur.keptCount;
                        if (prefixKept >= maxFiles) {
                            drainTruncated = true;
                            pastCutoff = true;
                        }
                    }
                }
            }
            SlotResult merged = mergeSlotResults(leadingResult, sliceResults);
            try {
                listener.onResponse(
                    finishFromSlotResult(
                        pattern,
                        rootPrefixStr,
                        glob,
                        merged,
                        fileHints,
                        hints,
                        partitionConfig,
                        maxDiscoveredFiles,
                        fileOrder,
                        memory,
                        isCancelled,
                        drainTruncated,
                        maxFiles
                    )
                );
            } catch (Exception finishFailure) {
                listener.onFailure(finishFailure);
            }
        };

        if (failure.get() != null || readyQueue.isEmpty()) {
            finishCallback.run();
            return;
        }

        Runnable[] dispatchHolder = new Runnable[1];
        dispatchHolder[0] = () -> {
            List<RangeSlice> toSubmit = new ArrayList<>();
            boolean shouldFinish = false;
            synchronized (schedLock) {
                if (bounded) {
                    refreshBoundedPrefixLocked.run();
                }
                while (state[0] < maxActive && failure.get() == null && isCancelled.getAsBoolean() == false) {
                    RangeSlice next = readyQueue.pollFirst();
                    while (next != null && next.obsolete.get()) {
                        next = readyQueue.pollFirst();
                    }
                    if (next == null && allowResplit && prefixSatisfied[0] == false && state[1] < maxRangeSlices) {
                        next = trySplitLiveSlice(liveSlices, maxSliceKept, boundedListedLimit);
                        if (next != null) {
                            state[1]++;
                        }
                    }
                    if (next == null) {
                        break;
                    }
                    liveSlices.add(next);
                    state[0]++;
                    state[2]++;
                    toSubmit.add(next);
                }
                if (state[2] == 0 && completed[0] == false) {
                    completed[0] = true;
                    shouldFinish = true;
                }
            }
            if (shouldFinish) {
                finishCallback.run();
                return;
            }
            for (RangeSlice slice : toSubmit) {
                SlicePlanningMemory sliceMemory = bounded ? new SlicePlanningMemory(memory) : null;
                slice.sliceMemory = sliceMemory;
                Runnable worker = () -> {
                    try {
                        if (bounded && slice.obsolete.get()) {
                            slice.releaseMemory();
                            return;
                        }
                        if (failure.get() == null && isCancelled.getAsBoolean() == false) {
                            drainResplittableSlice(
                                slice,
                                rootPrefixStr,
                                provider,
                                matcher,
                                nameFilter,
                                fileHints,
                                postFilter,
                                maxDiscoveredFiles,
                                bounded ? Integer.MAX_VALUE : maxListedObjects,
                                boundedListedLimit,
                                maxSliceKept,
                                bounded,
                                recursive,
                                sharedListedCount,
                                sharedKeptCount,
                                sliceMemory != null ? sliceMemory : memory,
                                () -> isCancelled.getAsBoolean() || failure.get() != null,
                                dispatchHolder[0]
                            );
                        } else if (bounded == false || slice.obsolete.get() == false) {
                            failure.compareAndSet(null, new TaskCancelledException("listing cancelled"));
                        }
                    } catch (Exception e) {
                        if (bounded && slice.obsolete.get()) {
                            slice.releaseMemory();
                        } else {
                            failure.compareAndSet(null, e);
                        }
                    } finally {
                        if (bounded && slice.obsolete.get()) {
                            slice.releaseMemory();
                        }
                        boolean fireFinish;
                        synchronized (schedLock) {
                            liveSlices.remove(slice);
                            state[0]--;
                            state[2]--;
                            if (bounded) {
                                refreshBoundedPrefixLocked.run();
                            }
                            fireFinish = false;
                        }
                        PlanningCpuTracker.checkpointCurrentThread();
                        dispatchHolder[0].run();
                        synchronized (schedLock) {
                            if (state[2] == 0 && completed[0] == false) {
                                completed[0] = true;
                                fireFinish = true;
                            }
                        }
                        if (fireFinish) {
                            finishCallback.run();
                        }
                    }
                };
                try {
                    PlanningCpuTracker.checkpointCurrentThread();
                    fanOutExecutor.execute(worker);
                } catch (Exception submitEx) {
                    slice.releaseMemory();
                    if (bounded == false || slice.obsolete.get() == false) {
                        failure.compareAndSet(null, submitEx);
                    }
                    boolean fireFinish = false;
                    synchronized (schedLock) {
                        liveSlices.remove(slice);
                        state[0]--;
                        state[2]--;
                        if (state[2] == 0 && completed[0] == false) {
                            completed[0] = true;
                            fireFinish = true;
                        }
                    }
                    if (fireFinish) {
                        finishCallback.run();
                    }
                }
            }
        };

        PlanningCpuTracker.checkpointCurrentThread();
        dispatchHolder[0].run();
    }

    /** Must be called while holding {@code schedLock}; acquires each {@code slice.lock} individually. */
    @Nullable
    private static RangeSlice trySplitLiveSlice(List<RangeSlice> liveSlices, int maxSliceKept, int boundedListedLimit) {
        RangeSlice bestSlice = null;
        int bestPages = -1;
        for (RangeSlice slice : liveSlices) {
            if (slice.obsolete.get()) {
                continue;
            }
            synchronized (slice.lock) {
                if (slice.done
                    || slice.pagesRead < 2
                    || slice.committedCur == null
                    || slice.nextToken == null
                    || slice.liveListed.get() > boundedListedLimit) {
                    continue;
                }
                if (slice.pagesRead <= bestPages) {
                    continue;
                }
                String startForMid = slice.isFolderPage ? (slice.firstKey != null ? slice.firstKey : "") : slice.startAfter;
                String mid = KeyRangeSplitter.midpointBetween(slice.committedCur, slice.hi, startForMid, slice.prefixLen);
                if (mid == null) {
                    continue;
                }
                bestSlice = slice;
                bestPages = slice.pagesRead;
            }
        }
        if (bestSlice == null) {
            return null;
        }
        synchronized (bestSlice.lock) {
            if (bestSlice.done
                || bestSlice.obsolete.get()
                || bestSlice.committedCur == null
                || bestSlice.nextToken == null
                || bestSlice.liveListed.get() > boundedListedLimit) {
                return null;
            }
            String startForMid = bestSlice.isFolderPage ? (bestSlice.firstKey != null ? bestSlice.firstKey : "") : bestSlice.startAfter;
            String mid = KeyRangeSplitter.midpointBetween(bestSlice.committedCur, bestSlice.hi, startForMid, bestSlice.prefixLen);
            if (mid == null) {
                return null;
            }
            RangeSlice child = new RangeSlice(
                bestSlice.dir,
                bestSlice.namePrefix,
                mid,
                bestSlice.hi,
                false,
                bestSlice.prefixLen,
                maxSliceKept
            );
            child.nextSibling = bestSlice.nextSibling;
            bestSlice.hi = mid;
            bestSlice.nextSibling = child;
            return child;
        }
    }

    private static void drainResplittableSlice(
        RangeSlice slice,
        String rootPrefixStr,
        StorageProvider provider,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        FileMetadataFilter fileHints,
        FolderPostFilter postFilter,
        int maxDiscoveredFiles,
        int maxListedObjects,
        int boundedListedLimit,
        int maxSliceKept,
        boolean bounded,
        boolean recursive,
        AtomicInteger sharedListedCount,
        AtomicInteger sharedKeptCount,
        PlanningMemory memory,
        BooleanSupplier isCancelled,
        Runnable onProgress
    ) throws IOException {
        SlotAccumulator accumulator = new SlotAccumulator(
            rootPrefixStr,
            matcher,
            nameFilter,
            fileHints,
            postFilter,
            maxDiscoveredFiles,
            maxListedObjects,
            maxSliceKept,
            sharedListedCount,
            sharedKeptCount,
            bounded ? slice.liveListed : null,
            bounded ? slice.liveKept : null,
            bounded ? slice.targetKept : null,
            memory
        );
        BooleanSupplier sliceCancelled = bounded ? () -> isCancelled.getAsBoolean() || slice.obsolete.get() : isCancelled;
        String token = null;
        while (isCancelled.getAsBoolean() == false) {
            if (bounded && slice.obsolete.get()) {
                slice.releaseMemory();
                return;
            }
            String currentToken = token;
            StorageProvider.ListingPage[] pageHolder = new StorageProvider.ListingPage[1];
            SlotResult[] fallbackHolder = new SlotResult[1];
            try {
                StorageRetryCancellation.runWithCancellation(sliceCancelled, () -> {
                    if (slice.isFolderPage) {
                        pageHolder[0] = provider.listObjectsPage(slice.dir, slice.namePrefix, recursive, currentToken);
                        if (pageHolder[0] == null && currentToken == null) {
                            // Provider does not support paging: fall back to full folder stream (only possible on page 1).
                            fallbackHolder[0] = drainFolderSlot(
                                slice.dir,
                                slice.namePrefix,
                                rootPrefixStr,
                                provider,
                                matcher,
                                nameFilter,
                                fileHints,
                                postFilter,
                                maxDiscoveredFiles,
                                maxListedObjects,
                                recursive,
                                sharedListedCount,
                                sharedKeptCount,
                                memory,
                                sliceCancelled
                            );
                        }
                    } else {
                        pageHolder[0] = provider.listObjectsRangePage(
                            slice.dir,
                            slice.namePrefix,
                            recursive,
                            slice.startAfter,
                            slice.originalHi,
                            0,
                            currentToken
                        );
                    }
                });
            } catch (TaskCancelledException cancelledEx) {
                if (bounded && slice.obsolete.get()) {
                    slice.releaseMemory();
                    return;
                }
                throw cancelledEx;
            }
            StorageProvider.ListingPage page = pageHolder[0];
            if (slice.isFolderPage) {
                if (page == null) {
                    if (currentToken != null) {
                        throw new IllegalStateException("Provider returned null for listObjectsPage with non-null continuation token");
                    }
                    synchronized (slice.lock) {
                        slice.nextToken = null;
                        slice.done = true;
                        slice.result = fallbackHolder[0];
                    }
                    return;
                }
            } else if (page == null) {
                throw new KeyRangeUnsupportedException("Provider returned null for listObjectsRangePage");
            }

            List<StorageEntry> rawEntries = page.entries();
            List<StorageEntry> keptEntries;
            boolean done;
            int pagesNow;
            synchronized (slice.lock) {
                String currentHi = slice.hi;
                if (currentHi == null) {
                    keptEntries = rawEntries;
                } else {
                    keptEntries = new ArrayList<>(rawEntries.size());
                    for (StorageEntry entry : rawEntries) {
                        if (Utf8KeyOrder.compare(KeyRangeSplitter.rawKey(entry.path()), currentHi) > 0) {
                            break;
                        }
                        keptEntries.add(entry);
                    }
                }
                boolean trimmed = keptEntries.size() < rawEntries.size();
                if (keptEntries.isEmpty() == false) {
                    if (slice.firstKey == null) {
                        slice.firstKey = KeyRangeSplitter.rawKey(keptEntries.get(0).path());
                    }
                    slice.committedCur = KeyRangeSplitter.rawKey(keptEntries.get(keptEntries.size() - 1).path());
                }
                slice.pagesRead++;
                pagesNow = slice.pagesRead;
                String next = trimmed ? null : page.nextToken();
                slice.nextToken = next;
                slice.done = next == null;
                token = next;
                done = slice.done;
            }

            boolean hitSliceCap = false;
            if (bounded) {
                int acceptOutcome = accumulator.acceptAllBounded(keptEntries, isCancelled, slice.obsolete::get);
                if (acceptOutcome == SlotAccumulator.ACCEPT_OBSOLETE) {
                    slice.releaseMemory();
                    return;
                }
                hitSliceCap = acceptOutcome == SlotAccumulator.ACCEPT_SLICE_CAP;
                if (hitSliceCap || accumulator.localListed() > boundedListedLimit) {
                    synchronized (slice.lock) {
                        slice.nextToken = null;
                        slice.done = true;
                    }
                    done = true;
                }
            } else {
                accumulator.acceptAll(keptEntries, isCancelled);
            }
            if (done) {
                SlotResult result = accumulator.finish(isCancelled);
                int listed = accumulator.localListed();
                int kept = accumulator.localKept();
                int[] listedAt = bounded ? accumulator.listedAtKept() : null;
                synchronized (slice.lock) {
                    slice.listedCount = listed;
                    slice.keptCount = kept;
                    slice.listedAtKept = listedAt;
                    slice.result = result;
                }
                if (bounded) {
                    onProgress.run();
                }
                return;
            }
            if (bounded || pagesNow >= 2) {
                onProgress.run();
            }
        }
        if (bounded && slice.obsolete.get()) {
            slice.releaseMemory();
            return;
        }
        throw new TaskCancelledException("listing cancelled");
    }

    /**
     * Wraps a slot loop's item consumer to {@link PlanningCpuTracker#checkpointCurrentThread() checkpoint} after the last
     * slot. Slots are handed out in order, so the loop that processes the last one stops right after it, on the same
     * thread, and that stop can let another thread finish planning.
     */
    private static BiConsumer<Releasable, Integer> checkpointAfterLastSlot(int size, BiConsumer<Releasable, Integer> consumer) {
        return (releasable, i) -> {
            try {
                consumer.accept(releasable, i);
            } finally {
                if (i == size - 1) {
                    PlanningCpuTracker.checkpointCurrentThread();
                }
            }
        };
    }

    /** An {@link Iterator} over the integers {@code [0, count)}. */
    private static Iterator<Integer> indexIterator(int count) {
        return new Iterator<>() {
            private int next = 0;

            @Override
            public boolean hasNext() {
                return next < count;
            }

            @Override
            public Integer next() {
                if (next >= count) {
                    throw new NoSuchElementException();
                }
                return next++;
            }
        };
    }

    /**
     * The one line a listing reports for everything {@code file_exclusions} dropped from it, however many objects that
     * is, counted against everything the resource pattern selected (kept plus dropped). Callers log it at DEBUG, since
     * the default exclusion list makes it fire on every folder a Spark or Hadoop job wrote, and attach it to an empty
     * listing, where it is the reason the resolver's "matched no files" error gives.
     */
    private static String exclusionNotice(
        int excludedCount,
        int matchedCount,
        String prefix,
        String excludedExample,
        String excludedExampleEntry
    ) {
        // Use only the last non-empty path segment of the prefix so warnings remain distinct across
        // segments of a comma list (needed for exact-text dedup in NoticeBuffer) without leaking the
        // full storage URI.
        String trimmed = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
        String prefixName = StoragePath.objectName(trimmed);
        String under = prefixName.isEmpty() ? "" : " under [" + prefixName + "]";
        if (ExclusionConfig.NameFilter.FOLDER_SKIP.equals(excludedExampleEntry)) {
            return excludedCount
                + " of "
                + (matchedCount + excludedCount)
                + " objects in the folder"
                + under
                + (excludedCount == 1 ? " was skipped" : " were skipped")
                + ", excluded by the ["
                + ExclusionConfig.CONFIG_FILE_EXCLUSIONS
                + "] dataset setting or because the name does not imply the dataset format, for example ["
                + excludedExample.substring(excludedExample.lastIndexOf('/') + 1)
                + "]";
        }
        return excludedCount
            + " of "
            + (matchedCount + excludedCount)
            + " objects matching the resource"
            + under
            + (excludedCount == 1 ? " was excluded by the [" : " were excluded by the [")
            + ExclusionConfig.CONFIG_FILE_EXCLUSIONS
            + "] dataset setting, for example ["
            + excludedExample.substring(excludedExample.lastIndexOf('/') + 1)
            + "] which matched entry ["
            + excludedExampleEntry
            + "]";
    }

    /**
     * Mutates {@code matched}: appends {@code entry} when there are no {@code _file.*} hints or it matches them,
     * then returns {@code anchor} unchanged. Otherwise leaves {@code matched} alone and returns {@code anchor} if
     * set, else this reject, as the schema-inference stash. The discovered-files cap fires only on a kept file, so a
     * {@code _file.*} filter can hold the kept set under the cap while listing continues. An all-pruned result is
     * genuinely zero rows, but the resolver needs one file to infer schema; the caller promotes a stashed anchor when
     * {@code matched} is empty and the listing is untruncated. A listing that stopped short does not promote:
     * the rejects seen are only those ahead of where it stopped, so the stash is not a property of the dataset.
     * That also keeps a genuine {@code _file.*} miss out of {@link #expandGlobWithRewriteFallback}'s rewrite-only retry.
     * <p>
     * One stashed file is intentional. The previous post-filter path returned every pre-filter match when
     * {@code _file.*} emptied the list, which would put those files back under {@code max_discovered_files} and
     * undo the cap split. Union across pruned files that contribute no rows is not worth holding the full glob.
     * The donor is the first listing-order reject, not a {@code file_order} pick over the pre-filter set.
     */
    /**
     * Reserves heap for the entries retained since the last reservation, a batch at a time.
     * <p>
     * One batch is a provider page, so a walk reserves about as often as it fetches, and the check itself costs a
     * comparison per entry rather than a breaker call. The reservation is deliberately one batch AHEAD of nothing:
     * a dataset the node cannot hold trips partway through its listing rather than once the whole thing is built,
     * which is the only ordering that lets the breaker do its job here.
     *
     * @param flush reserve whatever is left over, however small - for the end of a walk
     * @return the new high-water mark, to be passed back on the next call
     */
    /** For a caller with no query behind it: a listing nobody can cancel because nobody is waiting on it. */
    public static final BooleanSupplier NEVER_CANCELLED = () -> false;

    /**
     * Aborts a listing whose query is gone. Listing a large dataset is many sequential page requests and nothing
     * downstream can shorten that, so a cancelled query would otherwise keep paying for pages whose result is
     * discarded. The flat drain tests cancel
     * before {@code hasNext()} so a walk that keeps nothing still stops; the keep-path check remains so a
     * matching walk aborts without waiting for the next loop.
     */
    private static void throwIfCancelled(BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean()) {
            throw new TaskCancelledException("listing cancelled");
        }
    }

    private static int reserveRetained(PlanningMemory memory, int retained, int reservedUpTo, boolean flush) {
        if (retained <= reservedUpTo || (flush == false && retained < reservedUpTo + LISTING_RESERVE_BATCH)) {
            return reservedUpTo;
        }
        memory.reserve((long) (retained - reservedUpTo) * FileList.LISTING_BYTES_PER_ENTRY);
        return retained;
    }

    private static StorageEntry addOrStashAnchor(
        StorageEntry entry,
        FileMetadataFilter fileHints,
        List<StorageEntry> matched,
        @Nullable StorageEntry anchor,
        int maxDiscoveredFiles
    ) {
        return addOrStashAnchor(entry, fileHints, matched, anchor, maxDiscoveredFiles, null);
    }

    private static StorageEntry addOrStashAnchor(
        StorageEntry entry,
        FileMetadataFilter fileHints,
        List<StorageEntry> matched,
        @Nullable StorageEntry anchor,
        int maxDiscoveredFiles,
        @Nullable WalkDiagnostics walk
    ) {
        if (fileHints.isEmpty() || fileHints.matches(entry)) {
            matched.add(entry);
            checkDiscoveredFilesLimit(matched.size(), maxDiscoveredFiles, walk);
            return anchor;
        }
        return anchor != null ? anchor : entry;
    }

    /**
     * One-file listing used when partition hints prune every folder. The leftover file is a schema-inference
     * stash, not the dataset: closed-range post-filter is skipped so it cannot empty the listing, and
     * {@link FileList#isInferenceAnchor()} tells stats pushdown the footer is not the whole glob.
     */
    private static FileList inferenceAnchorListing(
        List<StorageEntry> files,
        String pattern,
        @Nullable PartitionMetadata partitionMetadata,
        List<String> notices
    ) {
        return new GenericFileList(files, pattern, partitionMetadata, notices, false, true);
    }

    /**
     * First glob-matching file under a pruned directory that binds every walk-seen partition key. Directory
     * placeholders, exclusion-policy hits, and files missing a walk-listed key (a stray) are skipped. A
     * {@code _file.*} reject is still the one-file stash. Provider failures on one dir try the next; a
     * failure on the last dir is surfaced so a single-directory probe cannot turn a 503 into a glob miss.
     * That last-dir rule only holds because the caller falls back to the flat listing, which then
     * surfaces a 503 that this method swallowed on every earlier directory. Cancel aborts. Stops at
     * the first keep rather than draining the subtree.
     */
    @Nullable
    private static StorageEntry findAnchor(
        StorageProvider provider,
        List<StoragePath> prunedDirs,
        StoragePath listingPrefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        FileMetadataFilter fileHints,
        Set<String> requiredKeys,
        BooleanSupplier cancelled,
        int maxListedObjects,
        @Nullable WalkLayout layout
    ) throws IOException {
        if (prunedDirs.isEmpty()) {
            return null;
        }
        String prefixStr = listingPrefix.toString();
        boolean recursive = matcher.needsRecursion();
        int listed = 0;
        for (int d = 0; d < prunedDirs.size(); d++) {
            StoragePath dir = prunedDirs.get(d);
            throwIfCancelled(cancelled);
            StorageEntry found = null;
            try (StorageIterator iterator = provider.listObjects(dir, recursive)) {
                while (iterator.hasNext()) {
                    throwIfCancelled(cancelled);
                    StorageEntry entry = iterator.next();
                    listed++;
                    checkListedObjectsLimit(listed, maxListedObjects);
                    String entryPath = entry.path().toString();
                    String relativePath = entryPath.startsWith(prefixStr)
                        ? entryPath.substring(prefixStr.length())
                        : entry.path().objectName();
                    if (relativePath.isEmpty() || relativePath.endsWith("/")) {
                        continue;
                    }
                    if (matcher.matches(relativePath) == false) {
                        continue;
                    }
                    if (nameFilter.excludedBy(relativePath) != null) {
                        continue;
                    }
                    if (requiredKeys.isEmpty() == false && bindsWalkKeys(entry, requiredKeys) == false) {
                        continue;
                    }
                    if (matchesTemplateLiterals(layout, entry) == false) {
                        continue;
                    }
                    List<StorageEntry> kept = new ArrayList<>(1);
                    StorageEntry stash = addOrStashAnchor(entry, fileHints, kept, null, Integer.MAX_VALUE);
                    found = kept.isEmpty() == false ? kept.get(0) : stash;
                    break;
                }
            } catch (IOException | UncheckedIOException | ExternalUnavailableException e) {
                if (found != null) {
                    return found;
                }
                Throwable t = e instanceof UncheckedIOException u ? u.getCause() : e;
                if (d == prunedDirs.size() - 1) {
                    if (isMissingPrefix(t)) {
                        return null;
                    }
                    if (e instanceof UncheckedIOException u) {
                        throw u.getCause();
                    }
                    throw e;
                }
                logger.debug(() -> "Anchor probe of pruned dir [" + dir + "] failed; trying next", e);
                continue;
            } catch (ListedObjectsLimitException e) {
                if (found != null) {
                    return found;
                }
                logger.debug(() -> "Anchor probe of pruned dir [" + dir + "] hit the listed-objects cap; falling through", e);
                return null;
            }
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /** Whether {@code entry}'s path binds every Hive key the walk listed (first {@code key=} of each name). */
    private static boolean bindsWalkKeys(StorageEntry entry, Set<String> requiredKeys) {
        for (String key : requiredKeys) {
            if (hivePartitionValue(entry.path(), key) == null) {
                return false;
            }
        }
        return true;
    }

    /**
     * Overlay walk-seen types onto the one-file detection for shared keys, then rebuild values for that file
     * so a peeked {@code month=abc} keeps {@code month} KEYWORD rather than the leftover folder's INTEGER.
     */
    @Nullable
    /**
     * Widens detected column types with folder values the walk saw. Never replaces a file-proven
     * wider type with a narrower folder type. Type-only: truncated listings strip per-file values
     * anyway, and the inference-anchor caller rehydrates values itself.
     */
    private static PartitionMetadata overlayWalkTypes(@Nullable PartitionMetadata detected, Map<String, DataType> walkFullTypes) {
        if (detected == null || walkFullTypes == null || walkFullTypes.isEmpty()) {
            return detected;
        }
        Map<String, DataType> overlayed = new LinkedHashMap<>(detected.partitionColumns());
        boolean changed = false;
        for (Map.Entry<String, DataType> e : overlayed.entrySet()) {
            DataType walkType = walkFullTypes.get(e.getKey());
            if (walkType != null && shouldWidenWithWalk(e.getValue(), walkType)) {
                overlayed.put(e.getKey(), walkType);
                changed = true;
            }
        }
        if (changed == false) {
            return detected;
        }
        return detected.retyped(overlayed);
    }

    /**
     * Whether {@code walkType} is a strictly wider Hive partition type than {@code detected}.
     * KEYWORD is widest; INTEGER ⊂ LONG ⊂ DOUBLE. Incomparable pairs keep the file-proven type.
     */
    private static boolean shouldWidenWithWalk(DataType detected, DataType walkType) {
        if (detected == walkType) {
            return false;
        }
        if (detected == DataType.KEYWORD) {
            return false;
        }
        if (walkType == DataType.KEYWORD) {
            return true;
        }
        if (detected == DataType.INTEGER) {
            return walkType == DataType.LONG || walkType == DataType.DOUBLE || walkType == DataType.UNSIGNED_LONG;
        }
        if (detected == DataType.LONG) {
            return walkType == DataType.DOUBLE;
        }
        return false;
    }

    /**
     * The partition columns a listing carries, decided entirely by the resolved {@link PartitionConfig}. One input,
     * one decision: no separate enable flag and no raw settings map alongside it.
     */
    static PartitionMetadata detectPartitions(List<StorageEntry> files, PartitionConfig partitionConfig, Consumer<String> warningSink) {
        if (PartitionConfig.Strategy.NONE == partitionConfig.strategy()) {
            return null;
        }
        PartitionDetector detector = resolveDetector(partitionConfig);
        if (detector == null) {
            return null;
        }
        PartitionMetadata result = detector.detect(files, warningSink);
        if (result == null || result.isEmpty()) {
            return null;
        }
        return result;
    }

    /** Whether the glob's first segment is the recursive wildcard — the shape the partition-pruning walk narrows. */
    private static boolean globstarLeads(String glob) {
        return glob.equals("**") || glob.startsWith("**/");
    }

    /**
     * True when listing this glob would walk or fan out instead of one prefix LIST.
     * Paged discovery declines those shapes. A leading globstar with a literal prefix is
     * one recursive LIST, not a walk: {@link #needsRecursiveListing} already sets that flag.
     */
    public static boolean wouldWalkOrFanOut(
        @Nullable StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig
    ) {
        return wouldWalkOrFanOut(prefix, glob, hints, partitionConfig, null);
    }

    /**
     * Same as {@link #wouldWalkOrFanOut(StoragePath, String, List, PartitionConfig)}, with a
     * folder range that wouldWalk treats as a closed prune over the whole listing.
     */
    public static boolean wouldWalkOrFanOut(
        @Nullable StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange
    ) {
        if (wouldWalk(prefix, glob, hints, partitionConfig, folderRange)) {
            return true;
        }
        return wouldFanOut(glob);
    }

    /**
     * Brace / fully-concrete expansion that lists by probing keys or prefix fan-out rather than
     * one prefix LIST. A globstar or wildcard after a single literal prefix is not fan-out.
     */
    static boolean wouldFanOut(String glob) {
        GlobMatcher matcher = new GlobMatcher(glob);
        if (matcher.enumerateKeys(1) != null) {
            return true;
        }
        return matcher.enumeratesMultiplePrefixes();
    }

    /** Whether a prefix LIST must recurse to satisfy {@code glob}. */
    public static boolean needsRecursiveListing(String glob) {
        return new GlobMatcher(glob).needsRecursion();
    }

    /**
     * Returns {@code true} when {@code path} is a single non-folder resource whose parsed
     * {@link StoragePath} and {@link GlobMatcher} prove all of the following:
     * <ul>
     *     <li>Zero {@code **} globstar segments.</li>
     *     <li>Every directory segment before the filename is provably non-empty (rejects bare
     *         {@code *}, {@code {a,}}, and empty {@code //} segments).</li>
     *     <li>Total directory segment count is at least {@code templateSegments.size()}.</li>
     *     <li>Every {@link TemplatePartitionDetector.TemplateSegment.Literal} in the right-aligned
     *         template matches an exact fixed literal directory segment of the same value.</li>
     * </ul>
     */
    public static boolean matchesFixedNonEmptyTemplate(
        @Nullable String path,
        List<TemplatePartitionDetector.TemplateSegment> templateSegments
    ) {
        if (path == null
            || path.isEmpty()
            || templateSegments == null
            || templateSegments.isEmpty()
            || isCommaSeparatedList(path)
            || isFolderResource(path)) {
            return false;
        }
        StoragePath sp;
        try {
            sp = StoragePath.of(path);
        } catch (IllegalArgumentException e) {
            return false;
        }
        if (sp.path().endsWith("/")) {
            return false;
        }
        List<GlobMatcher.DirectorySegment> dirs = new ArrayList<>();
        if (sp.isPattern()) {
            if (addNonEmptyLiteralDirs(sp.patternPrefix().path(), true, dirs) == false) {
                return false;
            }
            List<GlobMatcher.DirectorySegment> globDirs;
            try {
                globDirs = new GlobMatcher(sp.globPart()).fixedNonEmptyDirectorySegments();
            } catch (IllegalArgumentException e) {
                return false;
            }
            if (globDirs == null) {
                return false;
            }
            dirs.addAll(globDirs);
        } else {
            String full = sp.path();
            int lastSlash = full.lastIndexOf('/');
            if (lastSlash >= 0 && addNonEmptyLiteralDirs(full.substring(0, lastSlash + 1), true, dirs) == false) {
                return false;
            }
        }
        if (dirs.size() < templateSegments.size()) {
            return false;
        }
        int start = dirs.size() - templateSegments.size();
        for (int i = 0; i < templateSegments.size(); i++) {
            switch (templateSegments.get(i)) {
                case TemplatePartitionDetector.TemplateSegment.Literal(String value) -> {
                    if (value.equals(dirs.get(start + i).literal()) == false) {
                        return false;
                    }
                }
                case TemplatePartitionDetector.TemplateSegment.Placeholder ignored -> {
                }
                case TemplatePartitionDetector.TemplateSegment.Composite ignored -> {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean addNonEmptyLiteralDirs(
        String dirPath,
        boolean allowLeadingAndTrailingSlash,
        List<GlobMatcher.DirectorySegment> out
    ) {
        if (dirPath.isEmpty()) {
            return true;
        }
        String trimmed = dirPath;
        if (allowLeadingAndTrailingSlash) {
            if (trimmed.startsWith("/")) {
                trimmed = trimmed.substring(1);
            }
            if (trimmed.endsWith("/")) {
                trimmed = trimmed.substring(0, trimmed.length() - 1);
            }
        }
        if (trimmed.isEmpty()) {
            return true;
        }
        for (String seg : trimmed.split("/", -1)) {
            if (seg.isEmpty()) {
                return false;
            }
            out.add(new GlobMatcher.DirectorySegment(seg));
        }
        return true;
    }

    /**
     * Whether this pattern would try the partition walk. A file-set bound is applied after a successful
     * walk rather than skipping it: a prefix drain of the dataset is the case the walk exists to avoid.
     * A walk that withdraws still falls through to the bounded flat drain, which applies the value filter
     * and keeps a subset.
     * <p>
     * It is the gate at the walk in {@link #doExpandGlob} and {@link #doExpandGlobAsync}, lifted out so the
     * condition reads as one named question rather than a conjunction written inline. Async walk is
     * independent of prefix fan-out eligibility.
     */
    static boolean wouldWalk(String glob, @Nullable List<PartitionFilterHint> hints, PartitionConfig partitionConfig) {
        return wouldWalk(null, glob, hints, partitionConfig, null);
    }

    static boolean wouldWalk(
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange
    ) {
        return wouldWalk(null, glob, hints, partitionConfig, folderRange);
    }

    public static boolean wouldWalk(
        @Nullable StoragePath prefix,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange
    ) {
        if (partitionPruningHints(hints).isEmpty() && folderRange == null) {
            return false;
        }
        if (walkableGlob(glob) && walkableStrategy(partitionConfig)) {
            return true;
        }
        return walkableTemplate(prefix, glob, partitionConfig);
    }

    private static boolean walkableTemplate(@Nullable StoragePath prefix, String glob, PartitionConfig partitionConfig) {
        if (templateValueFilter(partitionConfig) == false) {
            return false;
        }
        if (prefix == null) {
            return false;
        }
        return TemplatePartitionDetector.walkLayout(prefix, glob, partitionConfig.pathTemplate()) != null;
    }

    @Nullable
    public static String walkPathTemplate(PartitionConfig partitionConfig) {
        return partitionConfig != null && PartitionConfig.Strategy.TEMPLATE == partitionConfig.strategy()
            ? partitionConfig.pathTemplate()
            : null;
    }

    /**
     * Whether {@code glob} is a shape the partition walk can narrow: a leading {@code **}, or a leading Hive
     * {@code key=*} segment. {@code year=*}/{@code city=*} is the keyed form a multi-value hint no longer rewrites.
     * A keyed glob may descend an unhinted leading {@code key=*} when a hinted key of that glob is still pending.
     * A {@code **} glob crosses a bounded run of leading unhinted {@code key=value} levels, then withdraws if
     * the hint has still not appeared.
     */
    private static boolean walkableGlob(String glob) {
        if (globstarLeads(glob)) {
            return true;
        }
        int slash = glob.indexOf('/');
        String first = slash < 0 ? glob : glob.substring(0, slash);
        if (PartitionValueMatcher.folderKey(first) == null) {
            return false;
        }
        int eq = first.indexOf('=');
        return "*".equals(first.substring(eq + 1));
    }

    /**
     * Whether the Hive value filter may bind any hinted column on {@code glob}: a walkable glob, or one with a bare
     * {@code *} directory level, which matches {@code key=value} folders without naming their key. The filter and
     * the listing-cache identity both ask this, so they agree on this shape.
     */
    private static boolean hiveValueFilterGlob(String glob) {
        return walkableGlob(glob) || glob.startsWith("*/") || glob.contains("/*/");
    }

    /**
     * Whether {@code glob} names a Hive {@code key=} folder anywhere — a leading {@code key=*}, a later
     * {@code month=*}, or a globbed value such as {@code region=*-x}. Broader than {@link #walkableGlob}: the walk
     * still needs a leading {@code key=*} or {@code **}, but the flat value filter can bind any of these segments.
     */
    private static boolean hiveKeyedGlob(String glob) {
        if (walkableGlob(glob)) {
            return true;
        }
        int from = 0;
        while (from < glob.length()) {
            int slash = glob.indexOf('/', from);
            String segment = slash < 0 ? glob.substring(from) : glob.substring(from, slash);
            if (PartitionValueMatcher.folderKey(segment) != null) {
                return true;
            }
            if (slash < 0) {
                return false;
            }
            from = slash + 1;
        }
        return false;
    }

    /** Whether {@code glob} has a Hive {@code key=} segment named {@code column}. */
    private static boolean globNamesHiveColumn(String glob, String column) {
        int from = 0;
        while (from < glob.length()) {
            int slash = glob.indexOf('/', from);
            String segment = slash < 0 ? glob.substring(from) : glob.substring(from, slash);
            if (column.equals(PartitionValueMatcher.folderKey(segment))) {
                return true;
            }
            if (slash < 0) {
                return false;
            }
            from = slash + 1;
        }
        return false;
    }

    /**
     * Whether the resolved strategy licenses matching {@code key=value} folders during the listing walk: {@code HIVE}
     * always; {@code AUTO} when there is no legacy whole-segment template (that is, {@code pathTemplate} is
     * {@code null}, has a {@code Composite} segment, or names no columns — {@code AutoPartitionDetector} only
     * delegates to {@code TEMPLATE} for legacy whole-segment templates). {@code TEMPLATE} walks by position when
     * the glob has fixed depth ({@link #walkableTemplate}); {@code NONE} has no partition columns. {@code TEMPLATE}
     * still value-filters a flat listing when the walk withdraws.
     */
    private static boolean walkableStrategy(PartitionConfig config) {
        return switch (config.strategy()) {
            case HIVE -> true;
            case AUTO -> TemplatePartitionDetector.isAutoUsableTemplate(config.pathTemplate()) == false;
            case TEMPLATE, NONE -> false;
        };
    }

    /**
     * Up-front shadow-widening check before emitting page 1 of a post-walk survivor scan. Rejects when the
     * walk's full column types (including shadow values from pruned subtrees) differ from the query's
     * established partition schema.
     */
    public static boolean validateWalkSchema(
        Set<String> prunedColumns,
        Map<String, DataType> columnFullTypes,
        @Nullable PartitionMetadata partitionInfo
    ) {
        if (prunedColumns.isEmpty() || partitionInfo == null) {
            return true;
        }
        return typesConsistent(columnFullTypes, partitionInfo.partitionColumns(), false);
    }

    /**
     * Per-page or accumulated walk validation evidence: raw partition type summaries plus optional Hive
     * key-presence shape ({@code null} for template layouts, whose keys are fixed by the template).
     */
    public static final class WalkPageEvidence {
        private final Map<String, HivePartitionDetector.TypeEvidence> types;
        @Nullable
        private HivePartitionDetector.KeyShape hiveShape;

        public WalkPageEvidence(Map<String, HivePartitionDetector.TypeEvidence> types, @Nullable HivePartitionDetector.KeyShape hiveShape) {
            this.types = types;
            this.hiveShape = hiveShape;
        }

        public static WalkPageEvidence empty() {
            return new WalkPageEvidence(new HashMap<>(), null);
        }

        public void merge(WalkPageEvidence other) {
            merge(other, null);
        }

        public void merge(WalkPageEvidence other, @Nullable Map<String, DataType> trackedColumns) {
            for (Map.Entry<String, HivePartitionDetector.TypeEvidence> e : other.types.entrySet()) {
                if (trackedColumns != null && trackedColumns.containsKey(e.getKey()) == false) {
                    continue;
                }
                types.computeIfAbsent(e.getKey(), ignored -> new HivePartitionDetector.TypeEvidence()).merge(e.getValue());
            }
            if (other.hiveShape != null) {
                if (hiveShape == null) {
                    hiveShape = new HivePartitionDetector.KeyShape();
                }
                hiveShape.merge(other.hiveShape);
            }
        }

        public boolean isEmpty() {
            return types.isEmpty() && hiveShape == null;
        }

        public Map<String, HivePartitionDetector.TypeEvidence> types() {
            return types;
        }

        @Nullable
        public HivePartitionDetector.KeyShape hiveShape() {
            return hiveShape;
        }
    }

    /**
     * Collects per-page {@link WalkPageEvidence} (raw partition type evidence and, for Hive layouts,
     * the key-presence shape) after confirming the page still proves every pruned column. Returns
     * {@code null} when a stray file or inconsistent shape breaks detection on this page.
     * Declared columns are skipped for type evidence because their type is fixed by configuration,
     * while their keys are still tracked in the Hive shape.
     */
    @Nullable
    public static WalkPageEvidence collectWalkPageEvidence(
        List<StorageEntry> validationEntries,
        PartitionConfig partitionConfig,
        Set<String> prunedColumns
    ) {
        if (prunedColumns.isEmpty() || validationEntries.isEmpty()) {
            return WalkPageEvidence.empty();
        }
        PartitionMetadata detected = detectPartitions(validationEntries, partitionConfig, ignored -> {});
        if (walkPruningProven(prunedColumns, detected) == false) {
            return null;
        }
        Map<String, DataType> declaredTypes = partitionConfig.declaredTypes();
        String template = partitionConfig.strategy() == PartitionConfig.Strategy.TEMPLATE ? partitionConfig.pathTemplate() : null;
        HivePartitionDetector.KeyShape hiveShape = null;
        if (template == null) {
            hiveShape = new HivePartitionDetector.KeyShape();
            LinkedHashMap<String, String> scratch = new LinkedHashMap<>();
            for (StorageEntry entry : validationEntries) {
                if (hiveShape.observe(entry.path(), scratch) == false) {
                    return null;
                }
            }
            if (hiveShape.isConsistent() == false) {
                return null;
            }
        }
        Map<String, HivePartitionDetector.TypeEvidence> evidence = Maps.newHashMapWithExpectedSize(detected.partitionColumns().size());
        for (String col : detected.partitionColumns().keySet()) {
            if (declaredTypes.containsKey(col)) {
                continue;
            }
            HivePartitionDetector.TypeEvidence colEvidence = new HivePartitionDetector.TypeEvidence();
            for (StorageEntry entry : validationEntries) {
                FoundValue found = template != null
                    ? templatePartitionValue(entry.path(), col, template)
                    : hivePartitionValue(entry.path(), col);
                if (found != null) {
                    colEvidence.observe(found.value());
                }
            }
            evidence.put(col, colEvidence);
        }
        return new WalkPageEvidence(evidence, hiveShape);
    }

    /**
     * Merges one ordered page's {@link WalkPageEvidence} into {@code accumulated}, fails closed if the
     * merged Hive key shape becomes inconsistent, and verifies that every column present in
     * {@code columnFullTypes} can still converge to its walk type. Narrower survivor evidence (e.g.
     * integer survivors when a pruned directory widened the column to keyword) remains valid even at
     * EOF; only evidence that would widen past {@code columnFullTypes} fails validation.
     */
    public static boolean mergeAndValidateWalkEvidence(
        @Nullable WalkPageEvidence pageEvidence,
        WalkPageEvidence accumulated,
        Map<String, DataType> columnFullTypes,
        boolean isOrderedEof
    ) {
        if (pageEvidence != null) {
            accumulated.merge(pageEvidence, columnFullTypes);
        }
        if (accumulated.hiveShape != null && accumulated.hiveShape.isConsistent() == false) {
            return false;
        }
        if (accumulated.types.isEmpty()) {
            return true;
        }
        for (Map.Entry<String, HivePartitionDetector.TypeEvidence> e : accumulated.types.entrySet()) {
            DataType fullType = columnFullTypes.get(e.getKey());
            if (fullType == null) {
                continue;
            }
            if (e.getValue().canConvergeTo(fullType) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Checks that one page emitted by a post-walk survivor coordinator still proves every pruned partition
     * column and matches the walk's inferred full types using {@link WalkPageEvidence}.
     */
    public static boolean validateWalkPage(
        List<StorageEntry> validationEntries,
        PartitionConfig partitionConfig,
        Set<String> prunedColumns,
        Map<String, DataType> columnFullTypes
    ) {
        if (prunedColumns.isEmpty() || validationEntries.isEmpty()) {
            return true;
        }
        WalkPageEvidence evidence = collectWalkPageEvidence(validationEntries, partitionConfig, prunedColumns);
        if (evidence == null) {
            return false;
        }
        return mergeAndValidateWalkEvidence(evidence, WalkPageEvidence.empty(), columnFullTypes, true);
    }

    private static boolean typesConsistent(Map<String, DataType> fullTypes, Map<String, DataType> observedTypes, boolean allowNarrower) {
        for (Map.Entry<String, DataType> e : observedTypes.entrySet()) {
            DataType fullType = fullTypes.get(e.getKey());
            if (fullType == null || fullType == e.getValue()) {
                continue;
            }
            if (allowNarrower == false || shouldWidenWithWalk(e.getValue(), fullType) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * A folder prune is trusted only when the pruned listing itself detects the pruned-on column as a partition
     * column. A stray file outside the {@code key=value} structure breaks detection and makes the column a data
     * column whose values could live anywhere; this check turns that from silently dropped rows into a flat
     * re-listing. Passes only on the pruned columns; non-pruned column types are verified by
     * {@link #walkTypesConsistent}.
     */
    private static boolean walkPruningProven(Set<String> prunedColumns, @Nullable PartitionMetadata metadata) {
        if (prunedColumns.isEmpty()) {
            return true;
        }
        return metadata != null && metadata.partitionColumns().keySet().containsAll(prunedColumns);
    }

    /**
     * Verifies that the walk did not narrow the type of any non-pruned partition column relative to what the full
     * value set (including values inside pruned subtrees) would produce. A pruned subtree may be the sole source of
     * a type-widening folder value for another column: e.g. {@code year=2023/month=abc} (widening {@code month} to
     * keyword) pruned by {@code year >= 2024} — the walked listing sees only {@code month=06} and detects
     * {@code month} as integer, while the flat listing would detect it as keyword. No file is dropped, but the
     * declared schema would differ. The walk addresses this by peeking one level into pruned dirs to capture shadow
     * values (see {@code PartitionPruningWalk}); this method checks whether those shadow values change any
     * column's inferred type — including pruned columns, whose walked type may narrow when only matching
     * folders survive (e.g. {@code month=06} is INTEGER alone but KEYWORD with {@code month=abc} present).
     *
     * <p><b>Residual limitation.</b> The peek is one level deep: if the type-widening value is more than one
     * level inside the pruned subtree (e.g. {@code a=1/b=x/month=abc} pruned at {@code a}), the divergence in
     * {@code month}'s type is not detected. Such cases are unusual (consistent partition layouts rarely vary type
     * across different parent subtrees) and a flat re-listing is the safe fallback for any undetected case.
     */
    private static boolean walkTypesConsistent(PartitionPruningWalk.WalkResult walk, @Nullable PartitionMetadata metadata) {
        if (metadata == null || walk.prunedColumns().isEmpty()) {
            return true;
        }
        return typesConsistent(walk.columnFullTypes(), metadata.partitionColumns(), false);
    }

    /**
     * Hint columns that actually occur as a partition folder in the files this listing saw. A data-column hint
     * ({@code status == "ok"}) never does, and demanding it would reject every real partition prune.
     */
    private static List<String> observedPrunedColumns(
        List<StorageEntry> filtered,
        List<StorageEntry> excluded,
        PartitionConfig config,
        @Nullable List<PartitionFilterHint> hints
    ) {
        List<String> columns = new ArrayList<>();
        for (PartitionFilterHint hint : partitionPruningHints(hints)) {
            String column = hint.columnName();
            if (columns.contains(column)) {
                continue;
            }
            if (columnObserved(filtered, column, config) || columnObserved(excluded, column, config)) {
                columns.add(column);
            }
        }
        return columns;
    }

    private static boolean columnObserved(List<StorageEntry> files, String column, PartitionConfig config) {
        String template = config.pathTemplate();
        for (StorageEntry file : files) {
            if (hivePartitionValue(file.path(), column) != null) {
                return true;
            }
            if (template != null && templatePartitionValue(file.path(), column, template) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a flat value prune may stand. The walk applies {@link #walkPruningProven} and
     * {@link #walkTypesConsistent} only to a walk that finished; a withdraw (unhinted parent, no
     * {@code listChildren}) never does. The filtered files have to detect every pruned column, and their types
     * have to match the files the filter dropped — a stray makes the column file data, and a dropped
     * {@code month=abc} is what keeps {@code month} a keyword. A failed check puts the files back;
     * {@link #withoutFoldersOutsideClosedRange} is skipped on that untrusted put-back, and on a walk
     * the caller already rejected, so a closed range cannot undo the superset.
     */
    private static boolean valueFilterTrusted(
        List<StorageEntry> filtered,
        List<StorageEntry> excluded,
        PartitionConfig config,
        List<String> prunedColumns
    ) {
        PartitionMetadata filteredMeta = detectPartitions(filtered, config, ignored -> {});
        if (filteredMeta == null || filteredMeta.partitionColumns().keySet().containsAll(prunedColumns) == false) {
            return false;
        }
        List<StorageEntry> all = new ArrayList<>(filtered.size() + excluded.size());
        all.addAll(filtered);
        all.addAll(excluded);
        PartitionMetadata fullMeta = detectPartitions(all, config, ignored -> {});
        if (fullMeta == null) {
            return false;
        }
        for (Map.Entry<String, DataType> column : filteredMeta.partitionColumns().entrySet()) {
            DataType fullType = fullMeta.partitionColumns().get(column.getKey());
            if (fullType != null && fullType != column.getValue()) {
                return false;
            }
        }
        return true;
    }

    /**
     * The hints that may prune {@code key=value} folders during the listing walk: every non-{@code _file.*} filter
     * column. Also the exact hint set the cache key carries for a walk-eligible pattern — see {@link ListingIdentity}.
     */
    public static List<PartitionFilterHint> partitionPruningHints(@Nullable List<PartitionFilterHint> hints) {
        if (hints == null || hints.isEmpty()) {
            return List.of();
        }
        List<PartitionFilterHint> partitionHints = new ArrayList<>();
        for (PartitionFilterHint hint : hints) {
            if (FileMetadataColumns.isFileMetadataColumn(hint.columnName()) == false && hint.values().isEmpty() == false) {
                partitionHints.add(hint);
            }
        }
        return partitionHints;
    }

    /**
     * Aborts when a listing kept more files than {@code maxDiscoveredFiles}. Public so a cached
     * listing can be re-checked after a live cap drop without expanding again.
     */
    public static void checkDiscoveredFilesLimit(int discoveredCount, int maxDiscoveredFiles) {
        checkDiscoveredFilesLimit(discoveredCount, maxDiscoveredFiles, null);
    }

    static void checkDiscoveredFilesLimit(int discoveredCount, int maxDiscoveredFiles, @Nullable WalkDiagnostics walk) {
        checkDiscoveredFilesLimit(discoveredCount, maxDiscoveredFiles, walk, false);
    }

    static void checkDiscoveredFilesLimit(int discoveredCount, int maxDiscoveredFiles, @Nullable WalkDiagnostics walk, boolean midStream) {
        if (discoveredCount > maxDiscoveredFiles) {
            throw new DiscoveredFilesLimitException(discoveredCount, maxDiscoveredFiles, walk, midStream);
        }
    }

    static void checkListedObjectsLimit(int listedCount, int maxListedObjects) {
        checkListedObjectsLimit(listedCount, maxListedObjects, null);
    }

    static void checkListedObjectsLimit(int listedCount, int maxListedObjects, @Nullable WalkDiagnostics walk) {
        checkListedObjectsLimit(listedCount, maxListedObjects, walk, false);
    }

    static void checkListedObjectsLimit(int listedCount, int maxListedObjects, @Nullable WalkDiagnostics walk, boolean midStream) {
        if (listedCount > maxListedObjects) {
            throw new ListedObjectsLimitException(listedCount, maxListedObjects, walk, midStream);
        }
    }

    public static FileList expandCommaSeparated(String pathList, StorageProvider provider) throws IOException {
        return expandCommaSeparated(pathList, provider, null, (Map<String, Object>) null);
    }

    public static FileList expandCommaSeparated(
        String pathList,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config
    ) throws IOException {
        return doExpandCommaSeparated(
            pathList,
            provider,
            hints,
            PartitionConfig.fromConfig(config),
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ExclusionConfig.fromConfig(config).compile(),
            FileOrderConfig.forListing(config),
            PlanningMemory.NONE,
            NEVER_CANCELLED
        );
    }

    public static FileList expandCommaSeparated(
        String pathList,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion
    ) throws IOException {
        return expandCommaSeparated(pathList, provider, hints, config, maxDiscoveredFiles, maxGlobExpansion, Integer.MAX_VALUE);
    }

    public static FileList expandCommaSeparated(
        String pathList,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects
    ) throws IOException {
        return doExpandCommaSeparated(
            pathList,
            provider,
            hints,
            PartitionConfig.fromConfig(config),
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            ExclusionConfig.fromConfig(config).compile(),
            FileOrderConfig.forListing(config),
            PlanningMemory.NONE,
            NEVER_CANCELLED
        );
    }

    private static FileList doExpandCommaSeparated(
        String pathList,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        BooleanSupplier cancelled
    ) throws IOException {
        return doExpandCommaSeparated(
            pathList,
            provider,
            hints,
            partitionConfig,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            nameFilter,
            fileOrder,
            memory,
            cancelled,
            null,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
    }

    private static FileList doExpandCommaSeparated(
        String pathList,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        BooleanSupplier cancelled,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) throws IOException {
        Check.notNull(pathList, "pathList cannot be null");
        Check.notNull(provider, "provider cannot be null");
        pathList = nameFilter.hasFormatFilter() ? normalizeFolderResources(pathList) : pathList;

        DirectoryListingCounter counted = new DirectoryListingCounter(provider, maxDirectoryListings);
        CommaUnion union = new CommaUnion();

        for (String trimmed : commaSegments(pathList)) {
            StoragePath segmentPath = StoragePath.of(trimmed);
            if (segmentPath.isPattern()) {
                int remainingBudget = remainingDiscoveredFiles(maxDiscoveredFiles, union.entries.size());
                if (remainingBudget <= 0) {
                    // Earlier segments already filled the kept-files cap. Expanding further would only
                    // walk, or turn a rewrite-hit _file.* miss into a fallback that throws limit 0.
                    continue;
                }
                if (counted.remaining() <= 0) {
                    // Same as the kept-files cap: leftover 0 must not start a walk. Walk with
                    // maxDirectoryListings=0 finishSurvivors the prefix with no month prune.
                    continue;
                }
                // Per segment, so a segment a rewrite narrows to empty falls back on its own instead of being masked
                // by another segment that still matches. Directory listings share one ceiling across segments;
                // FileList does not report listed-objects, so that cap is still per segment.
                FileList expanded = expandGlobWithRewriteFallback(
                    trimmed,
                    counted,
                    hints,
                    partitionConfig,
                    remainingBudget,
                    maxGlobExpansion,
                    maxListedObjects,
                    nameFilter,
                    // Discovery order only. fileOrder is applied once on the concatenated list so
                    // list+desc is reverse(concat) rather than reverse(concat(reverse(g1), reverse(g2))).
                    FileOrderConfig.DEFAULT,
                    // A key budget has no single meaning across the segments of a comma list, so each
                    // segment lists unbounded whatever the caller asked for.
                    ListingExtents.UNBOUNDED,
                    // Each segment reserves against the same budget, so a comma list is charged for every entry it
                    // retains rather than for none of them. ExternalSourceResolver.chargeListingPlanning subtracts
                    // exactly that reservation to find what is left to charge, and a segment reserving nothing made
                    // the subtraction remove bytes nobody had taken.
                    memory,
                    cancelled,
                    folderRange,
                    counted.remaining()
                );
                union.absorb(expanded);
            } else {
                addLiteralCommaSegment(union, counted, segmentPath, maxDiscoveredFiles);
            }
        }

        return union.finish(pathList, fileOrder, partitionConfig);
    }

    /**
     * Async counterpart of {@link #doExpandCommaSeparated}. Each glob segment runs through
     * {@link #expandGlobWithRewriteFallbackAsync} so a walk-eligible path lists directories on
     * {@code fanOutExecutor}. Segments stay in declaration order and share one directory-listing
     * ceiling: independent per-path caps would sum past the node setting.
     */
    private static void doExpandCommaSeparatedAsync(
        String pathList,
        StorageProvider provider,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) {
        Check.notNull(pathList, "pathList cannot be null");
        Check.notNull(provider, "provider cannot be null");
        expandCommaSegmentAsync(
            0,
            new CommaExpansion(
                pathList,
                commaSegments(pathList),
                new DirectoryListingCounter(provider, maxDirectoryListings),
                new CommaUnion(),
                hints,
                partitionConfig,
                maxDiscoveredFiles,
                maxGlobExpansion,
                maxListedObjects,
                nameFilter,
                fileOrder,
                memory,
                concurrency,
                isCancelled,
                fanOutExecutor,
                listener,
                folderRange
            )
        );
    }

    private static void expandCommaSegmentAsync(int index, CommaExpansion expansion) {
        while (index < expansion.segments.size()) {
            String trimmed = expansion.segments.get(index++);
            StoragePath segmentPath;
            try {
                segmentPath = StoragePath.of(trimmed);
            } catch (Exception e) {
                expansion.listener.onFailure(e);
                return;
            }
            if (segmentPath.isPattern()) {
                int remainingBudget = remainingDiscoveredFiles(expansion.maxDiscoveredFiles, expansion.union.entries.size());
                if (remainingBudget <= 0) {
                    continue;
                }
                if (expansion.counted.remaining() <= 0) {
                    continue;
                }
                int next = index;
                // Sync completions continue this loop; async ones recurse from the listener.
                AtomicBoolean inCaller = new AtomicBoolean(true);
                expandGlobWithRewriteFallbackAsync(
                    trimmed,
                    expansion.counted,
                    expansion.hints,
                    expansion.partitionConfig,
                    remainingBudget,
                    expansion.maxGlobExpansion,
                    expansion.maxListedObjects,
                    expansion.nameFilter,
                    FileOrderConfig.DEFAULT,
                    ListingExtents.UNBOUNDED,
                    expansion.memory,
                    expansion.concurrency,
                    expansion.isCancelled,
                    expansion.fanOutExecutor,
                    ActionListener.wrap(expanded -> {
                        expansion.union.absorb(expanded);
                        if (inCaller.compareAndSet(true, false) == false) {
                            expandCommaSegmentAsync(next, expansion);
                        }
                    }, expansion.listener::onFailure),
                    expansion.folderRange,
                    expansion.counted.remaining(),
                    0
                );
                if (inCaller.compareAndSet(true, false)) {
                    return;
                }
                index = next;
                continue;
            }
            try {
                addLiteralCommaSegment(expansion.union, expansion.counted, segmentPath, expansion.maxDiscoveredFiles);
            } catch (Exception e) {
                expansion.listener.onFailure(e);
                return;
            }
        }
        ActionListener.completeWith(
            expansion.listener,
            () -> expansion.union.finish(expansion.pathList, expansion.fileOrder, expansion.partitionConfig)
        );
    }

    /**
     * Immutable inputs for {@link #expandCommaSegmentAsync}. The union and listing counter mutate
     * across segments; everything else is the original expand call.
     */
    private record CommaExpansion(
        String pathList,
        List<String> segments,
        DirectoryListingCounter counted,
        CommaUnion union,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        ExclusionConfig.NameFilter nameFilter,
        FileOrderConfig fileOrder,
        PlanningMemory memory,
        int concurrency,
        BooleanSupplier isCancelled,
        Executor fanOutExecutor,
        ActionListener<FileList> listener,
        @Nullable FolderRangePredicate folderRange
    ) {}

    private static void addLiteralCommaSegment(CommaUnion union, StorageProvider provider, StoragePath segmentPath, int maxDiscoveredFiles)
        throws IOException {
        var obj = provider.newObject(segmentPath);
        if (obj.exists()) {
            union.entries.add(new StorageEntry(segmentPath, obj.length(), obj.lastModified(), obj.probedVersion()));
            checkDiscoveredFilesLimit(union.entries.size(), maxDiscoveredFiles);
        }
    }

    private static int remainingDiscoveredFiles(int maxDiscoveredFiles, int kept) {
        return kept >= maxDiscoveredFiles ? 0 : maxDiscoveredFiles - kept;
    }

    /**
     * Concatenated comma-list state. Glob segments absorb independently so a rewrite-to-empty on one
     * cannot be masked by another that still matches. Only the first inference-anchor is kept, and
     * only when no real match survives.
     */
    private static final class CommaUnion {
        private final List<StorageEntry> entries = new ArrayList<>();
        private final List<String> warnings = new ArrayList<>();
        private FileList anchor;

        void absorb(FileList expanded) {
            warnings.addAll(expanded.listingWarnings());
            if (expanded instanceof GenericFileList g && expanded.fileCount() > 0) {
                if (g.isInferenceAnchor()) {
                    if (anchor == null) {
                        anchor = g;
                    }
                } else {
                    entries.addAll(g.files());
                }
            }
        }

        FileList finish(String pathList, FileOrderConfig fileOrder, PartitionConfig partitionConfig) {
            if (entries.isEmpty()) {
                if (anchor == null) {
                    return warnings.isEmpty() ? FileList.EMPTY : new GenericFileList(List.of(), pathList, null, warnings);
                }
                GenericFileList donor = (GenericFileList) anchor;
                List<String> notices = new ArrayList<>(warnings);
                return new GenericFileList(donor.files(), pathList, donor.partitionMetadata(), notices, false, true);
            }
            fileOrder.apply(entries);
            PartitionMetadata partitionMetadata = detectPartitions(entries, partitionConfig, warnings::add);
            return new GenericFileList(entries, pathList, partitionMetadata, warnings);
        }
    }

    /**
     * Live leftover of {@code esql.external.max_directory_listings} for the next walk. A
     * {@link DirectoryListingCounter} reports remaining after listings already issued, so a rewrite
     * retry cannot reuse the start-of-segment snapshot. Other providers keep the caller's cap.
     */
    private static int remainingDirectoryListings(StorageProvider provider, int maxDirectoryListings) {
        return provider instanceof DirectoryListingCounter counted ? counted.remaining() : maxDirectoryListings;
    }

    /**
     * Counts every {@code listChildren} issued for a comma list so later glob segments inherit the
     * remaining directory-listing ceiling rather than a fresh copy of the node cap. Further calls
     * after the ceiling return {@code null} so a rewrite retry cannot issue a second copy of the leftover.
     * Comma expansion skips a glob when {@link #remaining()} is 0 rather than walking with a zero
     * cap, which would {@code finishSurvivors} the prefix unpruned.
     */
    private static final class DirectoryListingCounter extends DelegatingStorageProvider {
        private final StorageProvider inner;
        private final int maxDirectoryListings;
        private final AtomicInteger issued = new AtomicInteger();

        DirectoryListingCounter(StorageProvider inner, int maxDirectoryListings) {
            this.inner = inner;
            this.maxDirectoryListings = maxDirectoryListings;
        }

        int remaining() {
            int used = issued.get();
            return used >= maxDirectoryListings ? 0 : maxDirectoryListings - used;
        }

        @Override
        protected StorageProvider delegate() {
            return inner;
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
            while (true) {
                int used = issued.get();
                if (used >= maxDirectoryListings) {
                    return null;
                }
                if (issued.compareAndSet(used, used + 1)) {
                    return inner.listChildren(prefix, limit);
                }
            }
        }

        @Override
        public void close() {
            // The caller owns the inner provider.
        }
    }

    /**
     * The pattern an expansion will actually list once the hints have narrowed it. The one place that decides
     * whether a hint reaches the glob at all; {@link #doExpandGlob} and {@link #listingCacheDiscriminator} both
     * route through it so that the listing cache key cannot drift from the listing it names.
     */
    public static String effectivePattern(String pattern, @Nullable List<PartitionFilterHint> hints, PartitionConfig partitionConfig) {
        if (hints == null || hints.isEmpty() || PartitionConfig.Strategy.NONE == partitionConfig.strategy()) {
            return pattern;
        }
        return rewriteGlobWithHints(pattern, hints, partitionConfig);
    }

    /**
     * Everything about a query that determines which files a {@code path} lists: the resolved
     * {@link PartitionConfig} (strategy AND path template), the effective (post-rewrite) glob pattern, the
     * {@code _file.*} metadata filters, the partition hints when the effective pattern is walk-eligible or a rewrite
     * left the original pattern walk-eligible (see {@link PartitionPruningWalk}; a bare {@code *} directory level
     * counts, see {@link #hiveValueFilterGlob}), the resolved
     * {@link ExclusionConfig}, the resolved {@link FileOrderConfig}, and the {@link ListingExtents} the caller
     * asked for - a bounded ask and an unbounded one over the same pattern are different values, so they are
     * different addresses.
     * These are the inputs {@link #doExpandGlob} consults beyond the storage contents themselves — via
     * {@link #effectivePattern}, {@link #applyFileMetadataFilters} and {@link #partitionPruningHints} — and this
     * value shares those same helpers, so the listing cache key cannot drift from the listing it names. It binds only
     * the cache key: a new
     * hint channel added to {@link #doExpandGlob} must be added here by hand, or that channel silently reintroduces
     * the poisoning bug.
     *
     * <p>{@link #encode} is injective — every variable-length piece is length-prefixed, so no user-controlled filter
     * literal (which may hold any character, including the delimiters) can forge a field boundary and collide two
     * different filters onto one key. Equal encodings therefore genuinely mean equal listings. A new field added to
     * this record joins {@code equals} for free but must be added to {@code encode} by hand to stay in the key.
     */
    private record ListingIdentity(
        PartitionConfig partitionConfig,
        String effectivePattern,
        List<String> encodedFileHints,
        List<String> encodedPartitionHints,
        ExclusionConfig exclusionConfig,
        FileOrderConfig fileOrder,
        int maxFiles,
        String folderRangeIdentity
    ) {

        static ListingIdentity of(
            String path,
            @Nullable List<PartitionFilterHint> hints,
            PartitionConfig partitionConfig,
            ExclusionConfig exclusionConfig,
            FileOrderConfig fileOrder,
            ListingExtents extents,
            @Nullable FolderRangePredicate folderRange
        ) {
            String effectivePattern = effectiveWholePathPattern(path, hints, partitionConfig);
            // The empty-rewrite retry lists the original glob with these hints. A splice can make the effective
            // pattern non-walkable (month=* becomes month=6) while the original stays walkable, so a deeper open
            // range still changes the retry. Those hints join the key. A splice that hits does not consult them;
            // including them only fragments the cache. Provider support cannot be known at key time.
            boolean retryMayFilterOriginal = effectivePattern.equals(path) == false && walkShapeEligible(path, partitionConfig);
            return new ListingIdentity(
                partitionConfig,
                effectivePattern,
                encodedHints(fileMetadataHints(hints)),
                // The walk is the second hint channel into the listing: partition hints decide which folders are
                // enumerated without changing the effective pattern, so on a walk-eligible pattern they must join
                // the identity or a filtered query poisons the cache. Eligibility is the effective pattern, or the
                // original when a rewrite made the effective pattern non-walkable: the empty-rewrite retry walks
                // the original. A keyed data/year=*/** rewrites to data/year=2024/** and stays walkable, so the
                // walk prunes under that prefix. Over-inclusion merely fragments, safely.
                // A closed range does not rewrite the glob (a brace of the integer literals would drop in-range
                // spellings such as 2.5 and narrow the detected type). A typed equality does not either: printing
                // 6 would miss month=06, printing 6.0 would miss price=6.00, printing true would miss TRUE. A
                // multi-value hint does not rewrite either. All of these change which files the listing keeps, so
                // they join the identity: the walk's hints on a walkable pattern, the Hive value filter's on a
                // pattern with a bare * level ({@link #hiveValueFilterGlob}), every partition hint while
                // {@link #templateValueFilter} holds (fixed-depth TEMPLATE walks; globstar TEMPLATE still only
                // value-filters), the hints a rewritten walkable original may apply on retry, and the flat
                // post-filter hints on any other pattern. Do not drop the templateValueFilter term: globstar
                // TEMPLATE is not walkShapeEligible.
                walkShapeEligible(effectivePattern, partitionConfig) || templateValueFilter(partitionConfig) || retryMayFilterOriginal
                    ? encodedHints(partitionPruningHints(hints))
                    : encodedHints(folderPostFilterHints(hints, partitionConfig, globPartOrEmpty(effectivePattern))),
                exclusionConfig,
                fileOrder,
                // How far the listing was asked to run is part of which files it holds, so it is part of the key.
                // Without it a prefix of a dataset and the whole dataset collide on one address, which is why a
                // bounded listing had to bypass the cache: there was no way for a holder to say which of the two
                // values it had.
                extents.maxFiles(),
                folderRange == null ? "" : folderRange.identity()
            );
        }

        String encode() {
            StringBuilder sb = new StringBuilder();
            // Strategy AND template both discriminate: the cached FileList carries its PartitionMetadata, and two
            // datasets on one glob with the same strategy but different templates produce different partition
            // columns from an identical effective pattern. The template is user-controlled free text, so it is
            // length-prefixed like every other variable-length field; the null marker keeps a null template and an
            // empty one distinct so injectivity stays trivially provable.
            appendLengthPrefixed(sb, partitionConfig.strategy().name());
            sb.append(partitionConfig.pathTemplate() == null ? '0' : '1');
            appendLengthPrefixed(sb, partitionConfig.pathTemplate() == null ? "" : partitionConfig.pathTemplate());
            // Declared types decide the cached PartitionMetadata's types and which folders a hint prunes. Sorted, as
            // the map is unordered.
            Map<String, DataType> declaredTypes = new TreeMap<>(partitionConfig.declaredTypes());
            sb.append(declaredTypes.size()).append(':');
            for (Map.Entry<String, DataType> declared : declaredTypes.entrySet()) {
                appendLengthPrefixed(sb, declared.getKey());
                appendLengthPrefixed(sb, declared.getValue().typeName());
            }
            appendLengthPrefixed(sb, effectivePattern);
            sb.append(encodedFileHints.size()).append(':');
            for (String encodedHint : encodedFileHints) {
                appendLengthPrefixed(sb, encodedHint);
            }
            sb.append(encodedPartitionHints.size()).append(':');
            for (String encodedHint : encodedPartitionHints) {
                appendLengthPrefixed(sb, encodedHint);
            }
            // The exclusion list is framed like encodedFileHints above — a count, then that many
            // length-prefixed entries — so no user-supplied glob can forge a field boundary. Entry order is
            // preserved rather than sorted: order does not change semantics (any-match), so two same-set
            // different-order configs merely get distinct keys, which is safe over-fragmentation and keeps
            // encode() aligned with the record's equals.
            sb.append(exclusionConfig.fileExclusions().size()).append(':');
            for (String glob : exclusionConfig.fileExclusions()) {
                appendLengthPrefixed(sb, glob);
            }
            // A folder resource keeps only the objects whose names imply the dataset's format, so the suffix set is
            // part of which files the listing holds. Framed like the exclusions above.
            sb.append(exclusionConfig.formatSuffixes().size()).append(':');
            for (String suffix : exclusionConfig.formatSuffixes()) {
                appendLengthPrefixed(sb, suffix);
            }
            // Compacted listings bake file order; flipping file_sort_by or file_order must miss the cache even when
            // the discovered set is identical. Fixed vocabulary, still length-prefixed so the framing
            // stays uniform with every other field.
            appendLengthPrefixed(sb, fileOrder.sortBy().name());
            appendLengthPrefixed(sb, fileOrder.order().name());
            // How far the listing was asked to run. Two different asks are two different values and take
            // different addresses; what comes back under a bounded key is whatever that ask produces, which is a
            // prefix when the bound bit and the whole pattern when the drain read to the end before reaching it
            // - a superset of what the bound promised, and so a correct answer for every holder of this key. Length-prefixed like every
            // other field so no content can forge a
            // field boundary.
            appendLengthPrefixed(sb, Integer.toString(maxFiles));
            appendLengthPrefixed(sb, folderRangeIdentity);
            return sb.toString();
        }
    }

    /**
     * Whether any glob of {@code effectivePattern} (the lone post-rewrite pattern, or a comma segment of it) has the
     * shape and strategy the walk, or the Hive value filter on a bare {@code *} level, acts on. Ignores whether
     * either would actually prune — the identity only needs to be at least as fine-grained as the listing decision
     * it names.
     */
    private static boolean walkShapeEligible(String effectivePattern, PartitionConfig partitionConfig) {
        if (walkableStrategy(partitionConfig) == false && templateValueFilter(partitionConfig) == false) {
            return false;
        }
        List<String> segments = hasTopLevelComma(effectivePattern) ? commaSegments(effectivePattern) : List.of(effectivePattern);
        for (String segment : segments) {
            try {
                StoragePath storagePath = StoragePath.of(segment);
                if (storagePath.isPattern() == false) {
                    continue;
                }
                if (walkableStrategy(partitionConfig) && hiveValueFilterGlob(storagePath.globPart())) {
                    return true;
                }
                if (walkableTemplate(storagePath.patternPrefix(), storagePath.globPart(), partitionConfig)) {
                    return true;
                }
            } catch (IllegalArgumentException e) {
                // Unparseable segment: the expansion that follows raises the error; it cannot be walk-eligible.
            }
        }
        return false;
    }

    /**
     * The glob suffix {@link #doExpandGlob} filters on. Cache identity must scan the same string: a literal
     * prefix such as {@code year=2024} is not a glob segment, and treating the whole URL as one would key
     * hints the listing never applies.
     */
    private static String globPartOrEmpty(String pattern) {
        try {
            StoragePath storagePath = StoragePath.of(pattern);
            return storagePath.isPattern() ? storagePath.globPart() : "";
        } catch (IllegalArgumentException e) {
            return "";
        }
    }

    /** Appends {@code <charLength>':'<value>}, an injective framing that no value content can forge a boundary in. */
    private static void appendLengthPrefixed(StringBuilder sb, String value) {
        sb.append(value.length()).append(':').append(value);
    }

    /**
     * A string that identifies the listing a given set of hints produces for a given path: equal discriminators
     * guarantee equal listings, so it is safe to key the listing cache on it. See {@link ListingIdentity} for the
     * inputs and why they are exhaustive; hints that reach none of them leave the discriminator untouched, so an
     * incidentally-filtered query still shares the un-filtered entry. On a walk-eligible pattern, on one with a bare
     * {@code *} directory level under a Hive strategy, and on a rewritten pattern whose original glob is either,
     * every non-{@code _file.*} hint joins the key — pre-resolution
     * nothing can tell a partition column from a data column, so over-inclusion (safe fragmentation) is the only
     * sound reading. The exclusion settings resolve from
     * {@code config} via {@link ExclusionConfig#fromConfig}. File order resolves via {@link FileOrderConfig#forListing}.
     */
    public static String listingCacheDiscriminator(
        String path,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config
    ) {
        return listingCacheDiscriminator(path, hints, config, ListingExtents.UNBOUNDED, null);
    }

    public static String listingCacheDiscriminator(
        String path,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        ListingExtents extents
    ) {
        return listingCacheDiscriminator(path, hints, config, extents, null);
    }

    public static String listingCacheDiscriminator(
        String path,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        @Nullable FolderRangePredicate folderRange
    ) {
        return listingCacheDiscriminator(path, hints, config, ListingExtents.UNBOUNDED, folderRange);
    }

    public static String listingCacheDiscriminator(
        String path,
        @Nullable List<PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        ListingExtents extents,
        @Nullable FolderRangePredicate folderRange
    ) {
        return ListingIdentity.of(
            normalizeFolders(path, config),
            hints,
            PartitionConfig.fromConfig(config),
            ExclusionConfig.fromConfig(config),
            FileOrderConfig.forListing(config),
            extents,
            folderRange
        ).encode();
    }

    /**
     * Mirrors {@link #expand}'s glob/comma dispatch: in a comma list only the pattern segments are rewritten, over
     * the same {@link #commaSegments} decomposition the expansion walks, against the same resolved
     * {@link PartitionConfig} the expansion uses.
     */
    private static String effectiveWholePathPattern(
        String path,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig
    ) {
        if (isTopLevelCommaList(path) == false) {
            return effectivePattern(path, hints, partitionConfig);
        }
        List<String> segments = commaSegments(path);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < segments.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            String segment = segments.get(i);
            sb.append(isPattern(segment) ? effectivePattern(segment, hints, partitionConfig) : segment);
        }
        return sb.toString();
    }

    /**
     * Compiles the glob syntax used by file listing for matching object names relative to the listing prefix.
     *
     * @param glob the path portion after the listing prefix
     * @return a predicate that accepts names matched by {@code glob}
     */
    public static Predicate<String> compileGlobMatcher(String glob) {
        GlobMatcher matcher = new GlobMatcher(glob);
        return matcher::matches;
    }

    /**
     * The non-empty, trimmed segments of a comma-separated path list. The one decomposition shared by the expansion
     * ({@link #doExpandCommaSeparated}), the identity that names its result ({@link #effectiveWholePathPattern}), and
     * the local-disk allowlist gate ({@code LocalFileAccess#check}), so none of them can disagree on which segments a
     * path has. A single-file (or brace-only) path yields exactly one segment, so callers can treat {@code size() > 1}
     * as "this is a multi-file listing".
     */
    public static List<String> commaSegments(String pathList) {
        List<String> segments = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < pathList.length(); i++) {
            char c = pathList.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}') {
                depth = Math.max(0, depth - 1);
            } else if (c == ',' && depth == 0) {
                addSegment(segments, pathList.substring(start, i));
                start = i + 1;
            }
        }
        addSegment(segments, pathList.substring(start));
        return segments;
    }

    /**
     * Ceiling matching {@link GlobMatcher}'s per-group cap so format inference cannot expand a wider set than
     * listing would.
     */
    private static final int MAX_BRACE_ALTERNATIVES = 1024;

    /**
     * Expands brace groups in an object name while keeping {@code *}, {@code ?}, and {@code [} as themselves.
     * Used to infer the formats a resource pattern implies without listing objects — {@link GlobMatcher#enumerateKeys}
     * returns null when a wildcard is present, which would hide {@code *.{parquet,csv}}.
     *
     * <p>Nested or unterminated brace groups, and numeric ranges that cannot be expanded, are left as the original
     * spelling so the caller treats them as unreadable names rather than inventing a format.
     */
    public static List<String> expandBracesKeepingWildcards(String name) {
        if (name == null) {
            return List.of();
        }
        if (name.isEmpty() || name.indexOf('{') < 0) {
            return List.of(name);
        }
        List<String> out = new ArrayList<>();
        if (expandBracesKeepingWildcards(name, out) == false) {
            // Incomplete expansion of a huge group would look like a unique format. Fall back to the
            // original spelling so inference treats it as unreadable rather than silently picking a subset.
            return List.of(name);
        }
        return out;
    }

    private static boolean expandBracesKeepingWildcards(String name, List<String> out) {
        if (out.size() >= MAX_BRACE_ALTERNATIVES) {
            return false;
        }
        int open = name.indexOf('{');
        if (open < 0) {
            out.add(name);
            return true;
        }
        int close = name.indexOf('}', open + 1);
        if (close < 0) {
            out.add(name);
            return true;
        }
        String body = name.substring(open + 1, close);
        if (body.indexOf('{') >= 0) {
            out.add(name);
            return true;
        }
        String[] spellings = BraceExpander.expandBraceContent(body, MAX_BRACE_ALTERNATIVES);
        if (spellings == null) {
            out.add(name);
            return true;
        }
        if ((long) out.size() + spellings.length > MAX_BRACE_ALTERNATIVES) {
            return false;
        }
        String prefix = name.substring(0, open);
        String suffix = name.substring(close + 1);
        for (String spelling : spellings) {
            if (expandBracesKeepingWildcards(prefix + spelling + suffix, out) == false) {
                return false;
            }
        }
        return true;
    }

    private static void addSegment(List<String> segments, String segment) {
        String trimmed = segment.trim();
        if (trimmed.isEmpty() == false) {
            segments.add(trimmed);
        }
    }

    /**
     * Whether a path holds a top-level comma, i.e. is a list of resources rather than one. A comma inside a brace
     * group belongs to the glob, not to the list: splitting on it blindly tore {@code s3://b/x.{csv,tsv}} into
     * {@code s3://b/x.{csv} and {@code tsv}}, and the second fragment failed for having no scheme — so brace
     * alternation, which the matcher has always supported, was unusable through the entry point datasets take.
     */
    private static boolean hasTopLevelComma(String path) {
        int depth = 0;
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}') {
                depth = Math.max(0, depth - 1);
            } else if (c == ',' && depth == 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code path} is a comma-separated list of resources (as opposed to a single glob or literal).
     * For {@code http}/{@code https}, commas are never treated as list separators — the scheme does not
     * support glob expansion or multi-resource lists. For all other schemes, delegates to
     * {@link #hasTopLevelComma}.
     */
    /**
     * Whether {@code path} is a comma-separated list of resources rather than one glob.
     * Paged discovery lists one prefix; a list would need several.
     */
    public static boolean isCommaSeparatedList(String path) {
        return isTopLevelCommaList(path);
    }

    private static boolean isTopLevelCommaList(String path) {
        try {
            StoragePath sp = StoragePath.of(path);
            if (sp.scheme().equalsIgnoreCase("http") || sp.scheme().equalsIgnoreCase("https")) {
                return false;
            }
        } catch (IllegalArgumentException e) {
            // Not a parseable URL — treat as non-HTTP and fall through
        }
        return hasTopLevelComma(path);
    }

    /**
     * Whether a comma-list segment is a glob, matching {@link #doExpandCommaSeparated}'s test. An unparseable
     * segment is reported as a non-pattern so that building a cache key never fails: the expansion that follows
     * raises the parse error, exactly as it does today.
     */
    private static boolean isPattern(String segment) {
        try {
            return StoragePath.of(segment).isPattern();
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** A hint list encoded injectively (each field length-prefixed) and ordered, for use in a cache key. */
    private static List<String> encodedHints(List<PartitionFilterHint> hints) {
        if (hints.isEmpty()) {
            return List.of();
        }
        List<String> encoded = new ArrayList<>(hints.size());
        for (PartitionFilterHint hint : hints) {
            StringBuilder sb = new StringBuilder();
            appendLengthPrefixed(sb, hint.columnName());
            appendLengthPrefixed(sb, hint.operator().name());
            sb.append(hint.values().size()).append(':');
            for (Object value : hint.values()) {
                // The value's type is part of its identity: _file.name == "6" and _file.name == 6 filter differently.
                appendLengthPrefixed(sb, value == null ? "\0null" : value.getClass().getName());
                appendLengthPrefixed(sb, value == null ? "\0null" : value.toString());
            }
            // An identity bind and a filter on the virtual column prune differently once a declared double rounds.
            sb.append(hint.identityBind() ? '1' : '0');
            sb.append(hint.specProjected() ? '1' : '0');
            encoded.add(sb.toString());
        }
        Collections.sort(encoded);
        return encoded;
    }

    /** The subset of hints that {@link #applyFileMetadataFilters} prunes the listing with. */
    static List<PartitionFilterHint> fileMetadataHints(@Nullable List<PartitionFilterHint> hints) {
        if (hints == null || hints.isEmpty()) {
            return List.of();
        }
        List<PartitionFilterHint> fileHints = new ArrayList<>();
        for (PartitionFilterHint hint : hints) {
            if (FileMetadataColumns.isFileMetadataColumn(hint.columnName())) {
                fileHints.add(hint);
            }
        }
        return fileHints;
    }

    public static String rewriteGlobWithHints(String pattern, List<PartitionFilterHint> hints) {
        return rewriteGlobWithHints(pattern, hints, null);
    }

    public static String rewriteGlobWithHints(String pattern, List<PartitionFilterHint> hints, @Nullable PartitionConfig partitionConfig) {
        Map<String, PartitionFilterHint> rewritableHints = indexRewritableHints(hints);
        if (partitionConfig != null) {
            // A declared column is not one on-disk spelling. Non-keyword compares typed ("6" and "06", "true" and
            // "TRUE"). Keyword is the decoded folder value, and detection percent-decodes, so "0123" is also the
            // folder code=%30123. Splicing either lists one spelling and, because that listing is non-empty, never
            // falls back to the other. PartitionValueMatcher keeps every decoded match.
            rewritableHints.keySet().removeIf(partitionConfig.declaredTypes()::containsKey);
        }
        if (rewritableHints.isEmpty()) {
            return pattern;
        }

        // Only a TEMPLATE strategy may drive the template rewrite. It narrows the glob to the template's spelling of
        // the value — a bare segment — which is sound only when detection is certainly template-based. Under HIVE a
        // coincidental bare folder (data/2024/) would be listed instead of the real data/year=2024/, and because that
        // listing is non-empty the rewrite-to-empty fallback never fires, so the query returns the wrong rows rather
        // than a superset. Under AUTO, detection may still resolve to Hive at detect time. HIVE and AUTO keep the
        // key=value segment rewrite below, which is what they had before the setting reached the read path.
        if (partitionConfig != null
            && PartitionConfig.Strategy.TEMPLATE == partitionConfig.strategy()
            && partitionConfig.pathTemplate() != null) {
            String templateRewritten = rewriteGlobWithTemplate(pattern, rewritableHints, partitionConfig.pathTemplate());
            if (templateRewritten != null) {
                return templateRewritten;
            }
            // Under TEMPLATE the column value is the WHOLE directory segment, so the key=value rewrite below would
            // narrow on the wrong axis: for a template-bound value of "part=a" it would spell the segment
            // "part=part=a" and list a sibling directory of that literal name instead. That listing is non-empty, so
            // the rewrite-to-empty fallback would not fire. The rewrite is never useful under TEMPLATE anyway — the
            // template rewrite above is the only one that matches how the value was bound.
            return pattern;
        }

        String[] segments = pattern.split("/");
        StringBuilder result = new StringBuilder();
        for (int i = 0; i < segments.length; i++) {
            if (i > 0) {
                result.append('/');
            }
            result.append(rewriteSegment(segments[i], rewritableHints));
        }
        return result.toString();
    }

    /**
     * Narrows a TEMPLATE glob by splicing an exact string folder name into a {@code *} slot. A numeric or boolean
     * value is one spelling of a typed comparison ({@code 6} vs {@code 06}, {@code true} vs {@code TRUE}); leaving
     * the wildcard lets {@link PartitionValueMatcher} keep every typed match. Guessing {@code 06} from {@code 6}
     * would invent a spelling.
     */
    public static String rewriteGlobWithTemplate(String pattern, Map<String, PartitionFilterHint> rewritableHints, String template) {
        List<TemplateSegment> templateSegments = TemplatePartitionDetector.parseTemplate(template);
        if (hasPlaceholder(templateSegments) == false) {
            return null;
        }

        StoragePath parsed;
        try {
            parsed = StoragePath.of(pattern);
        } catch (IllegalArgumentException e) {
            return null;
        }
        String path = parsed.path();
        if (path == null || path.isEmpty() || pattern.endsWith(path) == false) {
            return null;
        }

        // Edit a path()-shaped split (leading empty and filename kept). Joining directorySegments
        // would drop the leading slash and smash the authority: s3://bucket + logs/... = s3://bucketlogs/...
        String[] raw = path.split("/");
        List<Integer> nonEmptyIdx = new ArrayList<>();
        for (int i = 0; i < raw.length; i++) {
            if (raw[i].isEmpty() == false) {
                nonEmptyIdx.add(i);
            }
        }
        if (nonEmptyIdx.size() < templateSegments.size() + 1) {
            return null;
        }
        List<Integer> dirIdx = nonEmptyIdx.subList(0, nonEmptyIdx.size() - 1);
        int offset = dirIdx.size() - templateSegments.size();
        boolean changed = false;
        for (int t = 0; t < templateSegments.size(); t++) {
            int rawIdx = dirIdx.get(offset + t);
            String globSlot = raw[rawIdx];
            switch (templateSegments.get(t)) {
                case TemplateSegment.Literal(String value) -> {
                    if ("*".equals(globSlot)) {
                        // A leftover * lists sibling directories that fail extractByTemplate and
                        // drop partition detection for the whole batch. Pin the required name.
                        raw[rawIdx] = value;
                        changed = true;
                    } else if (value.equals(globSlot) == false) {
                        return null;
                    }
                }
                case TemplateSegment.Placeholder(String name) -> {
                    if ("*".equals(globSlot) == false) {
                        return null;
                    }
                    PartitionFilterHint hint = rewritableHints.get(name);
                    if (hint == null) {
                        continue;
                    }
                    List<Object> values = hint.values();
                    if (hint.isSingleValue() == false) {
                        // Multi-value IN leaves the * slot. A brace of guessed spellings misses percent-encoded
                        // folders while one guessed hit keeps the listing non-empty, so the empty fallback never runs.
                        continue;
                    }
                    // Only a string that is the on-disk folder name. String.valueOf(6) would splice "6"
                    // and miss "06". A decoded value ("a b") would splice a folder that is stored encoded
                    // ("a%20b/") and the empty retry is now conclusive. Numeric levels stay * and the
                    // position walk (or the flat typed filter) keeps every spelling that typed-matches.
                    if (values.get(0) instanceof String value && exactTemplateFolderName(value)) {
                        raw[rawIdx] = value;
                        changed = true;
                    }
                }
                case TemplateSegment.Composite composite -> {
                    String mandatoryPrefix = composite.mandatoryLiteralPrefix();
                    if ("*".equals(globSlot)) {
                        // Only splice dt=* when the rewrite hints constrain a column in this Composite segment
                        // (proving it cannot be null). An unrelated filter such as WHERE region == 'us' must
                        // keep * so null-bound folders like us/_temporary/ remain visible.
                        if (mandatoryPrefix.isEmpty() == false
                            && StoragePath.containsGlobMetacharacter(mandatoryPrefix) == false
                            && anyColumnConstrained(composite, rewritableHints)) {
                            raw[rawIdx] = mandatoryPrefix + "*";
                            changed = true;
                        }
                    } else if ((mandatoryPrefix + "*").equals(globSlot) == false && composite.matchesRaw(globSlot) == false) {
                        return null;
                    }
                }
            }
        }

        if (changed == false) {
            return null;
        }
        String newPath = String.join("/", raw);
        return pattern.substring(0, pattern.length() - path.length()) + newPath;
    }

    private static boolean anyColumnConstrained(TemplateSegment.Composite composite, Map<String, PartitionFilterHint> rewritableHints) {
        for (String col : composite.distinctSurfacedNames()) {
            PartitionFilterHint hint = rewritableHints.get(col);
            if (hint != null
                && hint.specProjected() == false
                && hint.operator().canRewriteGlob()
                && hint.values().stream().anyMatch(v -> v != null)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasPlaceholder(List<TemplateSegment> segments) {
        for (TemplateSegment segment : segments) {
            if (segment instanceof TemplateSegment.Placeholder || segment instanceof TemplateSegment.Composite) {
                return true;
            }
        }
        return false;
    }

    private static Map<String, PartitionFilterHint> indexRewritableHints(List<PartitionFilterHint> hints) {
        Map<String, PartitionFilterHint> byColumn = Maps.newHashMapWithExpectedSize(hints.size());
        for (PartitionFilterHint hint : hints) {
            if (hint.operator().canRewriteGlob()) {
                byColumn.merge(
                    hint.columnName(),
                    hint,
                    (existing, candidate) -> existing.specProjected() && candidate.specProjected() == false ? candidate : existing
                );
            }
        }
        return byColumn;
    }

    // A closed integral range is not spelled as a brace. The brace is the integer literals, so rating >= 1 AND
    // rating <= 3 would drop rating=2.5 and then type the column INTEGER. The listing keeps the original glob
    // (one listObjects, same prefix) and drops a folder only when PartitionValueMatcher excludes it.

    private static List<PartitionFilterHint> closedRangeFilterHints(
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig
    ) {
        if (hints == null || hints.isEmpty() || partitionConfig == null) {
            return List.of();
        }
        boolean hive = walkableStrategy(partitionConfig);
        boolean template = PartitionConfig.Strategy.TEMPLATE == partitionConfig.strategy()
            && partitionConfig.pathTemplate() != null
            && TemplatePartitionDetector.parseTemplateColumns(partitionConfig.pathTemplate()).isEmpty() == false;
        if (hive == false && template == false) {
            return List.of();
        }
        Map<String, PartitionFilterHint> alreadyConcrete = indexRewritableHints(hints);
        Map<String, List<PartitionFilterHint>> rangesByColumn = null;
        for (PartitionFilterHint hint : hints) {
            if (alreadyConcrete.containsKey(hint.columnName()) || rangeOperator(hint.operator()) == false) {
                continue;
            }
            if (rangesByColumn == null) {
                rangesByColumn = Maps.newHashMapWithExpectedSize(hints.size());
            }
            List<PartitionFilterHint> columnHints = rangesByColumn.get(hint.columnName());
            if (columnHints == null) {
                columnHints = new ArrayList<>();
                rangesByColumn.put(hint.columnName(), columnHints);
            }
            columnHints.add(hint);
        }
        if (rangesByColumn == null) {
            return List.of();
        }
        List<PartitionFilterHint> filterHints = new ArrayList<>();
        for (List<PartitionFilterHint> columnHints : rangesByColumn.values()) {
            if (integralClosedSpan(columnHints)) {
                filterHints.addAll(columnHints);
            }
        }
        return filterHints;
    }

    /**
     * {@code EQUALS} and {@code IN} hints whose values include a non-integral number. The glob rewrite leaves
     * those segments as {@code *}; this is the pass that still drops a folder the number excludes.
     */
    private static List<PartitionFilterHint> nonIntegralEqualityHints(
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig
    ) {
        if (hints == null || hints.isEmpty() || partitionConfig == null) {
            return List.of();
        }
        boolean hive = walkableStrategy(partitionConfig);
        boolean template = PartitionConfig.Strategy.TEMPLATE == partitionConfig.strategy()
            && partitionConfig.pathTemplate() != null
            && TemplatePartitionDetector.parseTemplateColumns(partitionConfig.pathTemplate()).isEmpty() == false;
        if (hive == false && template == false) {
            return List.of();
        }
        List<PartitionFilterHint> equality = new ArrayList<>();
        for (PartitionFilterHint hint : hints) {
            if ((hint.operator() == Operator.EQUALS || hint.operator() == Operator.IN) && containsNonIntegralNumber(hint.values())) {
                equality.add(hint);
            }
        }
        return equality;
    }

    /**
     * {@code EQUALS} and {@code IN} hints whose values are an integral number or a boolean. {@code rewriteSegment}
     * leaves those segments as {@code *}; this is the pass that still drops a folder the typed comparison excludes,
     * including on a non-walkable keyed glob the walk never visits. Only a column the glob names as {@code key=} is
     * kept, so a data-column equality does not fragment the listing cache.
     */
    private static List<PartitionFilterHint> integralOrBooleanEqualityHints(
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable String glob
    ) {
        if (hints == null || hints.isEmpty() || partitionConfig == null || glob == null || glob.isEmpty()) {
            return List.of();
        }
        boolean hive = walkableStrategy(partitionConfig);
        boolean template = PartitionConfig.Strategy.TEMPLATE == partitionConfig.strategy()
            && partitionConfig.pathTemplate() != null
            && TemplatePartitionDetector.parseTemplateColumns(partitionConfig.pathTemplate()).isEmpty() == false;
        if (hive == false && template == false) {
            return List.of();
        }
        List<PartitionFilterHint> equality = new ArrayList<>();
        for (PartitionFilterHint hint : hints) {
            if ((hint.operator() == Operator.EQUALS || hint.operator() == Operator.IN)
                && containsIntegralOrBoolean(hint.values())
                && globNamesHiveColumn(glob, hint.columnName())) {
                equality.add(hint);
            }
        }
        return equality;
    }

    /**
     * {@code EQUALS} and {@code IN} on a column declared {@code keyword}. The rewrite will not splice one spelling:
     * detection percent-decodes, so {@code code=a} is also {@code code=%61}. On a keyed glob the walk does not visit
     * ({@code region=*-x/code=*}), this decoded comparison is what drops the other codes before
     * {@code max_discovered_files} counts them. Only a column the glob names as {@code key=} is kept, so a data-column
     * equality does not fragment the listing cache.
     */
    private static List<PartitionFilterHint> declaredKeywordEqualityHints(
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable String glob
    ) {
        if (hints == null || hints.isEmpty() || partitionConfig == null || glob == null || glob.isEmpty()) {
            return List.of();
        }
        Map<String, DataType> declared = partitionConfig.declaredTypes();
        if (declared.isEmpty()) {
            return List.of();
        }
        boolean hive = walkableStrategy(partitionConfig);
        boolean template = PartitionConfig.Strategy.TEMPLATE == partitionConfig.strategy()
            && partitionConfig.pathTemplate() != null
            && TemplatePartitionDetector.parseTemplateColumns(partitionConfig.pathTemplate()).isEmpty() == false;
        if (hive == false && template == false) {
            return List.of();
        }
        List<PartitionFilterHint> equality = new ArrayList<>();
        for (PartitionFilterHint hint : hints) {
            if (declared.get(hint.columnName()) != DataType.KEYWORD) {
                continue;
            }
            if ((hint.operator() == Operator.EQUALS || hint.operator() == Operator.IN)
                && textValues(hint.values())
                && globNamesHiveColumn(glob, hint.columnName())) {
                equality.add(hint);
            }
        }
        return equality;
    }

    /** A {@link Float} or {@link Double} hint value, whose printed form is not the only on-disk spelling. */
    private static boolean containsNonIntegralNumber(List<Object> values) {
        for (Object value : values) {
            if (value instanceof Float || value instanceof Double) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsIntegralOrBoolean(List<Object> values) {
        for (Object value : values) {
            if (integralBound(value) || value instanceof Boolean) {
                return true;
            }
        }
        return false;
    }

    /** Every value is text, so a declared keyword comparison can decide it. */
    private static boolean textValues(List<Object> values) {
        if (values.isEmpty()) {
            return false;
        }
        for (Object value : values) {
            if ((value instanceof String || value instanceof BytesRef) == false) {
                return false;
            }
        }
        return true;
    }

    private static boolean rangeOperator(Operator operator) {
        return switch (operator) {
            case GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> true;
            case EQUALS, NOT_EQUALS, IN, LIKE, RANGE -> false; // RANGE is exhaustive; it is not a glob rewrite.
        };
    }

    private static boolean integralClosedSpan(List<PartitionFilterHint> bounds) {
        boolean hasLower = false;
        boolean hasUpper = false;
        long lower = 0;
        long upper = 0;
        for (PartitionFilterHint hint : bounds) {
            List<Object> values = hint.values();
            if (values.size() != 1 || integralBound(values.get(0)) == false) {
                return false;
            }
            long value = ((Number) values.get(0)).longValue();
            switch (hint.operator()) {
                case GREATER_THAN_OR_EQUAL -> {
                    lower = hasLower ? Math.max(lower, value) : value;
                    hasLower = true;
                }
                case GREATER_THAN -> {
                    if (value == Long.MAX_VALUE) {
                        return false;
                    }
                    long inclusive = value + 1;
                    lower = hasLower ? Math.max(lower, inclusive) : inclusive;
                    hasLower = true;
                }
                case LESS_THAN_OR_EQUAL -> {
                    upper = hasUpper ? Math.min(upper, value) : value;
                    hasUpper = true;
                }
                case LESS_THAN -> {
                    if (value == Long.MIN_VALUE) {
                        return false;
                    }
                    long inclusive = value - 1;
                    upper = hasUpper ? Math.min(upper, inclusive) : inclusive;
                    hasUpper = true;
                }
                case EQUALS, NOT_EQUALS, IN, LIKE, RANGE -> throw new IllegalArgumentException(
                    "not a range operator [" + hint.operator() + "]"
                );
            }
        }
        if (hasLower == false || hasUpper == false || upper < lower) {
            return false;
        }
        // upper >= lower, so a negative distance is long subtraction overflow.
        return upper - lower >= 0;
    }

    private static boolean integralBound(Object value) {
        return value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long;
    }

    /**
     * Hints the flat listing applies after listObjects, without rewriting the glob. The listing-cache identity
     * keys the same set on a pattern that does not already key every partition hint: a filtered query must not
     * share an unfiltered entry. Integer and boolean equalities join the closed-range and non-integral-equality
     * set: they no longer splice {@code key=*}, and a non-walkable keyed glob has no walk to apply them. A declared
     * keyword equality joins for the same reason: one spliced spelling would drop a percent-decoded twin.
     */
    private static List<PartitionFilterHint> folderPostFilterHints(
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable String glob
    ) {
        List<PartitionFilterHint> filterHints = new ArrayList<>();
        filterHints.addAll(closedRangeFilterHints(hints, partitionConfig));
        filterHints.addAll(nonIntegralEqualityHints(hints, partitionConfig));
        filterHints.addAll(integralOrBooleanEqualityHints(hints, partitionConfig, glob));
        filterHints.addAll(declaredKeywordEqualityHints(hints, partitionConfig, glob));
        return filterHints;
    }

    private static List<StorageEntry> withoutFoldersOutsideClosedRange(
        List<StorageEntry> matched,
        @Nullable List<PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable String glob
    ) {
        List<PartitionFilterHint> rangeHints = folderPostFilterHints(hints, partitionConfig, glob);
        if (rangeHints.isEmpty()) {
            return matched;
        }
        Map<String, List<PartitionFilterHint>> byColumn = Maps.newHashMapWithExpectedSize(rangeHints.size());
        for (PartitionFilterHint hint : rangeHints) {
            List<PartitionFilterHint> columnHints = byColumn.get(hint.columnName());
            if (columnHints == null) {
                columnHints = new ArrayList<>();
                byColumn.put(hint.columnName(), columnHints);
            }
            columnHints.add(hint);
        }
        boolean hive = walkableStrategy(partitionConfig);
        String template = hive ? null : partitionConfig.pathTemplate();
        boolean[] drop = new boolean[matched.size()];
        for (Map.Entry<String, List<PartitionFilterHint>> entry : byColumn.entrySet()) {
            String column = entry.getKey();
            List<String> values = new ArrayList<>();
            int[] indexes = new int[matched.size()];
            int present = 0;
            for (int i = 0; i < matched.size(); i++) {
                FoundValue found = hive
                    ? hivePartitionValue(matched.get(i).path(), column)
                    : templatePartitionValue(matched.get(i).path(), column, template);
                if (found == null) {
                    continue;
                }
                indexes[present] = i;
                values.add(found.value);
                present++;
            }
            if (present == 0) {
                continue;
            }
            boolean[] keep = PartitionValueMatcher.matchesFolders(values, entry.getValue(), partitionConfig.declaredTypes().get(column));
            for (int i = 0; i < present; i++) {
                if (keep[i] == false) {
                    drop[indexes[i]] = true;
                }
            }
        }
        List<StorageEntry> kept = new ArrayList<>(matched.size());
        for (int i = 0; i < matched.size(); i++) {
            if (drop[i] == false) {
                kept.add(matched.get(i));
            }
        }
        return kept;
    }

    /** TEMPLATE with at least one placeholder: the listing value-filters, and a fixed-depth glob may walk. */
    private static boolean templateValueFilter(PartitionConfig config) {
        return PartitionConfig.Strategy.TEMPLATE == config.strategy()
            && config.pathTemplate() != null
            && TemplatePartitionDetector.parseTemplateColumns(config.pathTemplate()).isEmpty() == false;
    }

    /**
     * Hive or template hints applied inside the flat {@code listObjects} loop, before the discovery cap. Empty when
     * this glob's strategy cannot value-filter. A missing segment and an undecidable comparison keep the file; the
     * Hive NULL partition is never an exclusion.
     */
    private static Map<String, DataType> mergeDeclaredOverWalkTypes(
        Map<String, DataType> declaredTypes,
        Map<String, DataType> walkColumnFullTypes
    ) {
        Map<String, DataType> merged = new HashMap<>(walkColumnFullTypes);
        merged.putAll(declaredTypes);
        return merged;
    }

    private record PartitionValueFilter(
        boolean hive,
        @Nullable String template,
        Map<String, List<PartitionFilterHint>> byColumn,
        @Nullable FolderRangePredicate folderRange,
        Map<String, DataType> declaredTypes
    ) {
        static final PartitionValueFilter NONE = new PartitionValueFilter(false, null, Map.of(), null, Map.of());

        static PartitionValueFilter forGlob(
            String glob,
            @Nullable List<PartitionFilterHint> hints,
            PartitionConfig config,
            @Nullable FolderRangePredicate folderRange
        ) {
            return forGlob(glob, hints, config, folderRange, config.declaredTypes());
        }

        static PartitionValueFilter forGlob(
            String glob,
            @Nullable List<PartitionFilterHint> hints,
            PartitionConfig config,
            @Nullable FolderRangePredicate folderRange,
            Map<String, DataType> filterTypes
        ) {
            boolean hiveAnyColumn = walkableStrategy(config) && hiveValueFilterGlob(glob);
            boolean template = hiveAnyColumn == false && templateValueFilter(config);
            boolean matchHiveFolders;
            List<PartitionFilterHint> pruning;
            if (hiveAnyColumn) {
                matchHiveFolders = true;
                pruning = partitionPruningHints(hints);
            } else if (template) {
                matchHiveFolders = false;
                pruning = partitionPruningHints(hints);
            } else if (walkableStrategy(config) && hiveKeyedGlob(glob)) {
                // Keyed glob with no bare * level (region=*-x/month=*). The walk is off, so the
                // in-loop filter uses the same hint set the post-filter and cache identity keep.
                matchHiveFolders = true;
                pruning = folderPostFilterHints(hints, config, glob);
            } else {
                return NONE;
            }
            if (pruning.isEmpty() && folderRange == null) {
                return NONE;
            }
            Map<String, List<PartitionFilterHint>> grouped = Maps.newHashMapWithExpectedSize(Math.max(pruning.size(), 1));
            for (PartitionFilterHint hint : pruning) {
                grouped.computeIfAbsent(hint.columnName(), k -> new ArrayList<>()).add(hint);
            }
            return new PartitionValueFilter(
                matchHiveFolders,
                matchHiveFolders ? null : config.pathTemplate(),
                grouped,
                folderRange,
                filterTypes
            );
        }

        boolean excludes(StorageEntry entry) {
            if (byColumn.isEmpty() && folderRange == null) {
                return false;
            }
            for (Map.Entry<String, List<PartitionFilterHint>> column : byColumn.entrySet()) {
                FoundValue found = hive
                    ? hivePartitionValue(entry.path(), column.getKey())
                    : templatePartitionValue(entry.path(), column.getKey(), template);
                if (found == null) {
                    continue;
                }
                String raw = found.value();
                // Hive folderValue already turns the NULL partition into null, which keepsIsolated keeps.
                // A template segment can still be the literal sentinel.
                if (hive == false && raw != null && HivePartitionDetector.HIVE_DEFAULT_PARTITION.equals(raw)) {
                    continue;
                }
                if (PartitionValueMatcher.keepsIsolated(raw, column.getValue(), declaredTypes.get(column.getKey())) == false) {
                    return true;
                }
            }
            if (folderRange != null && folderRange.mayContain(folderRangeBindings(entry.path().path())) == false) {
                return true;
            }
            return false;
        }

        /**
         * Hive bindings are first-wins {@code key=value}. TEMPLATE must not use those: a mixed
         * {@code year=2024/2025/a.parquet} path with {@code partition_path: '{year}'} binds {@code 2025}
         * (filename dropped), not the Hive prefix. Empty bindings fail-open inside {@code mayContain}.
         */
        private Map<String, String> folderRangeBindings(String path) {
            if (hive) {
                return PartitionValueMatcher.pathBindings(path);
            }
            if (template == null || folderRange == null) {
                return Map.of();
            }
            List<String> keys = folderRange.bindKeys();
            Map<String, String> bindings = Maps.newHashMapWithExpectedSize(keys.size());
            for (String key : keys) {
                String value = TemplatePartitionDetector.columnValue(path, key, template);
                if (value != null) {
                    bindings.put(key, value);
                }
            }
            return bindings;
        }
    }

    /**
     * The folder post-filter of {@link #withoutFoldersOutsideClosedRange}, asked about one file at a time. That
     * pass types each folder level over all the files it is given and drops a file only when it is excluded both
     * under that type and under the value's own, so a file this keeps is one the pass keeps whatever else is
     * listed. A drain uses it to count, before the pass can run, files the listing is certain to keep.
     */
    private record FolderPostFilter(
        boolean hive,
        @Nullable String template,
        Map<String, List<PartitionFilterHint>> byColumn,
        Map<String, DataType> declaredTypes
    ) {
        static final FolderPostFilter NONE = new FolderPostFilter(true, null, Map.of(), Map.of());

        static FolderPostFilter forGlob(@Nullable String glob, @Nullable List<PartitionFilterHint> hints, PartitionConfig config) {
            return forGlob(glob, hints, config, config.declaredTypes());
        }

        static FolderPostFilter forGlob(
            @Nullable String glob,
            @Nullable List<PartitionFilterHint> hints,
            PartitionConfig config,
            Map<String, DataType> filterTypes
        ) {
            List<PartitionFilterHint> filterHints = folderPostFilterHints(hints, config, glob);
            if (filterHints.isEmpty()) {
                return NONE;
            }
            Map<String, List<PartitionFilterHint>> grouped = Maps.newHashMapWithExpectedSize(filterHints.size());
            for (PartitionFilterHint hint : filterHints) {
                grouped.computeIfAbsent(hint.columnName(), k -> new ArrayList<>()).add(hint);
            }
            boolean hive = walkableStrategy(config);
            return new FolderPostFilter(hive, hive ? null : config.pathTemplate(), grouped, filterTypes);
        }

        /** Whether the file is excluded when its folder values are typed on their own; only such a file can be dropped. */
        boolean dropsAlone(StorageEntry entry) {
            for (Map.Entry<String, List<PartitionFilterHint>> column : byColumn.entrySet()) {
                FoundValue found = hive
                    ? hivePartitionValue(entry.path(), column.getKey())
                    : templatePartitionValue(entry.path(), column.getKey(), template);
                if (found != null
                    && PartitionValueMatcher.keepsIsolated(found.value(), column.getValue(), declaredTypes.get(column.getKey())) == false) {
                    return true;
                }
            }
            return false;
        }
    }

    // null when this file has no partition value for the column. The Hive default partition is a found null.
    private record FoundValue(@Nullable String value) {}

    @Nullable
    private static FoundValue hivePartitionValue(StoragePath path, String column) {
        for (String segment : HivePartitionDetector.directorySegments(path.path())) {
            String key = PartitionValueMatcher.folderKey(segment);
            if (column.equals(key)) {
                return new FoundValue(PartitionValueMatcher.folderValue(segment));
            }
        }
        return null;
    }

    // Listing-time pruning has no sample depth; safe because no IS_NULL hint exists (must become depth-aware if one is added).
    @Nullable
    private static FoundValue templatePartitionValue(StoragePath path, String column, String template) {
        String value = TemplatePartitionDetector.columnValue(path.path(), column, template);
        return value == null ? null : new FoundValue(value);
    }

    private static String rewriteSegment(String segment, Map<String, PartitionFilterHint> rewritableHints) {
        int eqIdx = segment.indexOf('=');
        if (eqIdx <= 0 || eqIdx >= segment.length() - 1) {
            return segment;
        }

        String key = segment.substring(0, eqIdx);
        String valuePart = segment.substring(eqIdx + 1);
        if ("*".equals(valuePart) == false) {
            return segment;
        }

        PartitionFilterHint hint = rewritableHints.get(key);
        if (hint == null) {
            return segment;
        }

        List<Object> values = hint.values();
        if (hint.isSingleValue() == false) {
            // Multi-value IN leaves key=*. The walk (or the flat value filter, when the walk withdraws) matches the
            // decoded folder value, so percent-encoded and zero-padded spellings stay without a guessed brace.
            return segment;
        }
        // Only a string that is the on-disk folder name. String.valueOf(6) would splice "6" and miss "06";
        // Boolean.TRUE would splice "true" and miss "TRUE". A decoded value ("a b") would splice a folder
        // stored encoded ("a%20b/"). The walk (or the flat value filter) keeps every typed match.
        if (values.get(0) instanceof String value && exactTemplateFolderName(value)) {
            return key + "=" + value;
        }
        return segment;
    }

    /**
     * Whether a partition value can be spliced into a glob as itself. A value holding a glob metacharacter cannot:
     * spliced raw it would be read as a wildcard and widen the listing, which is a wrong answer.
     *
     * <p>It used to be escaped instead, by wrapping each metacharacter in a one-character class — {@code a*b}
     * became {@code a[*]b}. That made the rewrite depend on class support, and it emitted {@code [[]} for a literal
     * bracket, which the matcher then refused to parse; a filter as ordinary as {@code WHERE dept == 'a[b'} on a
     * Hive dataset produced an uncaught parse failure at query time.
     *
     * <p>Declining is simply better. The rewrite is an optimisation — it narrows which prefix is listed, and the
     * row filter still runs — so skipping it lists a superset, which is always correct. There is no reason to
     * carry an escaping mechanism to save a listing on a partition value nobody writes.
     */
    private static boolean globExpressible(String value) {
        return value.indexOf('*') < 0 && value.indexOf('?') < 0 && value.indexOf('[') < 0 && value.indexOf('{') < 0;
    }

    /**
     * A TEMPLATE splice must be the folder name on disk. {@link TemplatePartitionDetector} percent-decodes
     * segments, so {@code region == "a b"} is the decoded value of {@code a%20b/} and {@code "a+b"} of
     * {@code a%2Bb/}; splicing the decoded form lists a folder that does not exist and the empty retry is
     * conclusive. Only RFC 3986 unreserved characters are a spelling a writer would leave unescaped;
     * anything else stays {@code *} and the typed filter keeps the encoded match.
     */
    private static boolean exactTemplateFolderName(String value) {
        if (globExpressible(value) == false) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            if (isUnreservedFolderChar(value.charAt(i)) == false) {
                return false;
            }
        }
        return true;
    }

    /** RFC 3986 unreserved: {@code ALPHA / DIGIT / "-" / "." / "_" / "~"}. */
    private static boolean isUnreservedFolderChar(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '.' || c == '_' || c == '~';
    }

    public static List<StorageEntry> applyFileMetadataFilters(List<StorageEntry> entries, List<PartitionFilterHint> hints) {
        FileMetadataFilter fileHints = FileMetadataFilter.resolve(hints);
        if (fileHints.isEmpty()) {
            return entries;
        }

        int beforeCount = entries.size();
        List<StorageEntry> filtered = new ArrayList<>(entries.size());
        for (StorageEntry entry : entries) {
            if (fileHints.matches(entry)) {
                filtered.add(entry);
            }
        }

        if (filtered.size() < beforeCount) {
            logger.debug("File metadata filter pruned {}/{} files from listing", beforeCount - filtered.size(), beforeCount);
        }
        return filtered;
    }

    /**
     * Returns a predicate matching {@code _file.*} hints in {@code hints}, or {@code null} when no file-metadata
     * hint is present.
     */
    @Nullable
    public static Predicate<StorageEntry> fileKeepPredicate(@Nullable List<PartitionFilterHint> hints) {
        FileMetadataFilter filter = FileMetadataFilter.resolve(hints);
        return filter.isEmpty() ? null : filter::matches;
    }

    /**
     * Requested {@code _file.*} hints with LIKE automata compiled once for the listing. A pattern that
     * cannot be compiled is undecidable and keeps every file, matching {@link PartitionValueMatcher}.
     */
    private static final class FileMetadataFilter {
        static final FileMetadataFilter NONE = new FileMetadataFilter(List.of(), null);

        private final List<PartitionFilterHint> hints;
        @Nullable
        private final ByteRunAutomaton[] likeRuns;

        private FileMetadataFilter(List<PartitionFilterHint> hints, ByteRunAutomaton[] likeRuns) {
            this.hints = hints;
            this.likeRuns = likeRuns;
        }

        static FileMetadataFilter resolve(@Nullable List<PartitionFilterHint> hints) {
            List<PartitionFilterHint> fileHints = resolveModifiedHints(fileMetadataHints(hints));
            if (fileHints.isEmpty()) {
                return NONE;
            }
            ByteRunAutomaton[] likeRuns = null;
            for (int i = 0; i < fileHints.size(); i++) {
                PartitionFilterHint hint = fileHints.get(i);
                if (hint.operator() != Operator.LIKE) {
                    continue;
                }
                if (likeRuns == null) {
                    likeRuns = new ByteRunAutomaton[fileHints.size()];
                }
                likeRuns[i] = PartitionValueMatcher.compileLike(hint);
            }
            return new FileMetadataFilter(fileHints, likeRuns);
        }

        boolean isEmpty() {
            return hints.isEmpty();
        }

        boolean matches(StorageEntry entry) {
            for (int i = 0; i < hints.size(); i++) {
                PartitionFilterHint hint = hints.get(i);
                ByteRunAutomaton likeRun = likeRuns == null ? null : likeRuns[i];
                if (matchesFileHint(entry, hint, likeRun) == false) {
                    return false;
                }
            }
            return true;
        }
    }

    private static boolean matchesFileHint(StorageEntry entry, PartitionFilterHint hint, @Nullable ByteRunAutomaton likeRun) {
        Object value = fileColumnValue(entry, hint.columnName());
        if (hint.operator() == Operator.LIKE) {
            // FileMetadataFilter already compiled; null means the pattern was undecidable. Do not compile again.
            if (likeRun == null) {
                return true;
            }
            Object pattern = hint.values().isEmpty() ? null : hint.values().get(0);
            return kept(PartitionValueMatcher.matchesLike(value, pattern, likeRun));
        }
        return switch (hint.columnName()) {
            case FileMetadataColumns.MODIFIED -> matchesModified(entry.lastModified(), hint);
            case FileMetadataColumns.RECORD_REF -> true;
            case FileMetadataColumns.PATH, FileMetadataColumns.NAME, FileMetadataColumns.DIRECTORY, FileMetadataColumns.SIZE -> kept(
                PartitionValueMatcher.matches(value, hint)
            );
            default -> throw new AssertionError("unexpected file metadata hint [" + hint.columnName() + "]");
        };
    }

    /**
     * Storage-stat value for a {@code _file.*} column. A missing parent directory and
     * {@code _file.record_ref} yield {@code null}, which {@link #kept} treats as keep.
     */
    private static Object fileColumnValue(StorageEntry entry, String column) {
        return switch (column) {
            case FileMetadataColumns.PATH -> entry.path().toString();
            case FileMetadataColumns.NAME -> entry.path().objectName();
            case FileMetadataColumns.DIRECTORY -> {
                StoragePath parent = entry.path().parentDirectory();
                yield parent == null ? null : parent.toString();
            }
            case FileMetadataColumns.SIZE -> entry.length();
            case FileMetadataColumns.MODIFIED -> entry.lastModified();
            case FileMetadataColumns.RECORD_REF -> null;
            default -> throw new AssertionError("unexpected file metadata hint [" + column + "]");
        };
    }

    /**
     * Parse each {@code _file.modified} hint once. A literal that is not a full instant is undecidable, and one such
     * literal makes the whole hint undecidable, so that hint is dropped and every file is kept for it. Hints that
     * parse are replaced with their epoch-millis values and reused for every file.
     */
    private static List<PartitionFilterHint> resolveModifiedHints(List<PartitionFilterHint> hints) {
        List<PartitionFilterHint> resolved = null;
        for (int i = 0; i < hints.size(); i++) {
            PartitionFilterHint hint = hints.get(i);
            if (FileMetadataColumns.MODIFIED.equals(hint.columnName()) == false) {
                if (resolved != null) {
                    resolved.add(hint);
                }
                continue;
            }
            if (resolved == null) {
                resolved = new ArrayList<>(hints.size());
                resolved.addAll(hints.subList(0, i));
            }
            PartitionFilterHint parsed = parsedModifiedHint(hint);
            if (parsed != null) {
                resolved.add(parsed);
            }
        }
        return resolved == null ? hints : resolved;
    }

    /**
     * The hint with each literal read as epoch millis, or {@code null} when a literal cannot be read that way.
     * An empty value list decides nothing.
     */
    @Nullable
    private static PartitionFilterHint parsedModifiedHint(PartitionFilterHint hint) {
        if (hint.values().isEmpty()) {
            return null;
        }
        List<Object> millis = new ArrayList<>(hint.values().size());
        for (Object value : hint.values()) {
            Long parsed = epochMillis(value);
            if (parsed == null) {
                return null;
            }
            millis.add(parsed);
        }
        return new PartitionFilterHint(hint.columnName(), hint.operator(), millis);
    }

    /**
     * A missing modification time is not a value the filter can exclude: {@link StorageEntry} normalises one the store
     * could not provide to {@link Instant#EPOCH}, so both null and the epoch keep the file. {@code hint} values are
     * epoch millis.
     */
    private static boolean matchesModified(Instant actual, PartitionFilterHint hint) {
        if (actual == null || actual.equals(Instant.EPOCH)) {
            return true;
        }
        return kept(PartitionValueMatcher.matches(actual.toEpochMilli(), hint));
    }

    /** Epoch millis of a {@code Long} or a full-instant {@code String}, or {@code null} when the literal cannot be read. */
    @Nullable
    private static Long epochMillis(Object value) {
        if (value instanceof Long l) {
            return l;
        }
        if (value instanceof String s) {
            try {
                return Instant.parse(s).toEpochMilli();
            } catch (DateTimeParseException e) {
                return null;
            }
        }
        return null;
    }

    /** {@code null} from the matcher means the hint cannot be decided, so the file is kept. */
    private static boolean kept(@Nullable Boolean matches) {
        return matches == null || matches;
    }
}
