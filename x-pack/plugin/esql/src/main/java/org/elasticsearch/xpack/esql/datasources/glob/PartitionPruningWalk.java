/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThrottledIterator;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.HivePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.PartitionValueMatcher;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector.WalkLayout;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Hint-narrowed enumeration of a partition tree: the tree is walked level by level via
 * {@link StorageProvider#listChildren}, and a folder a partition hint excludes is never listed. Hive layouts
 * match {@code key=value} names; TEMPLATE layouts with a fixed-depth glob match by position in
 * {@code partition_path}. On a bare {@code **} glob the textual rewrite has nothing to act on, so this is
 * the only listing-time pruning for Hive. TEMPLATE never walks {@code **}. Folders are matched by typed
 * value ({@link PartitionValueMatcher}, shared with the read layer), so e.g. {@code month == 6} keeps a
 * zero-padded {@code 06} (or {@code month=06}) and a NULL partition is never pruned.
 *
 * <p><b>Fail-closed.</b> Returning {@code null} means "use the flat listing", a superset, used when the walk cannot
 * prove a narrowing: the provider cannot enumerate directories (or a directory exceeds {@link #MAX_LISTED_CHILDREN}),
 * or no hinted level is found (typically a data-column filter). A bare {@code **} may
 * cross up to {@link #MAX_UNHINTED_GLOBSTAR_LEVELS} leading unhinted {@code key=value} levels — the AWS
 * account, service, and region prefix in front of {@code year} — while a hint is pending, then prunes at the
 * first hinted key. A hint that never appears as a folder flat-lists past that cap. On a tree no deeper than the
 * cap (e.g. {@code year/month/day}) a data-column filter therefore lists every folder, up to the listing budget,
 * before flat-listing. A keyed glob ({@code key=*} / {@code key=literal} segments) may descend an unhinted
 * leading identity key when a hinted key of that glob is still pending, with no such cap. A TEMPLATE layout has
 * known depth, so leftover pending after the last glob-directory level finishes survivors instead of listing past
 * the layout and withdrawing. A mid-walk store {@link IOException} is not a withdraw: it fails the listing rather
 * than flattening the prefix. Transient retries sit on the storage provider; this class does not add a second retry.
 * Limit errors ({@link DiscoveredFilesLimitException}) likewise propagate. Survivors are finished with one recursive
 * listing each, but only when something was pruned and {@link #cheaperToFinish} says the remaining listings cost no
 * more LIST pages than one flat listing of the prefix (the first survivor is already listed). An undersized first
 * sample does not shrink that prefix estimate when a later shaped survivor is at least {@link #MIN_FINISH_SAMPLE}:
 * the flat side then uses {@code k' = max(k, MIN_FINISH_SAMPLE)} so one quiet folder cannot make a 90-day
 * 154-prefix 1-day listing look cheaper than finishing. A uniformly sparse bucket uses measured {@code k} and
 * can still flatten. A 14-day or 30-day prefix of that same 1-day {@code S} still flattens. Finish applies
 * the folder-range predicate per file so grain-IN extras do not count toward {@code max_discovered_files}.
 * Otherwise the walk returns {@code null} and the caller flat-lists. Exception: a {@code **} walk that crossed
 * an unhinted identity level still finishes when {@link #finishPageGap} is positive but no larger than the
 * {@code listChildren} calls already spent. A larger gap keeps the probe, and the walk flat-lists.
 *
 * <p><b>Trust boundary.</b> Pruning on {@code year} is sound only if {@code year} really is a partition column, and
 * the walk cannot see inside pruned folders. The caller must therefore verify that every {@link
 * WalkResult#prunedColumns} entry is detected as a partition column of the returned listing, and otherwise discard
 * the walk (see {@code GlobExpander}). A layout broken only inside a pruned subtree stays unverifiable — the same
 * trust the keyed-glob rewrite already places in the layout.
 */
final class PartitionPruningWalk {

    private static final Logger logger = LogManager.getLogger(PartitionPruningWalk.class);

    /**
     * Default ceiling on issued {@code listChildren} calls in one walk. Finish {@code listObjects} pages
     * are not counted. Production reads {@code esql.external.max_directory_listings}; this is that
     * setting's default and the value tests use when they do not pass a cap. 3000 is observed 2111
     * {@code listChildren} for a 7-day hour-grain walk on the 154-prefix tree, plus headroom for a
     * wider account/region fan-out. Peeks are already in that 2111.
     */
    static final int DEFAULT_MAX_DIRECTORY_LISTINGS = 3_000;

    private static final BooleanSupplier NEVER_CANCELLED = () -> false;

    /**
     * Ceiling on pruned directories retained as probe sources for a one-file inference anchor. Outermost pruned
     * folders first; the walk records them as it goes and does not list them again.
     */
    static final int MAX_PRUNED_DIRS_FOR_ANCHOR = 16;

    /**
     * Ceiling on one directory's materialized children — {@link StorageProvider#listChildren} buffers a whole
     * directory, unlike the flat listing's lazy iterator. Providers return {@code null} past the limit. 10k bounds
     * the buffer to roughly a megabyte while still covering the widest realistic partition levels (e.g. a date key
     * over ~27 years of days); anything wider is the many-children shape where lazy flat listing is the right tool.
     */
    static final int MAX_LISTED_CHILDREN = 10_000;

    /**
     * Leading unhinted {@code key=value} levels a bare {@code **} may cross before a hint has to match.
     * Three is the AWS flow-log identity prefix ({@code aws-account-id}, {@code aws-service},
     * {@code aws-region}) in front of {@code year}. A hint that is not a folder key stops here, after
     * listing every folder of those levels (up to the listing budget).
     */
    static final int MAX_UNHINTED_GLOBSTAR_LEVELS = 3;

    /** Occupies a completed peek slot after folder values are consumed so the payload can be dropped. */
    private static final StorageChildren SLOT_DONE = new StorageChildren(List.of(), List.of());

    /**
     * LIST page size used by {@link #cheaperToFinish}. S3 ListObjectsV2's default; {@link StorageProvider} does
     * not expose a page size.
     */
    static final int LIST_PAGE_SIZE = 1000;

    /**
     * Floor on the first-survivor object count used as {@code k'} when sizing the prefix in
     * {@link #cheaperToFinish}, but only when a later shaped survivor has at least this many objects
     * (the first folder is unusually quiet). Not a min-sample of folders and not a page-size law: 154
     * remaining-1 of a 90-day 154-prefix tree ({@code L = 154 * 90}) need {@code k' >= 11} so
     * {@code 153 <= ceil(L * k' / P)} at {@link #LIST_PAGE_SIZE} 1000. 12 is that break-even plus slack
     * if {@code estimatedPrefixWidth} lands a little under {@code 154 * 90}. Same {@code S}, 14-day
     * {@code L = 2156}: need {@code k' >= 71}; floor 12 still flattens. 30-day same. Finish cost still
     * uses measured {@code k}. A uniformly sparse bucket (second sample also below this) uses measured
     * {@code k} and can still flatten.
     */
    static final int MIN_FINISH_SAMPLE = 12;

    /**
     * Test-only override of {@link #finishSurvivors}' cost check. Production always uses {@link FinishMode#RULE}.
     * Captured on the {@link WalkSession} at construction so {@link #tryWalkAsync} honors {@link #withFinishMode}
     * from the calling thread.
     */
    enum FinishMode {
        RULE,
        ALWAYS_FINISH,
        ALWAYS_FLAT
    }

    private static final ThreadLocal<FinishMode> FINISH_MODE = ThreadLocal.withInitial(() -> FinishMode.RULE);

    private PartitionPruningWalk() {}

    /**
     * Runs {@code body} with a test-only {@link #finishSurvivors} policy. Restores the previous mode even if
     * {@code body} throws.
     */
    static <T> T withFinishMode(FinishMode mode, CheckedSupplier<T, IOException> body) throws IOException {
        FinishMode previous = FINISH_MODE.get();
        FINISH_MODE.set(mode);
        try {
            return body.get();
        } finally {
            if (previous == FinishMode.RULE) {
                FINISH_MODE.remove();
            } else {
                FINISH_MODE.set(previous);
            }
        }
    }

    /** Test-only. Clears a leaked {@link FinishMode} override on the current thread. */
    static void clearFinishMode() {
        FINISH_MODE.remove();
    }

    /**
     * True when finishing the remaining {@code survivors - 1} directories costs no more LIST pages than
     * flattening {@code estimatedPrefixWidth} directories of the same size, given the first survivor is
     * already listed: {@code (S - 1) * ceil(k / P) <= ceil(L * k' / P)} with
     * {@code k' = max(k, MIN_FINISH_SAMPLE)}. Flatten still pays the prefix
     * listing on top of that probe; finish reuses it. {@code estimatedPrefixWidth} is the product, over
     * walked levels, of average partition-shaped children per listed directory.
     *
     * <p>{@code k'} sizes the prefix; finish cost still uses measured {@code k}. {@link #MIN_FINISH_SAMPLE}
     * is the 90-day × 154-prefix 1-day break-even plus slack, not the measured count and not a page-size
     * law. A 14-day or 30-day prefix of that same 1-day {@code S} still flattens. {@code finishSurvivors}
     * applies the floor only when a later shaped survivor is at least {@link #MIN_FINISH_SAMPLE}.
     */
    static boolean cheaperToFinish(int survivors, long objectsUnderFirst, double estimatedPrefixWidth) {
        return cheaperToFinish(survivors, objectsUnderFirst, estimatedPrefixWidth, LIST_PAGE_SIZE, true);
    }

    static boolean cheaperToFinish(int survivors, long objectsUnderFirst, double estimatedPrefixWidth, int pageSize) {
        return cheaperToFinish(survivors, objectsUnderFirst, estimatedPrefixWidth, pageSize, true);
    }

    /**
     * @param floorPrefix when false, the prefix product uses measured {@code k} (uniformly sparse). When
     *                    true, {@code k' = max(k, MIN_FINISH_SAMPLE)}.
     */
    static boolean cheaperToFinish(int survivors, long objectsUnderFirst, double estimatedPrefixWidth, int pageSize, boolean floorPrefix) {
        return finishPageGap(survivors, objectsUnderFirst, estimatedPrefixWidth, pageSize, floorPrefix) <= 0;
    }

    /**
     * How many more LIST pages finishing costs than one flat listing of the prefix.
     * Positive when finishing costs more, zero when the two are tied, negative when finishing is cheaper.
     * Zero survivors return {@code -1}.
     */
    static double finishPageGap(int survivors, long objectsUnderFirst, double estimatedPrefixWidth, int pageSize, boolean floorPrefix) {
        if (survivors <= 0) {
            return -1;
        }
        if (pageSize <= 0) {
            throw new IllegalArgumentException("pageSize must be positive: " + pageSize);
        }
        // An empty LIST still costs one page. Billing k=0 as 1 keeps an empty first survivor from
        // making every remaining listing look free. The prefix estimate floors k at MIN_FINISH_SAMPLE
        // only when the caller saw a later folder that is not also tiny.
        long k = Math.max(1L, objectsUnderFirst);
        long kForPrefix = floorPrefix ? Math.max(k, MIN_FINISH_SAMPLE) : k;
        long pagesPerDir = ceilDiv(k, pageSize);
        double remainingFinishPages = (double) (survivors - 1) * pagesPerDir;
        double flatPages = Math.ceil(estimatedPrefixWidth * kForPrefix / pageSize);
        return remainingFinishPages - flatPages;
    }

    /** Ceiling of {@code n / d} for non-negative {@code n}; 0 when {@code n} is 0. */
    static long ceilDiv(long n, int d) {
        if (n <= 0) {
            return 0;
        }
        return (n + d - 1L) / d;
    }

    /**
     * A walked listing: the matched files (unsorted), the columns folders were pruned on (which the caller must
     * validate against the detected partition columns), the exclusion tally for the user-facing warning, and the
     * type inferred for each partition key from all values seen during the walk (including a one-level retroactive
     * peek into pruned dirs — see {@link #walk}). The caller compares these types against the types detected in the
     * walked file set to catch cases where a pruned subtree was the sole source of a type-widening folder value.
     * {@link #prunedDirs} is the outermost-first probe list (capped at {@link #MAX_PRUNED_DIRS_FOR_ANCHOR}) used
     * when the walk matched nothing: an empty glob under surviving dirs still needs a directory that holds a file.
     */
    record WalkResult(
        List<StorageEntry> matched,
        Set<String> prunedColumns,
        int excludedCount,
        String excludedExample,
        String excludedExampleEntry,
        Map<String, DataType> columnFullTypes,
        List<StoragePath> prunedDirs,
        @Nullable StorageEntry fileKeepStash,
        int globKeptCount,
        int listed,
        boolean truncated
    ) {}

    @Nullable
    static GlobExpander.WalkSurvivors discoverSurvivors(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int maxFiles,
        @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut,
        PlanningMemory probeMemory,
        boolean allowSecondProbe
    ) throws IOException {
        return discoverSurvivors(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            pathTemplate,
            declaredTypes,
            maxFiles,
            diagnosticsOut,
            null,
            probeMemory,
            allowSecondProbe
        );
    }

    @Nullable
    static GlobExpander.WalkSurvivors discoverSurvivors(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int maxFiles,
        @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut,
        @Nullable AtomicReference<WalkResult> completedOut,
        PlanningMemory probeMemory,
        boolean allowSecondProbe
    ) throws IOException {
        WalkSession session = new WalkSession(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            pathTemplate,
            declaredTypes,
            maxFiles,
            diagnosticsOut
        );
        return session.runDiscoverSequential(probeMemory, allowSecondProbe, completedOut);
    }

    /**
     * Async counterpart of {@link #discoverSurvivors}. Runs BFS levels and retroactive peeks concurrently on
     * {@code executor}, then runs the bounded finish probe on the executor thread without draining surviving
     * directories.
     */
    static void discoverSurvivorsAsync(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<GlobExpander.WalkSurvivors> listener,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int maxFiles,
        @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut,
        PlanningMemory probeMemory,
        boolean allowSecondProbe
    ) {
        discoverSurvivorsAsync(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            concurrency,
            executor,
            listener,
            pathTemplate,
            declaredTypes,
            maxFiles,
            diagnosticsOut,
            null,
            probeMemory,
            allowSecondProbe
        );
    }

    static void discoverSurvivorsAsync(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<GlobExpander.WalkSurvivors> listener,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int maxFiles,
        @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut,
        @Nullable AtomicReference<WalkResult> completedOut,
        PlanningMemory probeMemory,
        boolean allowSecondProbe
    ) {
        ActionListener<GlobExpander.WalkSurvivors> once = ActionListener.notifyOnce(listener);
        if (concurrency <= 1 || executor == EsExecutors.DIRECT_EXECUTOR_SERVICE) {
            ActionListener.completeWith(
                once,
                () -> discoverSurvivors(
                    provider,
                    prefix,
                    matcher,
                    nameFilter,
                    hints,
                    maxDiscoveredFiles,
                    glob,
                    folderRange,
                    fileKeep,
                    maxListedObjects,
                    maxDirectoryListings,
                    cancelled,
                    pathTemplate,
                    declaredTypes,
                    maxFiles,
                    diagnosticsOut,
                    completedOut,
                    probeMemory,
                    allowSecondProbe
                )
            );
            return;
        }
        WalkSession session;
        try {
            session = new WalkSession(
                provider,
                prefix,
                matcher,
                nameFilter,
                hints,
                maxDiscoveredFiles,
                glob,
                folderRange,
                fileKeep,
                maxListedObjects,
                maxDirectoryListings,
                cancelled,
                pathTemplate,
                declaredTypes,
                maxFiles,
                diagnosticsOut
            );
        } catch (RuntimeException e) {
            once.onFailure(e);
            return;
        }
        session.runDiscoverAsync(Math.max(1, concurrency), executor, probeMemory, allowSecondProbe, completedOut, once);
    }

    /**
     * Walks the tree under {@code prefix}, or returns {@code null} when the caller should fall back to the
     * flat listing (unprovable narrowing). A store {@link IOException} is thrown rather than converted to a
     * flat listing of the prefix.
     */
    @Nullable
    static WalkResult tryWalk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob
    ) throws IOException {
        return tryWalk(provider, prefix, matcher, nameFilter, hints, maxDiscoveredFiles, glob, null, null);
    }

    static WalkResult tryWalk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        return tryWalk(provider, prefix, matcher, nameFilter, hints, maxDiscoveredFiles, glob, folderRange, null, Integer.MAX_VALUE);
    }

    static WalkResult tryWalk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep
    ) throws IOException {
        return tryWalk(provider, prefix, matcher, nameFilter, hints, maxDiscoveredFiles, glob, folderRange, fileKeep, Integer.MAX_VALUE);
    }

    static WalkResult tryWalk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects
    ) throws IOException {
        return tryWalk(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            DEFAULT_MAX_DIRECTORY_LISTINGS,
            NEVER_CANCELLED
        );
    }

    static WalkResult tryWalk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled
    ) throws IOException {
        return tryWalk(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            null
        );
    }

    static WalkResult tryWalk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        @Nullable String pathTemplate
    ) throws IOException {
        return tryWalk(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            pathTemplate,
            Map.of(),
            Integer.MAX_VALUE,
            null
        );
    }

    static WalkResult tryWalk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int maxFiles,
        @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut
    ) throws IOException {
        return walk(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            pathTemplate,
            declaredTypes,
            maxFiles,
            diagnosticsOut
        );
    }

    /**
     * Async counterpart of {@link #tryWalk}: each directory level, each retroactive peek batch, and the
     * finish {@code listObjects} of surviving folders are listed concurrently on {@code executor} via
     * {@link ThrottledIterator}, results merged in directory-slot order. Finish pages do not count
     * against {@code maxDirectoryListings}. The calling thread is not blocked; {@code listener} fires
     * on an executor thread. A cancelled child fails with {@link TaskCancelledException}. A store
     * {@link IOException} fails the listener rather than completing with {@code null}. {@code null}
     * remains a walk withdraw (unsupported {@code listChildren}, ceiling, stray). Output and
     * directory-listing count match the sequential walk: peeks consume the remaining
     * {@code maxDirectoryListings} budget greedily, then fail closed if any peek was skipped. Finish
     * {@code listObjects} pages are a separate counter and do not count against that ceiling.
     */
    static void tryWalkAsync(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<WalkResult> listener
    ) {
        tryWalkAsync(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            concurrency,
            executor,
            listener,
            null
        );
    }

    static void tryWalkAsync(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<WalkResult> listener,
        @Nullable String pathTemplate
    ) {
        tryWalkAsync(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            concurrency,
            executor,
            listener,
            pathTemplate,
            Map.of(),
            Integer.MAX_VALUE,
            null
        );
    }

    static void tryWalkAsync(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<WalkResult> listener,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int maxFiles,
        @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut
    ) {
        WalkSession session;
        try {
            session = new WalkSession(
                provider,
                prefix,
                matcher,
                nameFilter,
                hints,
                maxDiscoveredFiles,
                glob,
                folderRange,
                fileKeep,
                maxListedObjects,
                maxDirectoryListings,
                cancelled,
                pathTemplate,
                declaredTypes,
                maxFiles,
                diagnosticsOut
            );
        } catch (RuntimeException e) {
            listener.onFailure(e);
            return;
        }
        session.runAsync(Math.max(1, concurrency), executor, listener);
    }

    /**
     * Hive {@code key=} segments of {@code globPart} (star or pinned value). A {@code **} glob has none;
     * leading unhinted levels then use {@link #descendUnhintedGlobstarLevel}.
     */
    static Set<String> keyedGlobKeys(String glob) {
        if (glob == null || glob.isEmpty()) {
            return Set.of();
        }
        Set<String> keys = new HashSet<>();
        for (String segment : glob.split("/")) {
            String key = PartitionValueMatcher.folderKey(segment);
            if (key != null) {
                keys.add(key);
            }
        }
        return keys;
    }

    @Nullable
    private static WalkResult walk(
        StorageProvider provider,
        StoragePath prefix,
        GlobMatcher matcher,
        ExclusionConfig.NameFilter nameFilter,
        List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        String glob,
        @Nullable FolderRangePredicate folderRange,
        @Nullable Predicate<StorageEntry> fileKeep,
        int maxListedObjects,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int maxFiles,
        @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut
    ) throws IOException {
        return new WalkSession(
            provider,
            prefix,
            matcher,
            nameFilter,
            hints,
            maxDiscoveredFiles,
            glob,
            folderRange,
            fileKeep,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            pathTemplate,
            declaredTypes,
            maxFiles,
            diagnosticsOut
        ).runSequential();
    }

    /**
     * A keyed glob may walk through an unhinted hive level (keep every child) when a hinted key of that
     * glob is still pending. Never prune the unhinted level. A bare {@code **} is
     * {@link #descendUnhintedGlobstarLevel}, not this method.
     */
    private static boolean descendUnhintedKeyedLevel(Set<String> levelKeys, Set<String> pending, Set<String> keyedGlobKeys) {
        if (keyedGlobKeys.isEmpty() || levelKeys.isEmpty()) {
            return false;
        }
        boolean pendingKeyedHint = false;
        for (String column : pending) {
            if (keyedGlobKeys.contains(column)) {
                pendingKeyedHint = true;
                break;
            }
        }
        if (pendingKeyedHint == false) {
            return false;
        }
        for (String key : levelKeys) {
            if (keyedGlobKeys.contains(key)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A bare {@code **} may walk through a leading unhinted hive level while a hint is still pending and no
     * hinted level has matched yet, up to {@link #MAX_UNHINTED_GLOBSTAR_LEVELS}. Unshaped siblings stay in the
     * frontier, the same as a keyed glob. Past the cap, or once a hinted level has matched, the caller withdraws
     * or finishes rather than walking a data-column hint down every day.
     */
    private static boolean descendUnhintedGlobstarLevel(
        Set<String> levelKeys,
        Set<String> pending,
        Set<String> keyedGlobKeys,
        boolean anyLevelHinted,
        int walkLevel
    ) {
        if (keyedGlobKeys.isEmpty() == false || anyLevelHinted || levelKeys.isEmpty() || pending.isEmpty()) {
            return false;
        }
        return walkLevel < MAX_UNHINTED_GLOBSTAR_LEVELS;
    }

    /**
     * Lists the direct children of each pruned dir in {@code peeks}, adding any {@code key=value} directory
     * entries to {@code seenValues} as shadow values for type-divergence detection. Each LIST is consumed as
     * it returns so the walk retains folder values, not the full {@link StorageChildren} payload. Returns
     * a stop reason when a peek could not complete (budget exhausted or directory too wide to buffer).
     * Mid-walk callers fall back to a flat listing. The terminal one-directory peek does not: that folder
     * is already outside the listing. Issues at most the remaining
     * listing budget, matching the sequential walk's greedy ceiling. Callers may skip leftover peeks when
     * survivors already typed the new key.
     */
    @Nullable
    private static WalkDiagnostics.StopReason processPendingPeeks(
        StorageProvider provider,
        List<StoragePath> peeks,
        Map<String, List<String>> seenValues,
        AtomicInteger listings,
        int maxDirectoryListings,
        BooleanSupplier cancelled,
        @Nullable WalkLayout templateLayout,
        int walkLevel,
        int childLimit
    ) throws IOException {
        if (cancelled.getAsBoolean()) {
            throw new TaskCancelledException("listing cancelled");
        }
        List<StoragePath> toPeek = peeksToIssue(peeks, listings.get(), maxDirectoryListings);
        if (toPeek == null) {
            return WalkDiagnostics.StopReason.PEEK_BUDGET;
        }
        for (StoragePath dir : toPeek) {
            if (cancelled.getAsBoolean()) {
                throw new TaskCancelledException("listing cancelled");
            }
            listings.incrementAndGet();
            StorageChildren children = provider.listChildren(dir, childLimit);
            if (cancelled.getAsBoolean()) {
                throw new TaskCancelledException("listing cancelled");
            }
            if (children == null) {
                return WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED;
            }
            applyPeekChildren(children, seenValues, templateLayout, walkLevel);
        }
        return toPeek.size() == peeks.size() ? null : WalkDiagnostics.StopReason.PEEK_BUDGET;
    }

    /**
     * First {@code min(peeks, remaining budget)} dirs, or {@code null} when none fit. Callers skip leftover
     * peeks when survivors already typed the new key; otherwise list the slice then fail closed.
     */
    @Nullable
    private static List<StoragePath> peeksToIssue(List<StoragePath> peeks, int issued, int maxDirectoryListings) {
        int remaining = maxDirectoryListings - issued;
        if (remaining <= 0) {
            return null;
        }
        if (remaining < peeks.size()) {
            return peeks.subList(0, remaining);
        }
        return peeks;
    }

    private static void applyPeekChildren(
        StorageChildren peekChildren,
        Map<String, List<String>> seenValues,
        @Nullable WalkLayout templateLayout,
        int walkLevel
    ) {
        if (templateLayout != null) {
            WalkLayout.Level role = templateLayout.level(walkLevel);
            if (role.isPlaceholder() == false) {
                return;
            }
            for (StoragePath sub : peekChildren.directories()) {
                String folderName = sub.objectName();
                if (role.matchesGlobPrefix(folderName) == false) {
                    continue;
                }
                List<Map.Entry<String, String>> extracted = role.extractValues(folderName);
                if (extracted == null) {
                    continue;
                }
                for (Map.Entry<String, String> entry : extracted) {
                    seenValues.computeIfAbsent(entry.getKey(), k -> new ArrayList<>()).add(entry.getValue());
                }
            }
            return;
        }
        for (StoragePath sub : peekChildren.directories()) {
            String key = PartitionValueMatcher.folderKey(sub.objectName());
            if (key != null) {
                seenValues.computeIfAbsent(key, k -> new ArrayList<>()).add(PartitionValueMatcher.folderValue(sub.objectName()));
            }
        }
    }

    /**
     * Infers the {@link DataType} for each partition key from all values collected during the walk.
     * Insertion order of values in each list does not matter: {@link HivePartitionDetector#inferType}
     * scans the whole list. A key in {@code declaredTypes} has that type whatever its values, as in detection.
     */
    private static Map<String, DataType> inferColumnTypes(Map<String, List<String>> seenValues, Map<String, DataType> declaredTypes) {
        if (seenValues.isEmpty()) {
            return Map.of();
        }
        Map<String, DataType> types = new LinkedHashMap<>();
        for (Map.Entry<String, List<String>> e : seenValues.entrySet()) {
            DataType declared = declaredTypes.get(e.getKey());
            types.put(e.getKey(), declared != null ? declared : HivePartitionDetector.inferType(e.getValue()));
        }
        return types;
    }

    /** Product update: skip empty levels so a file-only listing does not zero the prefix-width estimate. */
    private static double bumpPrefixWidth(double estimatedPrefixWidth, int listedDirs, int shapedCount) {
        if (listedDirs <= 0 || shapedCount <= 0) {
            return estimatedPrefixWidth;
        }
        return estimatedPrefixWidth * ((double) shapedCount / listedDirs);
    }

    /**
     * Ends a walk whose remaining subtrees no hint can narrow: one recursive listing per survivor, but only when
     * something was pruned and {@link #cheaperToFinish} says the remaining listings cost no more LIST pages than
     * one flat listing of the prefix — otherwise {@code null} to signal a flat fallback. A bare {@code **} that
     * crossed an unhinted identity level still finishes when the page gap is within the {@code listChildren}
     * calls already spent.
     *
     * <p>The first partition-shaped survivor is listed before the decision so {@code k} is measured rather than
     * guessed. Junk dirs ({@code _temporary}) sort first in {@code dirs} and would understate {@code k}. A first
     * sample smaller than {@link #MIN_FINISH_SAMPLE} lists one later shaped survivor only when the floor would
     * change flatten vs finish. The floor then applies only if that later sample is at least
     * {@link #MIN_FINISH_SAMPLE}. If the rule then flattens, those probe LISTs are wasted; the collector is
     * discarded with the {@code null} return.
     */
    @Nullable
    private static WalkResult finishSurvivors(
        Collector collector,
        StorageProvider provider,
        List<StoragePath> dirs,
        Set<String> prunedColumns,
        Map<String, DataType> columnFullTypes,
        double estimatedPrefixWidth,
        List<StoragePath> prunedDirs,
        FinishMode mode,
        boolean templateFrontier,
        boolean forceFinish,
        int listingsSpent
    ) throws IOException {
        if (collector.truncated()) {
            return collector.result(prunedColumns, columnFullTypes, prunedDirs);
        }
        if (prunedColumns.isEmpty()) {
            return null;
        }
        if (mode == FinishMode.ALWAYS_FLAT) {
            return null;
        }
        if (dirs.isEmpty()) {
            return collector.result(prunedColumns, columnFullTypes, prunedDirs);
        }
        try (FinishProbe probe = probeFinish(provider, dirs, estimatedPrefixWidth, mode, templateFrontier)) {
            if (shouldFlatten(probe, forceFinish, listingsSpent)) {
                return null;
            }
            applyFinishProbe(collector, probe);
            addRemainingDirs(collector, provider, dirs, probe.measure, probe.second);
            return collector.result(prunedColumns, columnFullTypes, prunedDirs);
        }
    }

    /**
     * Async counterpart of {@link #finishSurvivors}: probes {@code k} on this thread (same cheaperToFinish
     * arithmetic), then lists remaining survivor folders concurrently. Finish {@code listObjects} do not
     * increment the directory-listing counter. Ordered merge into {@code collector}; a store failure
     * fails the listener rather than flattening.
     */
    private static void finishSurvivorsAsync(
        Collector collector,
        StorageProvider provider,
        List<StoragePath> dirs,
        Set<String> prunedColumns,
        Map<String, DataType> columnFullTypes,
        double estimatedPrefixWidth,
        List<StoragePath> prunedDirs,
        FinishMode mode,
        boolean templateFrontier,
        boolean forceFinish,
        int listingsSpent,
        int concurrency,
        Executor executor,
        BooleanSupplier cancelled,
        ActionListener<WalkResult> listener
    ) {
        ActionListener<WalkResult> once = ActionListener.notifyOnce(listener);
        if (concurrency <= 1 || executor == EsExecutors.DIRECT_EXECUTOR_SERVICE) {
            ActionListener.completeWith(
                once,
                () -> finishSurvivors(
                    collector,
                    provider,
                    dirs,
                    prunedColumns,
                    columnFullTypes,
                    estimatedPrefixWidth,
                    prunedDirs,
                    mode,
                    templateFrontier,
                    forceFinish,
                    listingsSpent
                )
            );
            return;
        }
        if (collector.truncated()) {
            once.onResponse(collector.result(prunedColumns, columnFullTypes, prunedDirs));
            return;
        }
        if (prunedColumns.isEmpty() || mode == FinishMode.ALWAYS_FLAT) {
            once.onResponse(null);
            return;
        }
        if (dirs.isEmpty()) {
            once.onResponse(collector.result(prunedColumns, columnFullTypes, prunedDirs));
            return;
        }
        FinishProbe probe = null;
        try {
            Exception cancelledNow = cancellationFailure(cancelled);
            if (cancelledNow != null) {
                once.onFailure(cancelledNow);
                return;
            }
            probe = probeFinish(provider, dirs, estimatedPrefixWidth, mode, templateFrontier);
            if (shouldFlatten(probe, forceFinish, listingsSpent)) {
                once.onResponse(null);
                return;
            }
            applyFinishProbe(collector, probe);
            closeDirSample(probe.secondSample);
            probe.secondSample = null;
            if (collector.truncated()) {
                once.onResponse(collector.result(prunedColumns, columnFullTypes, prunedDirs));
                return;
            }
            List<StoragePath> remaining = remainingFinishDirs(dirs, probe.measure, probe.second);
            if (remaining.isEmpty()) {
                once.onResponse(collector.result(prunedColumns, columnFullTypes, prunedDirs));
                return;
            }
            listObjectsParallel(provider, remaining, collector, concurrency, executor, cancelled, new ActionListener<>() {
                @Override
                public void onResponse(Void unused) {
                    once.onResponse(collector.result(prunedColumns, columnFullTypes, prunedDirs));
                }

                @Override
                public void onFailure(Exception e) {
                    once.onFailure(e);
                }
            });
        } catch (Exception e) {
            once.onFailure(e);
        } finally {
            if (probe != null) {
                try {
                    probe.close();
                } catch (IOException close) {
                    logger.debug("Closing finish sample after async probe", close);
                }
            }
        }
    }

    /**
     * First-shaped-dir listing, optional second sample, and cheaperToFinish. Remaining drain is sequential
     * {@link #addRemainingDirs} or {@link #listObjectsParallel}; this probe must stay shared so
     * cheaperToFinish arithmetic cannot drift.
     */
    private static FinishProbe probeFinish(
        StorageProvider provider,
        List<StoragePath> dirs,
        double estimatedPrefixWidth,
        FinishMode mode,
        boolean templateFrontier
    ) throws IOException {
        int measure = templateFrontier ? 0 : indexOfFirstShapedDir(dirs);
        List<StorageEntry> firstBatch = listDir(provider, dirs.get(measure));
        int second = -1;
        DirSample secondSample = null;
        boolean floorPrefix = true;
        try {
            if (shouldProbeSecondDir(dirs.size(), firstBatch.size(), estimatedPrefixWidth, mode, true)) {
                floorPrefix = false;
                second = secondProbeDirIndex(dirs, measure, templateFrontier);
                if (second >= 0) {
                    secondSample = listDirSample(provider, dirs.get(second), MIN_FINISH_SAMPLE);
                    floorPrefix = secondSample.size() >= MIN_FINISH_SAMPLE;
                }
            }
            double pageGap = computePageGap(dirs.size(), firstBatch.size(), estimatedPrefixWidth, mode, floorPrefix);
            return new FinishProbe(measure, second, firstBatch, secondSample, pageGap);
        } catch (Exception e) {
            closeDirSample(secondSample);
            throw e;
        }
    }

    private static void applyFinishProbe(Collector collector, FinishProbe probe) throws IOException {
        for (StorageEntry entry : probe.firstBatch) {
            collector.add(entry);
            if (collector.truncated()) {
                return;
            }
        }
        if (probe.secondSample != null && collector.truncated() == false) {
            probe.secondSample.drainInto(collector);
        }
    }

    private static final class FinishProbe implements AutoCloseable {
        final int measure;
        final int second;
        final List<StorageEntry> firstBatch;
        @Nullable
        DirSample secondSample;
        /** Positive when finishing costs more LIST pages than flattening. */
        final double pageGap;

        FinishProbe(int measure, int second, List<StorageEntry> firstBatch, @Nullable DirSample secondSample, double pageGap) {
            this.measure = measure;
            this.second = second;
            this.firstBatch = firstBatch;
            this.secondSample = secondSample;
            this.pageGap = pageGap;
        }

        @Override
        public void close() throws IOException {
            closeDirSample(secondSample);
            secondSample = null;
        }
    }

    /**
     * Pages prefer a flat listing. A bare {@code **} that already crossed an unhinted identity level
     * still finishes when that page gap is within the {@code listChildren} calls already issued, so a
     * single day is not put back by flattening. A weak prune, whose gap exceeds that spend, still flattens.
     */
    private static boolean shouldFlatten(FinishProbe probe, boolean forceFinish, int listingsSpent) {
        return shouldFlatten(probe.pageGap, forceFinish, listingsSpent);
    }

    private static boolean shouldFlatten(double pageGap, boolean forceFinish, int listingsSpent) {
        return pageGap > 0 && (forceFinish == false || pageGap > listingsSpent);
    }

    private static boolean shouldProbeSecondDir(
        int survivors,
        long objectsUnderFirst,
        double estimatedPrefixWidth,
        FinishMode mode,
        boolean firstComplete
    ) {
        if (mode != FinishMode.RULE || firstComplete == false || objectsUnderFirst >= MIN_FINISH_SAMPLE) {
            return false;
        }
        boolean unfloored = cheaperToFinish(survivors, objectsUnderFirst, estimatedPrefixWidth, LIST_PAGE_SIZE, false);
        boolean floored = cheaperToFinish(survivors, objectsUnderFirst, estimatedPrefixWidth, LIST_PAGE_SIZE, true);
        return unfloored == false && floored;
    }

    private static int secondProbeDirIndex(List<StoragePath> dirs, int measure, boolean templateFrontier) {
        return templateFrontier ? (dirs.size() > 1 ? 1 : -1) : indexOfNextShapedDir(dirs, measure);
    }

    private static double computePageGap(
        int survivors,
        long objectsUnderFirst,
        double estimatedPrefixWidth,
        FinishMode mode,
        boolean floorPrefix
    ) {
        return mode == FinishMode.RULE ? finishPageGap(survivors, objectsUnderFirst, estimatedPrefixWidth, LIST_PAGE_SIZE, floorPrefix) : 0;
    }

    private static void closeDirSample(@Nullable DirSample sample) throws IOException {
        if (sample != null) {
            sample.close();
        }
    }

    private static void addRemainingDirs(Collector collector, StorageProvider provider, List<StoragePath> dirs, int measure, int second)
        throws IOException {
        for (int i = 0; i < dirs.size(); i++) {
            if (i != measure && i != second && collector.truncated() == false) {
                collector.addRecursively(provider, dirs.get(i));
            }
        }
    }

    private static List<StoragePath> remainingFinishDirs(List<StoragePath> dirs, int measure, int second) {
        List<StoragePath> remaining = new ArrayList<>(Math.max(dirs.size() - 1, 0));
        for (int i = 0; i < dirs.size(); i++) {
            if (i != measure && i != second) {
                remaining.add(dirs.get(i));
            }
        }
        return remaining;
    }

    /**
     * Index of the first {@code key=value} folder in {@code dirs}, else {@code 0}. Junk dirs are prepended
     * during the walk, so {@code dirs.get(0)} is often {@code _temporary} and must not set {@code k}.
     */
    private static int indexOfFirstShapedDir(List<StoragePath> dirs) {
        for (int i = 0; i < dirs.size(); i++) {
            if (PartitionValueMatcher.folderKey(dirs.get(i).objectName()) != null) {
                return i;
            }
        }
        return 0;
    }

    /** Index of the next {@code key=value} folder after {@code after}, else {@code -1}. */
    private static int indexOfNextShapedDir(List<StoragePath> dirs, int after) {
        for (int i = after + 1; i < dirs.size(); i++) {
            if (PartitionValueMatcher.folderKey(dirs.get(i).objectName()) != null) {
                return i;
            }
        }
        return -1;
    }

    private static List<StorageEntry> listDir(StorageProvider provider, StoragePath dir) throws IOException {
        return listDirUntilSkip(provider, dir, () -> false, Integer.MAX_VALUE, null);
    }

    /**
     * Recursive listing of {@code dir} that stops between pages when {@code skip} is true or
     * {@code cap} listed-eligible objects have been taken. Empty when skipped mid-folder; the caller
     * must not merge an empty skip into the collector. A finite {@code cap} is
     * {@link Collector#remainingListedTripCap()} of the next merge slot: remaining listed budget plus
     * the trip object sequential {@link Collector#addRecursively} observes. Directory placeholders do
     * not count toward {@code cap}.
     */
    private static List<StorageEntry> listDirUntilSkip(
        StorageProvider provider,
        StoragePath dir,
        BooleanSupplier skip,
        int cap,
        @Nullable Collector collector
    ) throws IOException {
        if (cap <= 0 || skip.getAsBoolean()) {
            return List.of();
        }
        List<StorageEntry> entries = new ArrayList<>();
        int listedTaken = 0;
        try (StorageIterator iterator = provider.listObjects(dir, true)) {
            while (true) {
                if (skip.getAsBoolean()) {
                    return List.of();
                }
                if (listedTaken >= cap) {
                    break;
                }
                if (iterator.hasNext() == false) {
                    break;
                }
                StorageEntry entry = iterator.next();
                entries.add(entry);
                if (cap != Integer.MAX_VALUE && collector != null && collector.countsTowardListed(entry)) {
                    listedTaken++;
                }
            }
        }
        return entries;
    }

    /**
     * First {@code limit} objects under {@code dir}, keeping the iterator open when more remain so finish
     * can stream the rest through {@link Collector} without buffering the whole folder.
     */
    private static DirSample listDirSample(StorageProvider provider, StoragePath dir, int limit) throws IOException {
        StorageIterator iterator = provider.listObjects(dir, true);
        List<StorageEntry> prefix = new ArrayList<>(Math.max(limit, 1));
        try {
            while (prefix.size() < limit && iterator.hasNext()) {
                prefix.add(iterator.next());
            }
            if (iterator.hasNext() == false) {
                iterator.close();
                return new DirSample(prefix, null);
            }
            return new DirSample(prefix, iterator);
        } catch (IOException | RuntimeException e) {
            try {
                iterator.close();
            } catch (Exception close) {
                e.addSuppressed(close);
            }
            throw e;
        }
    }

    /**
     * Bounded second-probe listing. {@link #close()} is a no-op when the iterator was already exhausted.
     */
    private static final class DirSample implements AutoCloseable {
        private final List<StorageEntry> prefix;
        @Nullable
        private StorageIterator rest;

        DirSample(List<StorageEntry> prefix, @Nullable StorageIterator rest) {
            this.prefix = prefix;
            this.rest = rest;
        }

        int size() {
            return prefix.size();
        }

        void drainInto(Collector collector) throws IOException {
            try {
                for (StorageEntry entry : prefix) {
                    collector.add(entry);
                    if (collector.truncated()) {
                        return;
                    }
                }
                if (rest == null) {
                    return;
                }
                while (collector.truncated() == false && rest.hasNext()) {
                    collector.add(rest.next());
                }
            } finally {
                close();
            }
        }

        @Override
        public void close() throws IOException {
            if (rest != null) {
                rest.close();
                rest = null;
            }
        }
    }

    /**
     * Parallel recursive {@code listObjects} of remaining finish dirs. Same {@link ThrottledIterator}
     * batching as {@link #listChildrenParallel}: cancellable, fail-closed, in-flight bounded by
     * {@code concurrency}, results merged in directory-slot order into {@code collector}. Unstarted
     * slots skip once the collector is truncated or the batch fails. A failed slot that is still
     * waiting to merge also stops later slots: those results cannot be used. Does not increment the
     * directory-listing ceiling. Does not block the caller.
     */
    private static void listObjectsParallel(
        StorageProvider provider,
        List<StoragePath> dirs,
        Collector collector,
        int concurrency,
        Executor executor,
        BooleanSupplier cancelled,
        ActionListener<Void> listener
    ) {
        int size = dirs.size();
        if (size == 0) {
            listener.onResponse(null);
            return;
        }
        AtomicReference<AtomicReferenceArray<FinishSlot>> liveSlots = new AtomicReference<>(new AtomicReferenceArray<>(size));
        AtomicReference<Exception> failure = new AtomicReference<>();
        AtomicBoolean skipRest = new AtomicBoolean();
        AtomicInteger nextMerge = new AtomicInteger();
        AtomicInteger earliestFailedSlot = new AtomicInteger(Integer.MAX_VALUE);
        Object mergeLock = new Object();
        ThrottledIterator.run(indexIterator(size), (Releasable releasable, Integer i) -> {
            boolean submitted = false;
            try {
                Exception cancelledNow = cancellationFailure(cancelled);
                if (failure.get() != null || skipRest.get() || cancelledNow != null || i > earliestFailedSlot.get()) {
                    if (cancelledNow != null) {
                        recordBatchFailure(failure, cancelledNow);
                        discardFinishSlots(mergeLock, liveSlots);
                    }
                    return;
                }
                Runnable list = () -> {
                    try {
                        Exception cancelledInSlot = cancellationFailure(cancelled);
                        if (failure.get() != null || skipRest.get() || cancelledInSlot != null || i > earliestFailedSlot.get()) {
                            if (cancelledInSlot != null) {
                                recordBatchFailure(failure, cancelledInSlot);
                                discardFinishSlots(mergeLock, liveSlots);
                            }
                            return;
                        }
                        int cap;
                        synchronized (mergeLock) {
                            if (skipRest.get() || failure.get() != null || i > earliestFailedSlot.get()) {
                                return;
                            }
                            cap = collector.remainingListedTripCap();
                        }
                        if (skipRest.get() || failure.get() != null || i > earliestFailedSlot.get()) {
                            return;
                        }
                        List<StorageEntry> entries = listDirUntilSkip(provider, dirs.get(i), () -> {
                            if (skipRest.get() || failure.get() != null || i > earliestFailedSlot.get()) {
                                return true;
                            }
                            Exception cancelledMid = cancellationFailure(cancelled);
                            if (cancelledMid != null) {
                                recordBatchFailure(failure, cancelledMid);
                                skipRest.set(true);
                                return true;
                            }
                            return false;
                        }, cap, collector);
                        Exception cancelledAfter = cancellationFailure(cancelled);
                        if (cancelledAfter != null || failure.get() != null) {
                            if (cancelledAfter != null) {
                                recordBatchFailure(failure, cancelledAfter);
                            }
                            discardFinishSlots(mergeLock, liveSlots);
                            return;
                        }
                        if (skipRest.get() || i > earliestFailedSlot.get()) {
                            return;
                        }
                        synchronized (mergeLock) {
                            storeSlot(liveSlots, i, FinishSlot.ok(entries));
                            mergeReadyFinishSlots(collector, liveSlots, nextMerge, size, skipRest, failure);
                        }
                        cancelledAfter = cancellationFailure(cancelled);
                        if (cancelledAfter != null || failure.get() != null) {
                            if (cancelledAfter != null) {
                                recordBatchFailure(failure, cancelledAfter);
                            }
                            discardFinishSlots(mergeLock, liveSlots);
                        }
                    } catch (Exception e) {
                        synchronized (mergeLock) {
                            if (collector.truncated() || skipRest.get() || i > earliestFailedSlot.get()) {
                                return;
                            }
                            earliestFailedSlot.accumulateAndGet(i, Math::min);
                            storeSlot(liveSlots, i, FinishSlot.fail(e));
                            mergeReadyFinishSlots(collector, liveSlots, nextMerge, size, skipRest, failure);
                        }
                    } finally {
                        releasable.close();
                    }
                };
                executor.execute(list);
                submitted = true;
            } catch (Exception submitEx) {
                recordBatchFailure(failure, submitEx);
                skipRest.set(true);
                discardFinishSlots(mergeLock, liveSlots);
            } finally {
                if (submitted == false) {
                    releasable.close();
                }
            }
        }, Math.max(1, concurrency), () -> {
            Exception cancelledNow = cancellationFailure(cancelled);
            if (cancelledNow != null) {
                discardFinishSlots(mergeLock, liveSlots);
                listener.onFailure(cancelledNow);
                return;
            }
            synchronized (mergeLock) {
                mergeReadyFinishSlots(collector, liveSlots, nextMerge, size, skipRest, failure);
            }
            Exception e = failure.get();
            if (e != null) {
                discardFinishSlots(mergeLock, liveSlots);
                listener.onFailure(e);
                return;
            }
            if (collector.truncated() || nextMerge.get() == size) {
                discardFinishSlots(mergeLock, liveSlots);
                cancelledNow = cancellationFailure(cancelled);
                if (cancelledNow != null) {
                    listener.onFailure(cancelledNow);
                    return;
                }
                listener.onResponse(null);
                return;
            }
            discardFinishSlots(mergeLock, liveSlots);
            listener.onFailure(new IllegalStateException("walk finish ended without a result for every remaining directory"));
        }, executor, e -> {
            if (recordBatchFailure(failure, e) == false) {
                logger.debug("Additional failure during partition-walk finish listObjects (suppressed by first failure)", e);
            }
            skipRest.set(true);
            discardFinishSlots(mergeLock, liveSlots);
        });
    }

    /**
     * One remaining-dir listObjects outcome. Failures stay in slot order: a later-folder error is
     * dropped if an earlier slot truncates first, matching sequential {@link Collector#addRecursively}.
     */
    private static final class FinishSlot {
        final List<StorageEntry> entries;
        final Exception error;

        private FinishSlot(List<StorageEntry> entries, Exception error) {
            this.entries = entries;
            this.error = error;
        }

        static FinishSlot ok(List<StorageEntry> entries) {
            return new FinishSlot(entries == null ? List.of() : entries, null);
        }

        static FinishSlot fail(Exception error) {
            return new FinishSlot(List.of(), error);
        }
    }

    /**
     * Adds consecutive ready finish slots to {@code collector} in directory order. Sets {@code skipRest}
     * when the collector truncates so unstarted siblings do not list. A failed slot fails the walk only
     * if earlier slots have not already truncated. Must not throw: a throw after {@code skipRest} is set
     * leaves {@link ThrottledIterator} waiting for this item's releasable.
     */
    private static void mergeReadyFinishSlots(
        Collector collector,
        AtomicReference<AtomicReferenceArray<FinishSlot>> liveSlots,
        AtomicInteger nextMerge,
        int size,
        AtomicBoolean skipRest,
        AtomicReference<Exception> failure
    ) {
        AtomicReferenceArray<FinishSlot> results = liveSlots.get();
        if (results == null) {
            skipRest.set(true);
            return;
        }
        while (nextMerge.get() < size) {
            int n = nextMerge.get();
            FinishSlot ready = results.get(n);
            if (ready == null) {
                return;
            }
            if (ready.error != null) {
                results.set(n, null);
                nextMerge.incrementAndGet();
                if (collector.truncated() == false) {
                    recordBatchFailure(failure, ready.error);
                    skipRest.set(true);
                    return;
                }
                continue;
            }
            if (collector.truncated() == false) {
                try {
                    for (StorageEntry entry : ready.entries) {
                        collector.add(entry);
                        if (collector.truncated()) {
                            break;
                        }
                    }
                } catch (RuntimeException e) {
                    skipRest.set(true);
                    recordBatchFailure(failure, e);
                    results.set(n, null);
                    nextMerge.incrementAndGet();
                    return;
                }
            }
            results.set(n, null);
            nextMerge.incrementAndGet();
            if (collector.truncated()) {
                skipRest.set(true);
            }
        }
    }

    private static <T> void discardFinishSlots(Object mergeLock, AtomicReference<AtomicReferenceArray<T>> liveSlots) {
        synchronized (mergeLock) {
            discardSlotResults(liveSlots);
        }
    }

    /**
     * Lists {@code dirs} in order on the calling thread. Increments {@code issued} once per started call.
     * {@code null} means a child listing was unsupported or too wide — the walk withdraws.
     */
    private static StorageChildren[] listChildrenSequential(
        StorageProvider provider,
        List<StoragePath> dirs,
        AtomicInteger issued,
        BooleanSupplier cancelled
    ) throws IOException {
        return listChildrenSequential(provider, dirs, issued, cancelled, null);
    }

    private static StorageChildren[] listChildrenSequential(
        StorageProvider provider,
        List<StoragePath> dirs,
        AtomicInteger issued,
        BooleanSupplier cancelled,
        @Nullable Consumer<StorageChildren> consumeListed
    ) throws IOException {
        StorageChildren[] listed = new StorageChildren[dirs.size()];
        for (int i = 0; i < dirs.size(); i++) {
            if (cancelled.getAsBoolean()) {
                throw new TaskCancelledException("listing cancelled");
            }
            issued.incrementAndGet();
            StorageChildren children = provider.listChildren(dirs.get(i), MAX_LISTED_CHILDREN);
            if (cancelled.getAsBoolean()) {
                throw new TaskCancelledException("listing cancelled");
            }
            if (children == null) {
                return null;
            }
            if (consumeListed != null) {
                consumeListed.accept(children);
                listed[i] = SLOT_DONE;
            } else {
                listed[i] = children;
            }
        }
        return listed;
    }

    /**
     * Level-parallel {@code listChildren}: {@link ThrottledIterator} on {@code executor}, results merged in
     * directory-slot order. A failed, cancelled, or {@code null} child fails the level (same as sequential:
     * {@code null} withdraws the walk); unstarted slots are skipped and do not increment {@code issued}.
     * A store failure replaces a sibling withdraw so a retryable 503 is not flattened away. Slot payloads
     * are detached once on cancel or fail, not rescanned per skipped index. The listener fires on an executor
     * thread. Does not block the caller.
     */
    static void listChildrenParallel(
        StorageProvider provider,
        List<StoragePath> dirs,
        int concurrency,
        Executor executor,
        AtomicInteger issued,
        BooleanSupplier cancelled,
        ActionListener<StorageChildren[]> listener
    ) {
        listChildrenParallel(provider, dirs, concurrency, executor, issued, cancelled, null, listener);
    }

    /**
     * @param consumeListed if non-null, each successful listing is consumed immediately and the slot keeps
     *                      only {@link #SLOT_DONE} so peek folder values need not retain full children until
     *                      the batch merges
     */
    private static void listChildrenParallel(
        StorageProvider provider,
        List<StoragePath> dirs,
        int concurrency,
        Executor executor,
        AtomicInteger issued,
        BooleanSupplier cancelled,
        @Nullable Consumer<StorageChildren> consumeListed,
        ActionListener<StorageChildren[]> listener
    ) {
        int size = dirs.size();
        if (size == 0) {
            listener.onResponse(new StorageChildren[0]);
            return;
        }
        if (concurrency <= 1 || executor == EsExecutors.DIRECT_EXECUTOR_SERVICE) {
            StorageChildren[] listed;
            try {
                listed = listChildrenSequential(provider, dirs, issued, cancelled, consumeListed);
            } catch (Exception e) {
                listener.onFailure(e);
                return;
            }
            listener.onResponse(listed);
            return;
        }
        AtomicReference<AtomicReferenceArray<StorageChildren>> liveSlots = new AtomicReference<>(new AtomicReferenceArray<>(size));
        AtomicReference<Exception> failure = new AtomicReference<>();
        ThrottledIterator.run(indexIterator(size), (Releasable releasable, Integer i) -> {
            boolean submitted = false;
            try {
                Exception cancelledNow = cancellationFailure(cancelled);
                if (failure.get() != null || cancelledNow != null) {
                    if (cancelledNow != null) {
                        recordBatchFailure(failure, cancelledNow);
                    }
                    discardSlotResults(liveSlots);
                    return;
                }
                Runnable list = () -> {
                    try {
                        Exception cancelledInSlot = cancellationFailure(cancelled);
                        if (failure.get() == null && cancelledInSlot == null) {
                            issued.incrementAndGet();
                            StorageChildren children = provider.listChildren(dirs.get(i), MAX_LISTED_CHILDREN);
                            Exception cancelledAfter = cancellationFailure(cancelled);
                            if (cancelledAfter != null || failure.get() != null) {
                                // Sync listChildren cannot abort mid-call. Drop this payload and any
                                // already-ordered sibling slots; the batch will not merge them.
                                if (cancelledAfter != null) {
                                    recordBatchFailure(failure, cancelledAfter);
                                }
                                discardSlotResults(liveSlots);
                            } else if (children == null) {
                                // Same as sequential: a null child withdraws the walk. Signal so
                                // unstarted siblings skip; completion maps this to onResponse(null)
                                // unless a sibling store failure wins.
                                recordBatchFailure(failure, new ListChildrenUnsupported());
                                discardSlotResults(liveSlots);
                            } else {
                                if (consumeListed != null) {
                                    consumeListed.accept(children);
                                    children = SLOT_DONE;
                                }
                                storeSlot(liveSlots, i, children);
                                cancelledAfter = cancellationFailure(cancelled);
                                if (cancelledAfter != null || failure.get() != null) {
                                    if (cancelledAfter != null) {
                                        recordBatchFailure(failure, cancelledAfter);
                                    }
                                    discardSlotResults(liveSlots);
                                }
                            }
                        } else {
                            if (cancelledInSlot != null) {
                                recordBatchFailure(failure, cancelledInSlot);
                            }
                            discardSlotResults(liveSlots);
                        }
                    } catch (Exception e) {
                        recordBatchFailure(failure, e);
                        discardSlotResults(liveSlots);
                    } finally {
                        releasable.close();
                    }
                };
                executor.execute(list);
                submitted = true;
            } catch (Exception submitEx) {
                recordBatchFailure(failure, submitEx);
                discardSlotResults(liveSlots);
            } finally {
                if (submitted == false) {
                    releasable.close();
                }
            }
        }, Math.max(1, concurrency), () -> {
            Exception cancelledNow = cancellationFailure(cancelled);
            if (cancelledNow != null) {
                discardSlotResults(liveSlots);
                listener.onFailure(cancelledNow);
                return;
            }
            Exception e = failure.get();
            if (e instanceof ListChildrenUnsupported) {
                discardSlotResults(liveSlots);
                listener.onResponse(null);
                return;
            }
            if (e != null) {
                discardSlotResults(liveSlots);
                listener.onFailure(e);
                return;
            }
            AtomicReferenceArray<StorageChildren> results = liveSlots.get();
            if (results == null) {
                cancelledNow = cancellationFailure(cancelled);
                listener.onFailure(
                    cancelledNow != null ? cancelledNow : new IllegalStateException("walk listing ended without slot results")
                );
                return;
            }
            StorageChildren[] listed = new StorageChildren[size];
            for (int i = 0; i < size; i++) {
                StorageChildren slot = results.get(i);
                if (slot == null) {
                    discardSlotResults(liveSlots);
                    cancelledNow = cancellationFailure(cancelled);
                    listener.onFailure(
                        cancelledNow != null
                            ? cancelledNow
                            : new IllegalStateException("walk listing ended without a result for directory slot [" + i + "]")
                    );
                    return;
                }
                listed[i] = slot;
            }
            discardSlotResults(liveSlots);
            cancelledNow = cancellationFailure(cancelled);
            if (cancelledNow != null) {
                listener.onFailure(cancelledNow);
                return;
            }
            listener.onResponse(listed);
        }, executor, e -> {
            if (recordBatchFailure(failure, e) == false) {
                logger.debug("Additional failure during partition-walk listChildren (suppressed by first failure)", e);
            }
            discardSlotResults(liveSlots);
        });
    }

    /**
     * Evaluates {@code cancelled} without throwing. {@code null} means continue; otherwise the walk must stop
     * and complete the listener with this exception (cancelled, or the check itself failed).
     */
    @Nullable
    private static Exception cancellationFailure(BooleanSupplier cancelled) {
        try {
            return cancelled.getAsBoolean() ? new TaskCancelledException("listing cancelled") : null;
        } catch (Exception e) {
            return e;
        }
    }

    /**
     * First-wins, except a store failure or cancellation replaces a withdraw
     * ({@link ListChildrenUnsupported}) so a retryable 503 is not flattened away.
     */
    private static boolean recordBatchFailure(AtomicReference<Exception> failure, Exception e) {
        while (true) {
            Exception current = failure.get();
            if (current == null) {
                if (failure.compareAndSet(null, e)) {
                    return true;
                }
                continue;
            }
            if (current instanceof ListChildrenUnsupported && (e instanceof ListChildrenUnsupported) == false) {
                if (failure.compareAndSet(current, e)) {
                    return true;
                }
                continue;
            }
            return false;
        }
    }

    private static <T> void storeSlot(AtomicReference<AtomicReferenceArray<T>> liveSlots, int i, T value) {
        AtomicReferenceArray<T> results = liveSlots.get();
        if (results != null) {
            results.set(i, value);
        }
    }

    /** Detach and null the slot array once. Later stores see a null live buffer and drop the payload. */
    private static <T> void discardSlotResults(AtomicReference<AtomicReferenceArray<T>> liveSlots) {
        AtomicReferenceArray<T> results = liveSlots.getAndSet(null);
        if (results == null) {
            return;
        }
        for (int i = 0; i < results.length(); i++) {
            results.set(i, null);
        }
    }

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
     * Mutable walk state shared by the sequential loop and the level-parallel async continuation.
     * One session is one walk; {@link #runAsync} must not re-enter a session that is already running.
     */
    private static final class WalkSession {
        private final StorageProvider provider;
        private final List<PartitionFilterHint> hints;
        private final Map<String, DataType> declaredTypes;
        private final Set<String> keyedGlobKeys;
        private final String[] pinnedGlobLevelKeys;
        private final FolderRangePredicate folderRange;
        private final int maxDirectoryListings;
        private final BooleanSupplier cancelled;
        private final FinishMode finishMode;
        private final Collector collector;
        private final @Nullable WalkLayout templateLayout;
        private final boolean declineWalk;
        private final Set<String> pending = new HashSet<>();
        private final Set<String> seenKeys = new HashSet<>();
        private final Set<String> prunedColumns = new HashSet<>();
        private final Set<String> unhintedSeenKeys = new LinkedHashSet<>();
        private final Set<String> unprunedHintedKeys = new LinkedHashSet<>();
        private final List<StoragePath> prunedDirs = new ArrayList<>();
        private final Map<String, List<String>> seenValues = new LinkedHashMap<>();
        private final @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut;
        private @Nullable WalkDiagnostics.StopReason stopReason;
        private boolean anyLevelHinted;
        /**
         * Set when a bare {@code **} crossed an unhinted identity level. A later prune may finish even when
         * {@link #cheaperToFinish} would flatten, but only while the extra pages are within the listings
         * already issued. A weak prune still flattens.
         */
        private boolean forceFinishPrunedFrontier;
        /**
         * The level that produced {@link #pendingPeeks} already listed files beside those folders.
         * A terminal peek of the pruned sibling would be listing objects, not a deeper partition key.
         */
        private boolean levelHadFiles;
        /**
         * Async walk defers {@link #finishSurvivors()} onto {@link #finishSurvivorsAsync} so remaining
         * folders list through {@link #listObjectsParallel} instead of blocking the callback thread.
         */
        private boolean deferFinish;
        private boolean finishPending;
        private int finishListingsSpent = -1;
        private PlanningMemory probeMemory = PlanningMemory.NONE;
        private boolean allowSecondProbe = true;
        @Nullable
        private AtomicReference<WalkResult> completedOut;
        @Nullable
        private ActionListener<GlobExpander.WalkSurvivors> discoveryListener;
        private int walkLevel;
        private List<StoragePath> dirs;
        /** True after {@code dirs} has been listed; false when {@code dirs} is the next unlisted frontier. */
        private boolean frontierListed;
        /** Issued {@code listChildren} from the walk AND from retroactive peeks into pruned dirs. */
        private final AtomicInteger listings = new AtomicInteger();
        /**
         * Product over walked levels of (shaped children / listed directories). Estimates how many dirs
         * of the current grain sit under the prefix, so finishSurvivors can compare remaining finish pages
         * against a flat listing of the prefix.
         */
        private double estimatedPrefixWidth = 1.0;
        /**
         * Pruned dirs from the last placeholder, candidates for a one-level retroactive peek. A peek fires
         * only when the current level introduces a new partition key (confirming a multi-level layout):
         * peeking into a pruned dir whose direct children are files (single-level layout) would pollute
         * enumeration tracking without adding any partition-key information. TEMPLATE identity levels
         * between placeholders advance these dirs one folder deeper so {@code {year}/data/{month}} peeks
         * month folders under a pruned year, not {@code data} itself as a month value.
         */
        private List<StoragePath> pendingPeeks = List.of();

        WalkSession(
            StorageProvider provider,
            StoragePath prefix,
            GlobMatcher matcher,
            ExclusionConfig.NameFilter nameFilter,
            List<PartitionFilterHint> hints,
            int maxDiscoveredFiles,
            String glob,
            @Nullable FolderRangePredicate folderRange,
            @Nullable Predicate<StorageEntry> fileKeep,
            int maxListedObjects,
            int maxDirectoryListings,
            BooleanSupplier cancelled,
            @Nullable String pathTemplate,
            Map<String, DataType> declaredTypes,
            int maxFiles,
            @Nullable AtomicReference<WalkDiagnostics> diagnosticsOut
        ) {
            this.provider = provider;
            this.hints = hints;
            this.declaredTypes = declaredTypes;
            this.folderRange = folderRange;
            this.maxDirectoryListings = maxDirectoryListings;
            this.cancelled = cancelled;
            this.finishMode = FINISH_MODE.get();
            this.diagnosticsOut = diagnosticsOut;
            WalkLayout layout = pathTemplate == null ? null : TemplatePartitionDetector.walkLayout(prefix, glob, pathTemplate);
            this.collector = new Collector(
                prefix.toString(),
                matcher,
                nameFilter,
                maxDiscoveredFiles,
                fileKeep,
                maxListedObjects,
                folderRange,
                layout,
                maxFiles,
                this::publishSnapshot
            );
            this.declineWalk = pathTemplate != null && layout == null;
            this.templateLayout = layout;
            this.keyedGlobKeys = layout != null ? layout.placeholderKeys() : keyedGlobKeys(glob);
            this.pinnedGlobLevelKeys = layout != null ? new String[0] : pinnedGlobLevelKeys(glob);
            for (PartitionFilterHint hint : hints) {
                pending.add(hint.columnName());
            }
            if (folderRange != null) {
                pending.addAll(folderRange.bindKeys());
            }
            if (layout != null) {
                for (Map.Entry<String, String> binding : layout.prefixBindings().entrySet()) {
                    seenKeys.add(binding.getKey());
                    pending.remove(binding.getKey());
                }
            } else {
                // A key prunes only at its outermost occurrence: HivePartitionDetector binds the FIRST key=value
                // segment of a path. The prefix's own segments count — under data/year=2024/ every file's year IS
                // 2024, so a deeper year=X folder is just a name and pruning it against a year hint would drop
                // matching rows.
                for (String segment : prefix.path().split("/")) {
                    String prefixKey = PartitionValueMatcher.folderKey(segment);
                    if (prefixKey != null) {
                        seenKeys.add(prefixKey);
                        pending.remove(prefixKey);
                    }
                }
            }
            this.dirs = List.of(prefix);
            this.frontierListed = false;
            publish(null);
        }

        @Nullable
        WalkResult runSequential() throws IOException {
            if (declineWalk) {
                return withdraw(WalkDiagnostics.StopReason.DECLINED_LAYOUT);
            }
            while (dirs.isEmpty() == false) {
                if (cancelled.getAsBoolean()) {
                    throw new TaskCancelledException("listing cancelled");
                }
                if (shouldList() == false) {
                    return afterListingsStop();
                }
                StorageChildren[] listed = listChildrenSequential(provider, dirs, listings, cancelled);
                // listings already includes this batch, even when listChildren returns null.
                frontierListed = true;
                if (listed == null) {
                    return withdraw(WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED);
                }
                ClassifiedLevel level = classifyListed(listed);
                WalkDiagnostics.StopReason peekFail = applyPeeksIfNeeded(level);
                if (peekFail != null) {
                    return withdraw(peekFail);
                }
                WalkResult done = applyClassified(level);
                if (done != null || level.continueWalk == false) {
                    return done;
                }
            }
            return finished();
        }

        void runAsync(int concurrency, Executor executor, ActionListener<WalkResult> listener) {
            if (declineWalk) {
                withdrawAsync(listener, WalkDiagnostics.StopReason.DECLINED_LAYOUT);
                return;
            }
            deferFinish = true;
            advanceAsync(concurrency, executor, listener);
        }

        @Nullable
        GlobExpander.WalkSurvivors runDiscoverSequential(
            PlanningMemory probeMemory,
            boolean allowSecondProbe,
            @Nullable AtomicReference<WalkResult> completedOut
        ) throws IOException {
            this.deferFinish = true;
            this.probeMemory = probeMemory;
            this.allowSecondProbe = allowSecondProbe;
            this.completedOut = completedOut;
            WalkResult done = runSequential();
            if (finishPending == false) {
                if (completedOut != null) {
                    completedOut.set(done);
                }
                return null;
            }
            return buildSurvivorDiscovery(finishListingsSpent >= 0 ? finishListingsSpent : listings.get());
        }

        void runDiscoverAsync(
            int concurrency,
            Executor executor,
            PlanningMemory probeMemory,
            boolean allowSecondProbe,
            @Nullable AtomicReference<WalkResult> completedOut,
            ActionListener<GlobExpander.WalkSurvivors> listener
        ) {
            this.completedOut = completedOut;
            if (declineWalk) {
                publish(WalkDiagnostics.StopReason.DECLINED_LAYOUT);
                listener.onResponse(null);
                return;
            }
            this.deferFinish = true;
            this.probeMemory = probeMemory;
            this.allowSecondProbe = allowSecondProbe;
            this.discoveryListener = listener;
            advanceAsync(concurrency, executor, new ActionListener<>() {
                @Override
                public void onResponse(WalkResult done) {
                    if (completedOut != null) {
                        completedOut.set(done);
                    }
                    listener.onResponse(null);
                }

                @Override
                public void onFailure(Exception e) {
                    listener.onFailure(e);
                }
            });
        }

        @Nullable
        private GlobExpander.WalkSurvivors buildSurvivorDiscovery(int listingsSpent) throws IOException {
            if (collector.truncated() || collector.matched.isEmpty() == false || collector.fileKeepStash != null) {
                return null;
            }
            if (prunedColumns.isEmpty()) {
                afterFinishDecision(null);
                return null;
            }
            if (finishMode == FinishMode.ALWAYS_FLAT) {
                publish(WalkDiagnostics.StopReason.ALWAYS_FLAT);
                return GlobExpander.WalkSurvivors.flatten();
            }
            if (dirs.isEmpty()) {
                publish(WalkDiagnostics.StopReason.FINISHED);
                if (completedOut != null) {
                    completedOut.set(collector.result(prunedColumns, inferColumnTypes(seenValues, declaredTypes), prunedDirs));
                }
                return null;
            }
            if (dirs.size() == 1) {
                publish(WalkDiagnostics.StopReason.FINISHED);
                return new GlobExpander.WalkSurvivors(
                    List.copyOf(dirs),
                    Set.copyOf(prunedColumns),
                    inferColumnTypes(seenValues, declaredTypes),
                    List.copyOf(prunedDirs),
                    -1,
                    null,
                    null,
                    -1,
                    null,
                    null,
                    collector.listed,
                    templateLayout,
                    false
                );
            }
            boolean templateFrontier = templateLayout != null;
            // Measure the first shaped dir so junk dirs like _temporary in slot 0 cannot understate k
            // and trigger flattening. For sequential LIMIT (allowSecondProbe == false), defer the cost
            // probe when slot 0 is non-shaped so we never LIST a later survivor before demand reaches it.
            int measure = templateFrontier ? 0 : indexOfFirstShapedDir(dirs);
            if (allowSecondProbe == false && measure != 0) {
                publish(WalkDiagnostics.StopReason.FINISHED);
                return new GlobExpander.WalkSurvivors(
                    List.copyOf(dirs),
                    Set.copyOf(prunedColumns),
                    inferColumnTypes(seenValues, declaredTypes),
                    List.copyOf(prunedDirs),
                    -1,
                    null,
                    null,
                    -1,
                    null,
                    null,
                    collector.listed,
                    templateLayout,
                    false
                );
            }
            rethrowIfCancelled(cancelled);
            Releasable firstRes = null;
            Releasable secondRes = null;
            boolean firstHandedOff = false;
            boolean secondHandedOff = false;
            try {
                StorageProvider.ListingPage firstPage = provider.listObjectsPage(dirs.get(measure), "", true, null);
                if (firstPage == null) {
                    publish(WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED);
                    return null;
                }
                firstRes = reserveProbePage(firstPage);
                rethrowIfCancelled(cancelled);
                long k = firstPage.nextToken() != null ? Math.max(firstPage.entries().size(), LIST_PAGE_SIZE) : firstPage.entries().size();
                int second = -1;
                StorageProvider.ListingPage secondPage = null;
                // Keep the MIN_FINISH_SAMPLE floor unless a second probe explicitly shows the next dir is
                // also sparse; non-reducing LIMIT skips that probe, so flooring avoids flattening a wide
                // prefix off a single tiny first survivor.
                boolean floorPrefix = true;
                if (allowSecondProbe
                    && shouldProbeSecondDir(dirs.size(), k, estimatedPrefixWidth, finishMode, firstPage.nextToken() == null)) {
                    floorPrefix = false;
                    second = secondProbeDirIndex(dirs, measure, templateFrontier);
                    if (second >= 0) {
                        secondPage = provider.listObjectsPage(dirs.get(second), "", true, null);
                        if (secondPage == null) {
                            publish(WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED);
                            return null;
                        }
                        secondRes = reserveProbePage(secondPage);
                        rethrowIfCancelled(cancelled);
                        floorPrefix = secondPage.nextToken() != null || secondPage.entries().size() >= MIN_FINISH_SAMPLE;
                    }
                }
                double pageGap = computePageGap(dirs.size(), k, estimatedPrefixWidth, finishMode, floorPrefix);
                if (shouldFlatten(pageGap, forceFinishPrunedFrontier, listingsSpent)) {
                    publish(WalkDiagnostics.StopReason.CHEAPER_TO_FINISH);
                    return GlobExpander.WalkSurvivors.flatten();
                }
                publish(WalkDiagnostics.StopReason.FINISHED);
                // When allowSecondProbe == false and measure != 0, release the non-slot-0 probe page
                // immediately instead of retaining it until the coordinator reaches that slot.
                boolean reuseFirstPage = allowSecondProbe || measure == 0;
                GlobExpander.WalkSurvivors result = new GlobExpander.WalkSurvivors(
                    List.copyOf(dirs),
                    Set.copyOf(prunedColumns),
                    inferColumnTypes(seenValues, declaredTypes),
                    List.copyOf(prunedDirs),
                    reuseFirstPage ? measure : -1,
                    reuseFirstPage ? firstPage : null,
                    reuseFirstPage ? firstRes : null,
                    second,
                    secondPage,
                    secondRes,
                    collector.listed,
                    templateLayout,
                    false
                );
                firstHandedOff = reuseFirstPage;
                secondHandedOff = true;
                return result;
            } finally {
                if (firstHandedOff == false) {
                    Releasables.close(firstRes);
                }
                if (secondHandedOff == false) {
                    Releasables.close(secondRes);
                }
            }
        }

        @Nullable
        private Releasable reserveProbePage(StorageProvider.ListingPage page) {
            int count = page.entries().size();
            if (count == 0) {
                return null;
            }
            return probeMemory.reservePage((long) count * FileList.LISTING_BYTES_PER_ENTRY);
        }

        private static void rethrowIfCancelled(BooleanSupplier cancelled) throws IOException {
            Exception cancelledNow = cancellationFailure(cancelled);
            if (cancelledNow == null) {
                return;
            }
            if (cancelledNow instanceof IOException io) {
                throw io;
            }
            if (cancelledNow instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new RuntimeException(cancelledNow);
        }

        private void finishDiscoveryAsync(ActionListener<GlobExpander.WalkSurvivors> listener, int listingsSpent) {
            finishPending = false;
            ActionListener.completeWith(listener, () -> buildSurvivorDiscovery(listingsSpent));
        }

        private void setDirs(List<StoragePath> next) {
            this.dirs = next;
            this.frontierListed = false;
        }

        private WalkResult withdraw(WalkDiagnostics.StopReason reason) {
            publish(reason);
            return null;
        }

        private void withdrawAsync(ActionListener<WalkResult> listener, WalkDiagnostics.StopReason reason) {
            publish(reason);
            listener.onResponse(null);
        }

        private WalkResult finished() {
            publish(WalkDiagnostics.StopReason.FINISHED);
            return collector.result(prunedColumns, inferColumnTypes(seenValues, declaredTypes), prunedDirs);
        }

        private void publish(@Nullable WalkDiagnostics.StopReason reason) {
            if (reason != null) {
                this.stopReason = reason;
            }
            publishSnapshot();
        }

        /**
         * Writes the current walk state to {@code diagnosticsOut} and returns it. The collector
         * calls this at a listing cap so a bounded fallback still sees the cap-time snapshot.
         */
        private WalkDiagnostics publishSnapshot() {
            WalkDiagnostics snap = snapshot();
            if (diagnosticsOut != null) {
                diagnosticsOut.set(snap);
            }
            return snap;
        }

        private WalkDiagnostics snapshot() {
            // listings + dirs.size() is the next-batch budget check, valid only while dirs is still
            // unlisted and pending still needs another walk step. After a batch is listed, dirs still
            // names that batch until applyClassified replaces it, so the same sum would double-count.
            // An empty pending set means the walk would not issue that next batch even with more budget.
            boolean nextBatchExceeds = pending.isEmpty() == false
                && frontierListed == false
                && listings.get() + dirs.size() > maxDirectoryListings;
            boolean atCeiling = listings.get() >= maxDirectoryListings
                || stopReason == WalkDiagnostics.StopReason.CEILING
                || stopReason == WalkDiagnostics.StopReason.PEEK_BUDGET
                || nextBatchExceeds;
            return new WalkDiagnostics(
                stopReason,
                listings.get(),
                maxDirectoryListings,
                atCeiling,
                walkLevel,
                frontierKey(),
                sortedCopy(pending),
                List.copyOf(unhintedSeenKeys),
                List.copyOf(unprunedHintedKeys),
                sortedCopy(prunedColumns)
            );
        }

        @Nullable
        private String frontierKey() {
            if (templateLayout != null && walkLevel < templateLayout.depth()) {
                WalkLayout.Level role = templateLayout.level(walkLevel);
                return role.isPlaceholder() ? String.join(",", role.names()) : role.literal();
            }
            if (dirs.isEmpty() == false) {
                String key = PartitionValueMatcher.folderKey(dirs.get(0).objectName());
                if (key != null) {
                    return key;
                }
            }
            String lastUnhinted = null;
            for (String key : unhintedSeenKeys) {
                lastUnhinted = key;
            }
            return lastUnhinted;
        }

        private static List<String> sortedCopy(Set<String> keys) {
            if (keys.isEmpty()) {
                return List.of();
            }
            List<String> list = new ArrayList<>(keys);
            Collections.sort(list);
            return List.copyOf(list);
        }

        private void advanceAsync(int concurrency, Executor executor, ActionListener<WalkResult> listener) {
            Exception cancelledNow = cancellationFailure(cancelled);
            if (cancelledNow != null) {
                listener.onFailure(cancelledNow);
                return;
            }
            if (shouldList()) {
                listChildrenParallel(provider, dirs, concurrency, executor, listings, cancelled, new ActionListener<>() {
                    @Override
                    public void onResponse(StorageChildren[] listed) {
                        // listings already includes this batch, even when listChildren returns null.
                        frontierListed = true;
                        if (listed == null) {
                            withdrawAsync(listener, WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED);
                            return;
                        }
                        ClassifiedLevel level;
                        try {
                            level = classifyListed(listed);
                        } catch (Exception e) {
                            listener.onFailure(e);
                            return;
                        }
                        applyPeeksIfNeededAsync(level, concurrency, executor, new ActionListener<>() {
                            @Override
                            public void onResponse(WalkDiagnostics.StopReason peekFail) {
                                Exception cancelledNow = cancellationFailure(cancelled);
                                if (cancelledNow != null) {
                                    listener.onFailure(cancelledNow);
                                    return;
                                }
                                if (peekFail != null) {
                                    withdrawAsync(listener, peekFail);
                                    return;
                                }
                                WalkResult done;
                                boolean continueWalk;
                                try {
                                    done = applyClassified(level);
                                    continueWalk = done == null && level.continueWalk;
                                } catch (Exception e) {
                                    listener.onFailure(e);
                                    return;
                                }
                                if (continueWalk) {
                                    advanceAsync(concurrency, executor, listener);
                                    return;
                                }
                                if (finishPending) {
                                    if (discoveryListener != null) {
                                        finishDiscoveryAsync(
                                            discoveryListener,
                                            finishListingsSpent >= 0 ? finishListingsSpent : listings.get()
                                        );
                                        return;
                                    }
                                    finishSurvivorsAsync(concurrency, executor, listener);
                                    return;
                                }
                                listener.onResponse(done);
                            }

                            @Override
                            public void onFailure(Exception e) {
                                listener.onFailure(e);
                            }
                        });
                    }

                    @Override
                    public void onFailure(Exception e) {
                        listener.onFailure(e);
                    }
                });
                return;
            }
            afterListingsStopAsync(concurrency, executor, listener);
        }

        /**
         * Retroactive peek: a new partition key at this level confirms a multi-level layout, so it is now
         * safe to list the direct children of dirs pruned at the previous level. Any {@code key=value} dirs
         * found contribute shadow values to {@code seenValues}, letting the caller detect whether a pruned
         * subtree was the sole source of a type-widening value for a non-pruned column. Sequential walk
         * lists peeks in order; {@link #applyPeeksIfNeededAsync} uses the same budget slice on
         * {@link #listChildrenParallel} so issued counts still match when the ceiling cuts a peek batch.
         */
        @Nullable
        private WalkDiagnostics.StopReason applyPeeksIfNeeded(ClassifiedLevel level) throws IOException {
            if (level.newKeyLevel && pendingPeeks.isEmpty() == false) {
                if (canSkipDeclaredPeeks(level)) {
                    pendingPeeks = List.of();
                    return null;
                }
                List<StoragePath> toPeek = peeksToIssue(pendingPeeks, listings.get(), maxDirectoryListings);
                boolean truncated = toPeek == null || toPeek.size() < pendingPeeks.size();
                if (truncated && peekKeysTyped(level)) {
                    pendingPeeks = List.of();
                    return null;
                }
                WalkDiagnostics.StopReason fail = processPendingPeeks(
                    provider,
                    pendingPeeks,
                    seenValues,
                    listings,
                    maxDirectoryListings,
                    cancelled,
                    templateLayout,
                    walkLevel,
                    MAX_LISTED_CHILDREN
                );
                if (fail != null) {
                    return fail;
                }
                pendingPeeks = List.of();
            }
            return null;
        }

        /**
         * Survivors at this new-key level bound the key. Pruned siblings at this listing are not a
         * proof: skipping peeks then would drop type-widening spellings that live only under a pruned
         * parent. Empty {@link ClassifiedLevel#survivorKeys} is untyped — fail closed.
         */
        private boolean peekKeysTyped(ClassifiedLevel level) {
            if (level.levelKeys.isEmpty()) {
                return false;
            }
            for (String key : level.levelKeys) {
                if (level.survivorKeys.contains(key) == false) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Whether the current new-key level's partition keys are statically proven by the glob or template
         * and every key observed at this level is declared in {@code declaredTypes}. In Hive mode, the
         * entire glob must be free of {@code **}, {@code {}}, and {@code &#125;}, every directory segment
         * must pin a key (no unpinned wildcard directory segments), and every directory segment from
         * {@code walkLevel} through the final directory segment must be present in {@code declaredTypes}
         * so neither earlier unpinned segments nor deeper subtrees can hide undeclared keys or
         * type-widening spellings.
         */
        private boolean canSkipDeclaredPeeks(ClassifiedLevel level) {
            if (declaredTypes.isEmpty()) {
                return false;
            }
            if (templateLayout != null) {
                if (walkLevel >= templateLayout.depth()) {
                    return false;
                }
                WalkLayout.Level role = templateLayout.level(walkLevel);
                return role.isPlaceholder() && declaredTypes.keySet().containsAll(role.names());
            }
            if (walkLevel >= pinnedGlobLevelKeys.length || level.levelKeys.isEmpty()) {
                return false;
            }
            for (int d = walkLevel; d < pinnedGlobLevelKeys.length; d++) {
                if (declaredTypes.containsKey(pinnedGlobLevelKeys[d]) == false) {
                    return false;
                }
            }
            for (String key : level.levelKeys) {
                if (declaredTypes.containsKey(key) == false) {
                    return false;
                }
            }
            return true;
        }

        private static String[] pinnedGlobLevelKeys(String glob) {
            if (glob == null || glob.isEmpty() || glob.contains("**") || glob.indexOf('{') >= 0 || glob.indexOf('}') >= 0) {
                return new String[0];
            }
            String[] segments = glob.split("/", -1);
            int dirSegmentCount = segments.length - 1;
            if (dirSegmentCount <= 0) {
                return new String[0];
            }
            String[] keys = new String[dirSegmentCount];
            for (int i = 0; i < dirSegmentCount; i++) {
                String seg = segments[i];
                int eq = seg.indexOf('=');
                if (eq <= 0 || hasNoGlobMetaBefore(seg, eq) == false) {
                    return new String[0];
                }
                String key = PartitionValueMatcher.folderKey(seg);
                if (key == null) {
                    return new String[0];
                }
                keys[i] = key;
            }
            return keys;
        }

        private static boolean hasNoGlobMetaBefore(String segment, int end) {
            for (int i = 0; i < end; i++) {
                char c = segment.charAt(i);
                if (c == '*' || c == '?' || c == '[' || c == ']' || c == '{' || c == '}' || c == '\\') {
                    return false;
                }
            }
            return true;
        }

        /**
         * Async counterpart of {@link #applyPeeksIfNeeded}. Completes {@code listener} on every path:
         * {@code null} when peeks finished or were not needed, otherwise the stop reason to fail closed.
         * Does not block; peek LIST calls go through {@link #listChildrenParallel}.
         */
        private void applyPeeksIfNeededAsync(
            ClassifiedLevel level,
            int concurrency,
            Executor executor,
            ActionListener<WalkDiagnostics.StopReason> listener
        ) {
            if (level.newKeyLevel == false || pendingPeeks.isEmpty()) {
                listener.onResponse(null);
                return;
            }
            if (canSkipDeclaredPeeks(level)) {
                pendingPeeks = List.of();
                listener.onResponse(null);
                return;
            }
            Exception cancelledNow = cancellationFailure(cancelled);
            if (cancelledNow != null) {
                listener.onFailure(cancelledNow);
                return;
            }
            List<StoragePath> toPeek = peeksToIssue(pendingPeeks, listings.get(), maxDirectoryListings);
            boolean truncated = toPeek == null || toPeek.size() < pendingPeeks.size();
            if (truncated && peekKeysTyped(level)) {
                pendingPeeks = List.of();
                listener.onResponse(null);
                return;
            }
            if (toPeek == null) {
                listener.onResponse(WalkDiagnostics.StopReason.PEEK_BUDGET);
                return;
            }
            listChildrenParallel(provider, toPeek, concurrency, executor, listings, cancelled, children -> {
                synchronized (seenValues) {
                    applyPeekChildren(children, seenValues, templateLayout, walkLevel);
                }
            }, new ActionListener<>() {
                @Override
                public void onResponse(StorageChildren[] listed) {
                    Exception cancelledNow = cancellationFailure(cancelled);
                    if (cancelledNow != null) {
                        listener.onFailure(cancelledNow);
                        return;
                    }
                    if (listed == null) {
                        listener.onResponse(WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED);
                        return;
                    }
                    if (truncated) {
                        listener.onResponse(WalkDiagnostics.StopReason.PEEK_BUDGET);
                        return;
                    }
                    pendingPeeks = List.of();
                    listener.onResponse(null);
                }

                @Override
                public void onFailure(Exception e) {
                    listener.onFailure(e);
                }
            });
        }

        /** True when a later glob-directory slot is a TEMPLATE placeholder that still needs a peek. */
        private boolean laterPlaceholder() {
            for (int i = walkLevel + 1; i < templateLayout.depth(); i++) {
                if (templateLayout.level(i).isPlaceholder()) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Walks each pending peek one identity folder deeper. Without this, a later placeholder would
         * list the identity folder itself as if it were a partition value. Budget miss or a directory
         * too wide to buffer fails closed (same as {@link #applyPeeksIfNeeded}). Stray siblings inside
         * a pruned subtree are skipped — that layout is already untrusted for walking. Callers skip this
         * when {@link #laterPlaceholder()} is false so a trailing literal does not list unused peeks.
         */
        @Nullable
        private WalkDiagnostics.StopReason advancePendingPeeks(WalkLayout.Level role) throws IOException {
            if (pendingPeeks.isEmpty()) {
                return null;
            }
            List<StoragePath> next = new ArrayList<>(pendingPeeks.size());
            for (StoragePath pruned : pendingPeeks) {
                if (cancelled.getAsBoolean()) {
                    throw new TaskCancelledException("listing cancelled");
                }
                int issued = listings.get();
                if (issued >= maxDirectoryListings) {
                    return WalkDiagnostics.StopReason.PEEK_BUDGET;
                }
                listings.set(issued + 1);
                StorageChildren children = provider.listChildren(pruned, MAX_LISTED_CHILDREN);
                if (children == null) {
                    return WalkDiagnostics.StopReason.LIST_CHILDREN_UNSUPPORTED;
                }
                for (StoragePath sub : children.directories()) {
                    if (role.isLiteral()) {
                        if (role.literal().equals(sub.objectName())) {
                            next.add(sub);
                        }
                    } else if (role.matchesGlobPrefix(sub.objectName())) {
                        next.add(sub);
                    }
                }
            }
            pendingPeeks = next;
            return null;
        }

        private WalkResult finishSurvivors() throws IOException {
            return finishSurvivors(listings.get());
        }

        private WalkResult finishSurvivors(int listingsSpent) throws IOException {
            if (deferFinish) {
                finishPending = true;
                finishListingsSpent = listingsSpent;
                return null;
            }
            return afterFinishDecision(
                PartitionPruningWalk.finishSurvivors(
                    collector,
                    provider,
                    dirs,
                    prunedColumns,
                    inferColumnTypes(seenValues, declaredTypes),
                    estimatedPrefixWidth,
                    prunedDirs,
                    finishMode,
                    templateLayout != null,
                    forceFinishPrunedFrontier,
                    listingsSpent
                )
            );
        }

        private void finishSurvivorsAsync(int concurrency, Executor executor, ActionListener<WalkResult> listener) {
            finishSurvivorsAsync(concurrency, executor, listener, listings.get());
        }

        private void finishSurvivorsAsync(int concurrency, Executor executor, ActionListener<WalkResult> listener, int listingsSpent) {
            finishPending = false;
            PartitionPruningWalk.finishSurvivorsAsync(
                collector,
                provider,
                dirs,
                prunedColumns,
                inferColumnTypes(seenValues, declaredTypes),
                estimatedPrefixWidth,
                prunedDirs,
                finishMode,
                templateLayout != null,
                forceFinishPrunedFrontier,
                listingsSpent,
                concurrency,
                executor,
                cancelled,
                new ActionListener<>() {
                    @Override
                    public void onResponse(WalkResult result) {
                        listener.onResponse(afterFinishDecision(result));
                    }

                    @Override
                    public void onFailure(Exception e) {
                        listener.onFailure(e);
                    }
                }
            );
        }

        private WalkResult afterFinishDecision(WalkResult result) {
            if (result != null) {
                publish(WalkDiagnostics.StopReason.FINISHED);
                return result;
            }
            if (prunedColumns.isEmpty()) {
                boolean nextBatchExceeds = pending.isEmpty() == false
                    && frontierListed == false
                    && listings.get() + dirs.size() > maxDirectoryListings;
                return withdraw(
                    listings.get() >= maxDirectoryListings || nextBatchExceeds
                        ? WalkDiagnostics.StopReason.CEILING
                        : WalkDiagnostics.StopReason.NOTHING_PRUNED
                );
            }
            if (finishMode == FinishMode.ALWAYS_FLAT) {
                return withdraw(WalkDiagnostics.StopReason.ALWAYS_FLAT);
            }
            return withdraw(WalkDiagnostics.StopReason.CHEAPER_TO_FINISH);
        }

        private void afterListingsStopAsync(int concurrency, Executor executor, ActionListener<WalkResult> listener) {
            listener = ActionListener.notifyOnce(listener);
            if (concurrency <= 1 || executor == EsExecutors.DIRECT_EXECUTOR_SERVICE) {
                // Sequential finish on this thread so a throwing onResponse surfaces, matching
                // ActionListener.completeWith used before remaining dirs were fanned out.
                boolean previous = deferFinish;
                deferFinish = false;
                try {
                    ActionListener.completeWith(listener, this::afterListingsStop);
                } finally {
                    deferFinish = previous;
                }
                return;
            }
            try {
                WalkResult truncated = resultIfTruncated();
                if (truncated != null) {
                    listener.onResponse(truncated);
                    return;
                }
                if (dirs.isEmpty()) {
                    listener.onResponse(finished());
                    return;
                }
                int listingsSpent = listings.get();
                peekLonePrunedDir();
                if (pending.isEmpty() || listingsSpent + dirs.size() > maxDirectoryListings || anyLevelHinted) {
                    if (discoveryListener != null) {
                        finishDiscoveryAsync(discoveryListener, listingsSpent);
                        return;
                    }
                    finishSurvivorsAsync(concurrency, executor, listener, listingsSpent);
                    return;
                }
                withdrawAsync(listener, WalkDiagnostics.StopReason.UNHINTED_LEVEL);
            } catch (Exception e) {
                listener.onFailure(e);
            }
        }

        /**
         * Remaining pending can be a data-column hint ({@code WHERE partition AND srcaddr=…}). Hive
         * keeps listing because a deeper {@code key=value} might still appear; a TEMPLATE layout has
         * no further glob-directory slots, so another list would be past {@link WalkLayout#depth()}.
         * Stop before that list.
         */
        private boolean shouldList() {
            if (dirs.isEmpty() || pending.isEmpty() || listings.get() + dirs.size() > maxDirectoryListings) {
                return false;
            }
            return templateLayout == null || walkLevel < templateLayout.depth();
        }

        @Nullable
        private WalkResult afterListingsStop() throws IOException {
            WalkResult truncated = resultIfTruncated();
            if (truncated != null) {
                return truncated;
            }
            if (dirs.isEmpty()) {
                return finished();
            }
            // Snapshot before the type peek so that one LIST does not flip a weak prune into a finish.
            int listingsSpent = listings.get();
            peekLonePrunedDir();
            if (pending.isEmpty() || listingsSpent + dirs.size() > maxDirectoryListings) {
                return finishSurvivors(listingsSpent);
            }
            return anyLevelHinted ? finishSurvivors(listingsSpent) : withdraw(WalkDiagnostics.StopReason.UNHINTED_LEVEL);
        }

        /**
         * No hint remains, so the next key level never runs. One pruned directory is peeked for a
         * type-widening child ({@code month=abc} under the dropped year). A wider prune is not peeked: its
         * types stay unverified, as under a keyed glob. The peek reads one LIST page (a limit below
         * {@link #LIST_PAGE_SIZE}, which providers check per page). Past that, or past the listing budget, its types
         * stay unverified (survivors alone may type a column narrower than a flat listing) and the walk does not
         * withdraw: that folder is already outside the listing, and a leaf day of flow logs must not flat-list the
         * prefix. A level that
         * already held files is not peeked — its pruned sibling is objects, not a deeper key, and a layout
         * bug only inside a pruned folder stays unverifiable.
         */
        private void peekLonePrunedDir() throws IOException {
            if (forceFinishPrunedFrontier == false || pendingPeeks.size() != 1 || levelHadFiles) {
                return;
            }
            processPendingPeeks(
                provider,
                pendingPeeks,
                seenValues,
                listings,
                maxDirectoryListings,
                cancelled,
                templateLayout,
                walkLevel,
                LIST_PAGE_SIZE - 1
            );
            pendingPeeks = List.of();
        }

        @Nullable
        private WalkResult resultIfTruncated() {
            if (collector.truncated() == false) {
                return null;
            }
            publishSnapshot();
            return collector.result(prunedColumns, inferColumnTypes(seenValues, declaredTypes), prunedDirs);
        }

        @Nullable
        private WalkResult addLevelFiles(List<StorageEntry> files) {
            // Stop at the cap. Do not drain the rest of this already-fetched page past max_listed_objects.
            for (StorageEntry file : files) {
                collector.add(file);
                WalkResult truncated = resultIfTruncated();
                if (truncated != null) {
                    return truncated;
                }
            }
            return null;
        }

        /**
         * Interprets already-listed children of {@link #dirs}. No further I/O. Direct files at this
         * folder level are deferred until {@link #applyClassified} so a finish-survivors recursive
         * listing of the same parent does not double-count them. A glob-matching file at a folder
         * level breaks Hive detection; the caller's validation then rejects the walk. Unshaped dirs
        * (junk, nested root) are descended untouched. An empty directory name (S3 {@code foo//})
        * returns {@link ClassifiedLevel#withdrawn} so the walk withdraws rather than binding the next folder.
        */
        private ClassifiedLevel classifyListed(StorageChildren[] listed) {
            record ShapedBinding(int dirIdx, String value) {}
            int listedDirs = dirs.size();
            List<StoragePath> shapedDirs = new ArrayList<>();
            Map<String, List<ShapedBinding>> byKey = new LinkedHashMap<>();
            List<List<String>> dirKeys = new ArrayList<>();
            List<StoragePath> next = new ArrayList<>();
            List<StorageEntry> levelFiles = new ArrayList<>();
            boolean withdraw = false;
            boolean identityLevel = false;
            if (templateLayout != null) {
                WalkLayout.Level role = templateLayout.level(walkLevel);
                identityLevel = role.isPlaceholder() == false;
                for (StorageChildren children : listed) {
                    for (StorageEntry file : children.files()) {
                        levelFiles.add(file);
                    }
                    for (StoragePath sub : children.directories()) {
                        String name = sub.objectName();
                        if (name == null || name.isEmpty()) {
                            // Empty path segment (S3 common prefix foo//). Binding the next folder
                            // would prune a glob match. Withdraw.
                            return ClassifiedLevel.withdrawn(listedDirs, levelFiles);
                        }
                        if (role.isPlaceholder()) {
                            if (role.matchesGlobPrefix(name) == false) {
                                continue;
                            }
                            List<Map.Entry<String, String>> extracted = role.extractValues(name);
                            if (extracted == null) {
                                // Composite mismatch (e.g. dt=bad or _temporary under *): keep in next so
                                // files inside still reach detection and null-bind safely.
                                next.add(sub);
                                continue;
                            }
                            int dirIdx = shapedDirs.size();
                            shapedDirs.add(sub);
                            for (Map.Entry<String, String> entry : extracted) {
                                byKey.computeIfAbsent(entry.getKey(), k -> new ArrayList<>())
                                    .add(new ShapedBinding(dirIdx, entry.getValue()));
                            }
                            dirKeys.add(role.names());
                        } else if (role.isLiteral()) {
                            if (role.literal().equals(name)) {
                                next.add(sub);
                            } else if (role.globSpelled() == false) {
                                withdraw = true;
                            }
                        } else {
                            next.add(sub);
                        }
                    }
                }
                if (withdraw) {
                    return ClassifiedLevel.withdrawn(listedDirs, levelFiles);
                }
            } else {
                for (StorageChildren children : listed) {
                    for (StorageEntry file : children.files()) {
                        levelFiles.add(file);
                    }
                    for (StoragePath sub : children.directories()) {
                        String name = sub.objectName();
                        if (name == null || name.isEmpty()) {
                            // Empty path segment (S3 common prefix foo//). Template alignment skips it;
                            // binding the next folder would prune a glob match. Withdraw.
                            return ClassifiedLevel.withdrawn(listedDirs, levelFiles);
                        }
                        String key = PartitionValueMatcher.folderKey(name);
                        if (key == null) {
                            next.add(sub);
                        } else {
                            int dirIdx = shapedDirs.size();
                            shapedDirs.add(sub);
                            byKey.computeIfAbsent(key, k -> new ArrayList<>())
                                .add(new ShapedBinding(dirIdx, PartitionValueMatcher.folderValue(name)));
                            dirKeys.add(List.of(key));
                        }
                    }
                }
            }

            boolean[] keep = new boolean[shapedDirs.size()];
            for (int i = 0; i < keep.length; i++) {
                keep[i] = true;
            }
            boolean hintedLevel = false;
            boolean newKeyLevel = false;
            for (Map.Entry<String, List<ShapedBinding>> group : byKey.entrySet()) {
                String key = group.getKey();
                List<ShapedBinding> bindingsForKey = group.getValue();
                List<String> values = new ArrayList<>(bindingsForKey.size());
                for (ShapedBinding binding : bindingsForKey) {
                    values.add(binding.value());
                }
                seenValues.computeIfAbsent(key, k -> new ArrayList<>()).addAll(values);
                if (seenKeys.add(key) == false) {
                    continue;
                }
                newKeyLevel = true;
                pending.remove(key);
                List<PartitionFilterHint> keyHints = PartitionValueMatcher.hintsFor(key, hints);
                if (keyHints.isEmpty()) {
                    if (folderRange == null || folderRange.bindKeys().contains(key) == false) {
                        unhintedSeenKeys.add(key);
                    }
                    continue;
                }
                hintedLevel = true;
                boolean[] matches = PartitionValueMatcher.matchesFolders(values, keyHints, declaredTypes.get(key));
                boolean anyMiss = false;
                for (int j = 0; j < matches.length; j++) {
                    if (matches[j] == false) {
                        keep[bindingsForKey.get(j).dirIdx()] = false;
                        prunedColumns.add(key);
                        anyMiss = true;
                    }
                }
                if (anyMiss == false) {
                    unprunedHintedKeys.add(key);
                }
            }
            if (folderRange != null && shapedDirs.isEmpty() == false) {
                hintedLevel = true;
                for (int i = 0; i < keep.length; i++) {
                    if (keep[i] == false) {
                        continue;
                    }
                    Map<String, String> bindings = templateLayout != null
                        ? templateLayout.bindings(shapedDirs.get(i).path())
                        : PartitionValueMatcher.pathBindings(shapedDirs.get(i).path());
                    if (folderRange.mayContain(bindings) == false) {
                        keep[i] = false;
                        for (String key : dirKeys.get(i)) {
                            prunedColumns.add(key);
                            unprunedHintedKeys.remove(key);
                        }
                    }
                }
            }
            Set<String> survivorKeys = new HashSet<>();
            for (int i = 0; i < keep.length; i++) {
                if (keep[i]) {
                    survivorKeys.addAll(dirKeys.get(i));
                }
            }
            return new ClassifiedLevel(
                listedDirs,
                shapedDirs,
                keep,
                next,
                levelFiles,
                byKey.keySet(),
                Set.copyOf(survivorKeys),
                hintedLevel,
                newKeyLevel,
                false,
                identityLevel
            );
        }

        /**
         * Applies a classified level: peeks must already have been consumed. Surviving dirs become the
         * next walk frontier; pruned dirs are candidates for the next level's retroactive peek (and
         * the outermost-first inference-anchor probe list). Non-null is a finished walk; {@code null}
         * with {@code level.continueWalk} means keep walking; {@code null} without it withdraws.
         */
        @Nullable
        private WalkResult applyClassified(ClassifiedLevel level) throws IOException {
            if (level.withdraw) {
                setDirs(List.of());
                return withdraw(WalkDiagnostics.StopReason.STRAY);
            }
            List<StoragePath> newPeeks = null;
            for (int i = 0; i < level.keep.length; i++) {
                if (level.keep[i]) {
                    level.next.add(level.shapedDirs.get(i));
                } else {
                    if (newPeeks == null) {
                        newPeeks = new ArrayList<>();
                    }
                    newPeeks.add(level.shapedDirs.get(i));
                    if (prunedDirs.size() < MAX_PRUNED_DIRS_FOR_ANCHOR) {
                        prunedDirs.add(level.shapedDirs.get(i));
                    }
                }
            }
            if (level.identityLevel) {
                if (laterPlaceholder()) {
                    WalkDiagnostics.StopReason peekFail = advancePendingPeeks(templateLayout.level(walkLevel));
                    if (peekFail != null) {
                        level.continueWalk = false;
                        return withdraw(peekFail);
                    }
                }
                WalkResult truncated = addLevelFiles(level.levelFiles);
                if (truncated != null) {
                    return truncated;
                }
                estimatedPrefixWidth = bumpPrefixWidth(estimatedPrefixWidth, level.listedDirs, Math.max(level.next.size(), 1));
                setDirs(level.next);
                walkLevel++;
                level.continueWalk = true;
                return null;
            }
            pendingPeeks = newPeeks != null ? newPeeks : List.of();
            levelHadFiles = level.levelFiles.isEmpty() == false;
            if (level.hintedLevel == false) {
                boolean globstarIdentity = descendUnhintedGlobstarLevel(level.levelKeys, pending, keyedGlobKeys, anyLevelHinted, walkLevel);
                forceFinishPrunedFrontier |= globstarIdentity;
                if (descendUnhintedKeyedLevel(level.levelKeys, pending, keyedGlobKeys) || globstarIdentity) {
                    WalkResult truncated = addLevelFiles(level.levelFiles);
                    if (truncated != null) {
                        return truncated;
                    }
                    estimatedPrefixWidth = bumpPrefixWidth(estimatedPrefixWidth, level.listedDirs, level.shapedDirs.size());
                    setDirs(level.next);
                    walkLevel++;
                    level.continueWalk = true;
                    return null;
                }
                if (anyLevelHinted == false) {
                    setDirs(List.of());
                    return withdraw(WalkDiagnostics.StopReason.UNHINTED_LEVEL);
                }
                WalkResult truncated = resultIfTruncated();
                if (truncated != null) {
                    return truncated;
                }
                return finishSurvivors();
            }
            WalkResult truncated = addLevelFiles(level.levelFiles);
            if (truncated != null) {
                return truncated;
            }
            anyLevelHinted = true;
            estimatedPrefixWidth = bumpPrefixWidth(estimatedPrefixWidth, level.listedDirs, level.shapedDirs.size());
            setDirs(level.next);
            walkLevel++;
            level.continueWalk = true;
            return null;
        }
    }

    private static final class ClassifiedLevel {
        final int listedDirs;
        final List<StoragePath> shapedDirs;
        final boolean[] keep;
        final List<StoragePath> next;
        final List<StorageEntry> levelFiles;
        final Set<String> levelKeys;
        final Set<String> survivorKeys;
        final boolean hintedLevel;
        final boolean newKeyLevel;
        final boolean withdraw;
        final boolean identityLevel;
        boolean continueWalk;

        static ClassifiedLevel withdrawn(int listedDirs, List<StorageEntry> levelFiles) {
            return new ClassifiedLevel(
                listedDirs,
                List.of(),
                new boolean[0],
                new ArrayList<>(),
                levelFiles,
                Set.of(),
                Set.of(),
                false,
                false,
                true,
                false
            );
        }

        ClassifiedLevel(
            int listedDirs,
            List<StoragePath> shapedDirs,
            boolean[] keep,
            List<StoragePath> next,
            List<StorageEntry> levelFiles,
            Set<String> levelKeys,
            Set<String> survivorKeys,
            boolean hintedLevel,
            boolean newKeyLevel,
            boolean withdraw,
            boolean identityLevel
        ) {
            this.listedDirs = listedDirs;
            this.shapedDirs = shapedDirs;
            this.keep = keep;
            this.next = next;
            this.levelFiles = levelFiles;
            this.levelKeys = levelKeys;
            this.survivorKeys = survivorKeys;
            this.hintedLevel = hintedLevel;
            this.newKeyLevel = newKeyLevel;
            this.withdraw = withdraw;
            this.identityLevel = identityLevel;
        }
    }

    /**
     * Accumulates the files the walk keeps, applying exactly the flat listing's per-object rules: relative path,
     * placeholder skipping, glob matcher, exclusion filter (with the warning's count-and-example tally),
     * {@code _file.*} keep (including {@code LIKE}), folder-range, then the discovery cap. Visited objects count
     * toward {@code max_listed_objects} before a LIKE miss, matching the flat listing. Folder-range runs on the
     * file path so a finish of grain-IN survivors does not retain out-of-range objects.
     */
    private static final class Collector {
        private final String prefixStr;
        private final GlobMatcher matcher;
        private final ExclusionConfig.NameFilter nameFilter;
        private final int maxDiscoveredFiles;
        @Nullable
        private final Predicate<StorageEntry> fileKeep;
        private final int maxListedObjects;
        @Nullable
        private final FolderRangePredicate folderRange;
        @Nullable
        private final WalkLayout templateLayout;
        private final int maxFiles;
        private final Supplier<WalkDiagnostics> diagnostics;
        private final List<StorageEntry> matched = new ArrayList<>();
        @Nullable
        private StorageEntry fileKeepStash;
        private int excludedCount = 0;
        private int globKeptCount = 0;
        private int listed = 0;
        private String excludedExample = null;
        private String excludedExampleEntry = null;
        private boolean truncated = false;

        Collector(
            String prefixStr,
            GlobMatcher matcher,
            ExclusionConfig.NameFilter nameFilter,
            int maxDiscoveredFiles,
            @Nullable Predicate<StorageEntry> fileKeep,
            int maxListedObjects,
            @Nullable FolderRangePredicate folderRange,
            @Nullable WalkLayout templateLayout,
            int maxFiles,
            Supplier<WalkDiagnostics> diagnostics
        ) {
            this.prefixStr = prefixStr;
            this.matcher = matcher;
            this.nameFilter = nameFilter;
            this.maxDiscoveredFiles = maxDiscoveredFiles;
            this.fileKeep = fileKeep;
            this.maxListedObjects = maxListedObjects;
            this.folderRange = folderRange;
            this.templateLayout = templateLayout;
            this.maxFiles = maxFiles;
            this.diagnostics = diagnostics;
        }

        boolean truncated() {
            return truncated;
        }

        /**
         * Listed-eligible objects the next merge slot may take, including the {@code listed > max}
         * trip object sequential {@link #addRecursively} observes. Zero once truncated. A later slot
         * is an upper bound: earlier unmerged folders can only consume more.
         */
        int remainingListedTripCap() {
            if (truncated) {
                return 0;
            }
            if (maxListedObjects == Integer.MAX_VALUE) {
                return Integer.MAX_VALUE;
            }
            return Math.max(0, maxListedObjects - listed) + 1;
        }

        boolean countsTowardListed(StorageEntry entry) {
            String relativePath = relativePath(prefixStr, entry);
            return relativePath.isEmpty() == false && relativePath.endsWith("/") == false;
        }

        void add(StorageEntry entry) {
            if (truncated) {
                return;
            }
            String relativePath = relativePath(prefixStr, entry);
            if (relativePath.isEmpty() || relativePath.endsWith("/")) {
                return; // directory placeholder key, skipped as in the flat listing
            }
            listed++;
            if (maxFiles != Integer.MAX_VALUE) {
                if (listed > maxListedObjects) {
                    truncated = true;
                    return;
                }
            } else if (listed > maxListedObjects) {
                GlobExpander.checkListedObjectsLimit(listed, maxListedObjects, diagnostics.get());
            }
            if (matcher.matches(relativePath) == false) {
                return;
            }
            String excludedBy = nameFilter.excludedBy(relativePath);
            if (excludedBy != null) {
                excludedCount++;
                if (excludedExample == null) {
                    excludedExample = relativePath;
                    excludedExampleEntry = excludedBy;
                }
                return;
            }
            globKeptCount++;
            if (fileKeep != null && fileKeep.test(entry) == false) {
                if (fileKeepStash == null) {
                    fileKeepStash = entry;
                }
                return;
            }
            if (folderRange != null && folderRange.mayContain(folderRangeBindings(entry.path().path())) == false) {
                return;
            }
            // Do not stop at maxFiles: GlobExpander proves types on the full matched set, then
            // fileOrder.apply and subList. Capping here hides a later-ordered stray from detection.
            // Bounded walks still stop at max_discovered_files; unbounded still throws there.
            if (maxFiles != Integer.MAX_VALUE) {
                if (matched.size() >= maxDiscoveredFiles) {
                    truncated = true;
                    return;
                }
                matched.add(entry);
            } else {
                matched.add(entry);
                if (matched.size() > maxDiscoveredFiles) {
                    GlobExpander.checkDiscoveredFilesLimit(matched.size(), maxDiscoveredFiles, diagnostics.get());
                }
            }
        }

        private Map<String, String> folderRangeBindings(String path) {
            if (templateLayout != null) {
                return templateLayout.fileBindings(path);
            }
            return PartitionValueMatcher.pathBindings(path);
        }

        void addRecursively(StorageProvider provider, StoragePath dir) throws IOException {
            try (StorageIterator iterator = provider.listObjects(dir, true)) {
                while (truncated == false && iterator.hasNext()) {
                    add(iterator.next());
                }
            }
        }

        private static String relativePath(String prefixStr, StorageEntry entry) {
            String entryPath = entry.path().toString();
            return entryPath.startsWith(prefixStr) ? entryPath.substring(prefixStr.length()) : entry.path().objectName();
        }

        WalkResult result(Set<String> prunedColumns, Map<String, DataType> columnFullTypes, List<StoragePath> prunedDirs) {
            return new WalkResult(
                matched,
                prunedColumns,
                excludedCount,
                excludedExample,
                excludedExampleEntry,
                columnFullTypes,
                List.copyOf(prunedDirs),
                fileKeepStash,
                globKeptCount,
                listed,
                truncated
            );
        }
    }

    /**
     * {@link StorageProvider#listChildren} returned {@code null}: the walk cannot continue and the caller
     * falls back to a flat listing. Not a store failure.
     */
    private static final class ListChildrenUnsupported extends IOException {
        ListChildrenUnsupported() {
            super("listChildren unsupported or too wide");
        }
    }
}
