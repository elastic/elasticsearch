/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.datasources.PartitionConfig;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.PartitionSpec;
import org.elasticsearch.xpack.esql.datasources.PartitionValueMatcher;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * Counting in-memory store for listing-walk tests. {@link #listObjects} pages at {@link #LIST_PAGE_SIZE}
 * (one request per page). {@link #listChildren} is one request. Set {@link #childrenUnsupported} to force
 * the flat {@code listObjects} path used as the reference.
 *
 * <p>Replay a sorted key dump with {@link #loadKeyDump} / {@link #loadKeyDumpResource}, or synthesize the
 * 154-prefix AWS VPC Hive tree with {@link #wideHiveTree}.
 *
 * <p>The reference is a flat prefix listing plus {@link PartitionValueMatcher},
 * {@link PartitionSpec#overlaps}, {@link GlobExpander#applyFileMetadataFilters}, then
 * {@link FileOrderConfig#apply}. Listing must return the same files (and partition columns, excluded
 * count, notices, inference-anchor flag) as that filter; a strategy change may only change cost.
 */
public final class ListingWalkHarness implements StorageProvider {

    /** S3 ListObjectsV2 default page. Each page is one LIST request. */
    public static final int LIST_PAGE_SIZE = 1000;

    public static final int FILES_PER_DAY = 8;

    public static final String LOGS_PREFIX = "s3://bucket/logs";
    /** Globstar so grain INs cannot splice {@code year=2026} and skip the walk. */
    public static final String LOGS_GLOB = "s3://bucket/logs/" + "**/*.parquet";
    public static final String PADDED_PREFIX = "s3://bucket/padded";
    public static final String PADDED_GLOB = "s3://bucket/padded/year=*/*/*/*.parquet";
    public static final String MIXED_PREFIX = "s3://bucket/mixed";
    /** Keyed {@code month=*} so integer {@code month == 6} stays {@code *} and the typed filter keeps every spelling. */
    public static final String MIXED_GLOB = "s3://bucket/mixed/year=*/month=*/*.parquet";

    /**
     * AWS VPC Hive layout at 154 account+region prefixes: 131 accounts, 20 region names (sparse, not the
     * 131×20 cartesian product). Enough leaves to count LIST pages, not tens of millions of keys.
     */
    public static final int WIDE_HIVE_ACCOUNTS = 131;
    public static final int WIDE_HIVE_PREFIXES = 154;
    public static final int WIDE_HIVE_FILES_PER_LEAF = 2;
    public static final int WIDE_HIVE_HOURS = 2;
    public static final String WIDE_HIVE_PREFIX = "s3://bucket/AWSLogs";
    public static final String WIDE_HIVE_GLOB = WIDE_HIVE_PREFIX
        + "/aws-account-id=*/aws-service=vpcflowlogs/aws-region=*/year=*/month=*/day=*/hour=*/*.parquet";
    /** Matching day of the synthetic tree: 1 June 2026 UTC. */
    public static final Instant WIDE_HIVE_DAY_START = Instant.parse("2026-06-01T00:00:00Z");
    public static final Instant WIDE_HIVE_DAY_END = Instant.parse("2026-06-02T00:00:00Z");
    /**
     * Kept files for a time-only 1 June filter: {@code prefixes × hours × filesPerLeaf}. Sibling 2 June and
     * 1 July folders exist so the walk has something to prune.
     */
    public static final int WIDE_HIVE_ONE_DAY_FILES = WIDE_HIVE_PREFIXES * WIDE_HIVE_HOURS * WIDE_HIVE_FILES_PER_LEAF;
    /** One finish {@code listObjects} page per matching day directory when the 1-day walk completes. */
    public static final int WIDE_HIVE_ONE_DAY_FINISH_PAGES = WIDE_HIVE_PREFIXES;
    /**
     * Observed {@code listChildren} to reach matching day directories on {@link #wideHiveTree()} with a
     * 1-day filter: root + accounts + services + regions + years + matching months + July peeks.
     * Formula {@code 1 + 2*accounts + 4*prefixes} = 879. The {@code 4 × prefixes} term is regions, years,
     * June months, and July peeks; without July peeks the count is 725. Peeks are in this number.
     */
    public static final int WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES = 1 + 2 * WIDE_HIVE_ACCOUNTS + 4 * WIDE_HIVE_PREFIXES;
    /**
     * {@code listChildren} issued before a 512 cap trips at region→year
     * ({@code listings + dirs = 417 + 154 = 571}): root + accounts + services + regions.
     */
    public static final int WIDE_HIVE_ONE_DAY_WALK_ABORT_CHILDREN = 1 + 2 * WIDE_HIVE_ACCOUNTS + WIDE_HIVE_PREFIXES;
    /** Matching June days in {@link #wideHiveSevenDayTree()}. The builder also adds 1 July as a prune sibling. */
    public static final int WIDE_HIVE_SEVEN_DAYS = 7;
    public static final Instant WIDE_HIVE_SEVEN_DAY_END = Instant.parse("2026-06-08T00:00:00Z");
    public static final int WIDE_HIVE_SEVEN_DAY_HOUR_FILES = WIDE_HIVE_PREFIXES * WIDE_HIVE_SEVEN_DAYS * WIDE_HIVE_HOURS
        * WIDE_HIVE_FILES_PER_LEAF;
    /**
     * Hour-grain 7-day walk on {@link #wideHiveSevenDayTree()}: 1-day day-grain (879, including July
     * month peeks) plus one listing per matching June day ({@code 7 × prefixes}) plus July day peeks
     * ({@code prefixes}) because {@code hour} is still pending. Measured 2111.
     */
    public static final int WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES = WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES + (WIDE_HIVE_SEVEN_DAYS + 1)
        * WIDE_HIVE_PREFIXES;
    /**
     * {@code listChildren} issued before July day peeks fire on the hour-grain 7-day walk:
     * {@link #WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES} minus one peek per prefix.
     */
    public static final int WIDE_HIVE_SEVEN_DAY_WALK_BEFORE_PEEKS = WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES - WIDE_HIVE_PREFIXES;

    /**
     * Compact 10-prefix × 90-day Hive tree for the min-sample walk pin. First account's 1 Jan folder
     * has {@link #RETENTION_HIVE_QUIET_FILES} objects; other accounts' 1 Jan folders are dense. Remaining
     * days have one file so {@code estimatedPrefixWidth} lands in the 90-day band. One {@code _temporary}
     * junk dir sits next to 1 Jan under the first account so {@code indexOfFirstShapedDir} is not 0.
     */
    public static final int RETENTION_HIVE_ACCOUNTS = 10;
    public static final int RETENTION_HIVE_DAYS = 90;
    public static final int RETENTION_HIVE_QUIET_FILES = 2;
    public static final int RETENTION_HIVE_DENSE_FILES = 40;
    public static final int RETENTION_HIVE_MATCHING_FILES = RETENTION_HIVE_QUIET_FILES + (RETENTION_HIVE_ACCOUNTS - 1)
        * RETENTION_HIVE_DENSE_FILES;
    public static final String RETENTION_HIVE_PREFIX = "s3://bucket/ret";
    /**
     * Globstar so grain-IN cannot splice a day folder and skip the walk. Listing hints still prune
     * month/day by folder value; folder-range on a directory path drops the leaf name. The globstar
     * is concatenated so checkstyle does not read it as an empty javadoc.
     */
    public static final String RETENTION_HIVE_GLOB = RETENTION_HIVE_PREFIX + "/" + "**/*.parquet";
    /** Matching day of {@link #retentionHiveTree()}: 1 January 2026 UTC. */
    public static final Instant RETENTION_HIVE_DAY_START = Instant.parse("2026-01-01T00:00:00Z");
    public static final Instant RETENTION_HIVE_DAY_END = Instant.parse("2026-01-02T00:00:00Z");

    private static final String[] WIDE_HIVE_REGIONS = {
        "us-east-1",
        "us-east-2",
        "us-west-1",
        "us-west-2",
        "eu-west-1",
        "eu-west-2",
        "eu-central-1",
        "eu-north-1",
        "ap-southeast-1",
        "ap-southeast-2",
        "ap-northeast-1",
        "ap-northeast-2",
        "ap-south-1",
        "sa-east-1",
        "ca-central-1",
        "af-south-1",
        "me-south-1",
        "eu-west-3",
        "ap-east-1",
        "il-central-1" };

    /** Fixed calendar the named trees cover: September and October 2026. */
    public static final int TREE_YEAR = 2026;
    public static final LocalDate TREE_START = LocalDate.of(TREE_YEAR, 9, 1);
    public static final LocalDate TREE_END = LocalDate.of(TREE_YEAR, 10, 31);
    /** Exclusive end of the "now" used by window tests: midnight 15 Oct 2026 UTC. */
    public static final Instant NOW = Instant.parse("2026-10-15T00:00:00Z");

    /** Empty settings: AUTO detection, which still runs Hive on {@code key=value} paths. */
    public static final Map<String, Object> HIVE_ON = Map.of();
    public static final PartitionSpec DAY_SPEC = PartitionSpec.parse("year(@timestamp), month(@timestamp), day(@timestamp)");
    public static final PartitionSpec HOUR_SPEC = PartitionSpec.parse(
        "year(@timestamp), month(@timestamp), day(@timestamp), hour(@timestamp)"
    );
    public static final Set<String> HIVE_KEYS = Set.of("year", "month", "day");

    private final List<StorageEntry> allEntries;
    final List<String> listedPrefixes = Collections.synchronizedList(new ArrayList<>());
    final List<String> childListedPrefixes = Collections.synchronizedList(new ArrayList<>());
    final List<String> enumeratedFiles = Collections.synchronizedList(new ArrayList<>());
    final Map<String, Integer> keysPulled = Collections.synchronizedMap(new LinkedHashMap<>());
    final AtomicInteger listObjectPages = new AtomicInteger();
    final AtomicInteger listObjectsRequests = new AtomicInteger();
    final AtomicInteger listObjectsInFlight = new AtomicInteger();
    final AtomicInteger maxListObjectsInFlight = new AtomicInteger();
    final AtomicInteger listChildrenRequests = new AtomicInteger();
    final AtomicInteger listChildrenInFlight = new AtomicInteger();
    final AtomicInteger maxListChildrenInFlight = new AtomicInteger();
    volatile LongSupplier listChildrenDelayNanos = () -> 0L;
    volatile LongSupplier listObjectsDelayNanos = () -> 0L;
    /**
     * When set, {@link #listChildrenDelayNanos} is invoked only for prefixes containing this fragment.
     * Blocking delay suppliers used by cancel tests must not run on unfiltered listings.
     */
    volatile String delayListChildrenContaining;
    volatile String delayListObjectsContaining;
    volatile String failListChildrenContaining;
    volatile String failListObjectsContaining;
    volatile boolean failListObjectsUnavailable;
    volatile boolean failListObjectsRuntime;
    volatile Consumer<String> onListObjectsExit;
    volatile Consumer<String> onListObjectsPageExit;
    volatile Function<StoragePath, InputStream> onNewStream;
    volatile boolean failListChildrenUnavailable;
    volatile boolean failListChildrenRuntime;
    /** Return {@code null} from {@link #listChildren} after this many successful calls. {@code -1} disables. */
    volatile int nullListChildrenAfter = -1;
    /** Return {@code null} from {@link #listChildren} when the prefix contains this fragment. */
    volatile String nullListChildrenContaining;
    boolean childrenUnsupported;
    volatile boolean pageListingUnsupported;
    boolean listsInKeyOrder = true;
    boolean supportsDurableContinuation = true;
    /** Page size for {@link #listObjectsPage}. Walk tests keep {@link #LIST_PAGE_SIZE}; paged-discovery tests use 2. */
    final int listPageSize;
    /** When true, a non-null token throws so a refill can exercise a clean listing failure. */
    volatile boolean failListObjectsPageOnResume;
    /** When set, a token equal to this value throws {@code invalid listing token}. */
    volatile String failListObjectsPageToken;

    public ListingWalkHarness(List<StorageEntry> allEntries) {
        this(allEntries, LIST_PAGE_SIZE);
    }

    public ListingWalkHarness(List<StorageEntry> allEntries, int listPageSize) {
        List<StorageEntry> sorted = new ArrayList<>(allEntries);
        sorted.sort(Comparator.comparing(e -> e.path().toString()));
        this.allEntries = List.copyOf(sorted);
        this.listPageSize = listPageSize;
    }

    public int requestCount() {
        return listObjectPages.get() + listChildrenRequests.get();
    }

    public int listObjectPages() {
        return listObjectPages.get();
    }

    public int listObjectsRequests() {
        return listObjectsRequests.get();
    }

    public int maxListObjectsInFlight() {
        return maxListObjectsInFlight.get();
    }

    public int listObjectsInFlight() {
        return listObjectsInFlight.get();
    }

    public int listChildrenRequests() {
        return listChildrenRequests.get();
    }

    public int maxListChildrenInFlight() {
        return maxListChildrenInFlight.get();
    }

    public int listChildrenInFlight() {
        return listChildrenInFlight.get();
    }

    public void setListChildrenDelayNanos(long nanos) {
        this.listChildrenDelayNanos = () -> nanos;
    }

    public void setListChildrenDelayNanos(LongSupplier delay) {
        this.listChildrenDelayNanos = delay == null ? () -> 0L : delay;
    }

    /** Restricts {@link #setListChildrenDelayNanos} to {@code listChildren} prefixes containing {@code fragment}. */
    public void setDelayListChildrenContaining(String fragment) {
        this.delayListChildrenContaining = fragment;
    }

    public void setListObjectsDelayNanos(long nanos) {
        this.listObjectsDelayNanos = () -> nanos;
    }

    public void setListObjectsDelayNanos(LongSupplier delay) {
        this.listObjectsDelayNanos = delay == null ? () -> 0L : delay;
    }

    /** Restricts {@link #setListObjectsDelayNanos} to {@code listObjects} prefixes containing {@code fragment}. */
    public void setDelayListObjectsContaining(String fragment) {
        this.delayListObjectsContaining = fragment;
    }

    /** Invoked when a {@link #listObjects} call returns or throws, including iterator close. */
    public void setOnListObjectsExit(Consumer<String> observer) {
        this.onListObjectsExit = observer;
    }

    /** Invoked when a {@link #listObjectsPage} call returns. */
    public void setOnListObjectsPageExit(Consumer<String> observer) {
        this.onListObjectsPageExit = observer;
    }

    /** Hook invoked when opening a stub object stream. */
    public void setOnNewStream(Function<StoragePath, InputStream> hook) {
        this.onNewStream = hook;
    }

    /** Snapshot of enumerated file paths, in enumeration order. */
    public List<String> enumeratedFiles() {
        synchronized (enumeratedFiles) {
            return List.copyOf(enumeratedFiles);
        }
    }

    /** Throws from {@link #listObjects} when the prefix contains this fragment. */
    public void setFailListObjectsContaining(String fragment) {
        this.failListObjectsContaining = fragment;
    }

    /** {@link #setFailListObjectsContaining} throws 503-class {@code ExternalUnavailableException}. */
    public void setFailListObjectsUnavailable(boolean unavailable) {
        this.failListObjectsUnavailable = unavailable;
    }

    /** {@link #setFailListObjectsContaining} throws a {@link RuntimeException}, not {@link IOException}. */
    public void setFailListObjectsRuntime(boolean runtime) {
        this.failListObjectsRuntime = runtime;
    }

    /** Snapshot of recursive {@code listObjects} prefixes, in call order. */
    public List<String> listedPrefixes() {
        synchronized (listedPrefixes) {
            return List.copyOf(listedPrefixes);
        }
    }

    /** Snapshot of {@code listChildren} prefixes, in call order. */
    public List<String> childListedPrefixes() {
        synchronized (childListedPrefixes) {
            return List.copyOf(childListedPrefixes);
        }
    }

    public List<StorageEntry> entries() {
        return allEntries;
    }

    public void setChildrenUnsupported(boolean childrenUnsupported) {
        this.childrenUnsupported = childrenUnsupported;
    }

    public void setPageListingUnsupported(boolean pageListingUnsupported) {
        this.pageListingUnsupported = pageListingUnsupported;
    }

    /** Throws from {@link #listChildren} when the prefix contains this fragment. */
    public void setFailListChildrenContaining(String fragment) {
        this.failListChildrenContaining = fragment;
    }

    /** {@link #setFailListChildrenContaining} throws 503-class {@code ExternalUnavailableException}. */
    public void setFailListChildrenUnavailable(boolean unavailable) {
        this.failListChildrenUnavailable = unavailable;
    }

    /** {@link #setFailListChildrenContaining} throws a {@link RuntimeException}, not {@link IOException}. */
    public void setFailListChildrenRuntime(boolean runtime) {
        this.failListChildrenRuntime = runtime;
    }

    public void setNullListChildrenAfter(int successfulBeforeNull) {
        this.nullListChildrenAfter = successfulBeforeNull;
    }

    public void setNullListChildrenContaining(String fragment) {
        this.nullListChildrenContaining = fragment;
    }

    public void setListsInKeyOrder(boolean listsInKeyOrder) {
        this.listsInKeyOrder = listsInKeyOrder;
    }

    public void setSupportsDurableContinuation(boolean supportsDurableContinuation) {
        this.supportsDurableContinuation = supportsDurableContinuation;
    }

    /** LIST pages a recursive {@code listObjects} of {@code objects} keys costs. An empty listing is still one page. */
    public static int objectPages(int objects) {
        if (objects <= 0) {
            return 1;
        }
        return Math.ceilDiv(objects, LIST_PAGE_SIZE);
    }

    /** Sep–Oct 2026, unpadded {@code year}/{@code month}/{@code day}, {@link #FILES_PER_DAY} files per day. */
    public static List<StorageEntry> fieldShapedTree() {
        return calendarTree(LOGS_PREFIX, FILES_PER_DAY);
    }

    /** Same calendar as {@link #fieldShapedTree()} with {@code filesPerDay} objects under each day folder. */
    public static List<StorageEntry> fieldShapedTree(int filesPerDay) {
        return calendarTree(LOGS_PREFIX, filesPerDay);
    }

    /** Zero-padded {@code month=06}, {@code day=03} under 2026, plus a sibling month so equality is not the whole tree. */
    public static List<StorageEntry> paddedTree() {
        List<StorageEntry> entries = new ArrayList<>();
        addDay(entries, PADDED_PREFIX, TREE_YEAR, "06", "03");
        addDay(entries, PADDED_PREFIX, TREE_YEAR, "07", "01");
        return entries;
    }

    /** {@code month=6}, {@code month=06}, {@code month=006} — three spellings of integer 6. {@code 007} is 7. */
    public static List<StorageEntry> mixedTree() {
        List<StorageEntry> entries = new ArrayList<>();
        addMixedMonth(entries, "6");
        addMixedMonth(entries, "06");
        addMixedMonth(entries, "006");
        return entries;
    }

    private static void addMixedMonth(List<StorageEntry> entries, String month) {
        for (int n = 0; n < FILES_PER_DAY; n++) {
            entries.add(entry(MIXED_PREFIX + "/year=" + TREE_YEAR + "/month=" + month + "/f-" + n + ".parquet"));
        }
    }

    /** Quiet first matching day, dense siblings. See {@link #RETENTION_HIVE_ACCOUNTS}. */
    public static List<StorageEntry> retentionHiveTree() {
        return retentionHiveTree(RETENTION_HIVE_QUIET_FILES, RETENTION_HIVE_DENSE_FILES);
    }

    /**
     * Same 10-prefix × 90-day layout as {@link #retentionHiveTree()} with {@code firstMatchingFiles} under
     * account a00's 1 Jan folder and {@code otherMatchingFiles} under the other accounts' 1 Jan folders.
     */
    public static List<StorageEntry> retentionHiveTree(int firstMatchingFiles, int otherMatchingFiles) {
        LocalDate start = LocalDate.of(2026, 1, 1);
        LocalDate end = LocalDate.of(2026, 3, 31);
        List<StorageEntry> entries = new ArrayList<>();
        int days = 0;
        for (LocalDate day = start; day.isAfter(end) == false; day = day.plusDays(1)) {
            days++;
            for (int a = 0; a < RETENTION_HIVE_ACCOUNTS; a++) {
                String account = String.format(Locale.ROOT, "a%02d", a);
                String prefix = RETENTION_HIVE_PREFIX + "/account=" + account;
                int files;
                if (day.equals(start)) {
                    files = a == 0 ? firstMatchingFiles : otherMatchingFiles;
                } else {
                    files = 1;
                }
                addRetentionDay(entries, prefix, day, files);
            }
        }
        assert days == RETENTION_HIVE_DAYS : days;
        // Unshaped, sorts before {@code day=*}. {@code .txt} misses the parquet glob so finish does not
        // keep it and the name-filter tally stays 0.
        entries.add(entry(RETENTION_HIVE_PREFIX + "/account=a00/year=2026/month=01/_temporary/x.txt"));
        return entries;
    }

    private static void addRetentionDay(List<StorageEntry> entries, String prefix, LocalDate day, int files) {
        String folder = prefix + "/year=" + day.getYear() + "/month=" + pad2(day.getMonthValue()) + "/day=" + pad2(day.getDayOfMonth());
        for (int n = 0; n < files; n++) {
            entries.add(entry(folder + "/f-" + n + ".parquet"));
        }
    }

    /**
     * 154-prefix Hive VPC tree: padded {@code month}/{@code day}/{@code hour}, 1 June (match), 2 June and 1 July
     * (prune siblings), {@link #WIDE_HIVE_HOURS} hours × {@link #WIDE_HIVE_FILES_PER_LEAF} files per leaf.
     */
    public static List<StorageEntry> wideHiveTree() {
        return wideHiveTree(List.of(LocalDate.of(2026, 6, 1), LocalDate.of(2026, 6, 2), LocalDate.of(2026, 7, 1)));
    }

    /**
     * Same 154 prefixes as {@link #wideHiveTree()}, 1–7 June plus 1 July as a prune sibling. Kept separate so
     * the 1-day tree's key count and abort LIST pins stay put.
     */
    public static List<StorageEntry> wideHiveSevenDayTree() {
        List<LocalDate> days = new ArrayList<>(WIDE_HIVE_SEVEN_DAYS + 1);
        for (int d = 1; d <= WIDE_HIVE_SEVEN_DAYS; d++) {
            days.add(LocalDate.of(2026, 6, d));
        }
        days.add(LocalDate.of(2026, 7, 1));
        return wideHiveTree(days);
    }

    /** June 1–30 plus 1 July. Hour-grain peeks of pruned June days exceed the 3000 directory ceiling. */
    public static final int WIDE_HIVE_JUNE_DAYS = 30;

    public static List<StorageEntry> wideHiveJuneTree() {
        List<LocalDate> days = new ArrayList<>(WIDE_HIVE_JUNE_DAYS + 1);
        for (int d = 1; d <= WIDE_HIVE_JUNE_DAYS; d++) {
            days.add(LocalDate.of(2026, 6, d));
        }
        days.add(LocalDate.of(2026, 7, 1));
        return wideHiveTree(days);
    }

    private static List<StorageEntry> wideHiveTree(List<LocalDate> days) {
        assert WIDE_HIVE_REGIONS.length == 20 : WIDE_HIVE_REGIONS.length;
        int extraDualRegionAccounts = WIDE_HIVE_PREFIXES - WIDE_HIVE_ACCOUNTS;
        List<StorageEntry> entries = new ArrayList<>();
        int prefixes = 0;
        for (int a = 1; a <= WIDE_HIVE_ACCOUNTS; a++) {
            String account = String.format(Locale.ROOT, "%012d", a);
            String firstRegion = WIDE_HIVE_REGIONS[(a - 1) % WIDE_HIVE_REGIONS.length];
            addWideHivePrefix(entries, account, firstRegion, days);
            prefixes++;
            if (a <= extraDualRegionAccounts) {
                String secondRegion = WIDE_HIVE_REGIONS[a % WIDE_HIVE_REGIONS.length];
                addWideHivePrefix(entries, account, secondRegion, days);
                prefixes++;
            }
        }
        assert prefixes == WIDE_HIVE_PREFIXES : prefixes;
        return entries;
    }

    private static void addWideHivePrefix(List<StorageEntry> entries, String account, String region, List<LocalDate> days) {
        String prefix = WIDE_HIVE_PREFIX + "/aws-account-id=" + account + "/aws-service=vpcflowlogs/aws-region=" + region;
        for (LocalDate day : days) {
            addWideHiveDay(entries, prefix, day.getYear(), day.getMonthValue(), day.getDayOfMonth());
        }
    }

    private static void addWideHiveDay(List<StorageEntry> entries, String prefix, int year, int month, int day) {
        for (int hour = 0; hour < WIDE_HIVE_HOURS; hour++) {
            for (int n = 0; n < WIDE_HIVE_FILES_PER_LEAF; n++) {
                entries.add(
                    entry(
                        prefix
                            + "/year="
                            + year
                            + "/month="
                            + pad2(month)
                            + "/day="
                            + pad2(day)
                            + "/hour="
                            + pad2(hour)
                            + "/f-"
                            + n
                            + ".parquet"
                    )
                );
            }
        }
    }

    private static String pad2(int n) {
        return String.format(Locale.ROOT, "%02d", n);
    }

    /**
     * Load a key dump: one object URI per line. Blank lines and {@code #} comments are skipped. Optional
     * pipe-separated {@code path}|{@code length}|{@code lastModified} (ISO-8601 or epoch millis). First
     * occurrence of a path wins. The harness sorts on construct.
     */
    public static List<StorageEntry> loadKeyDump(InputStream in) throws IOException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            return loadKeyDump(reader);
        }
    }

    /** Load a classpath resource next to this class, for example {@code key-dump-sample.keys}. */
    public static List<StorageEntry> loadKeyDumpResource(String name) throws IOException {
        InputStream in = ListingWalkHarness.class.getResourceAsStream(name);
        if (in == null) {
            throw new IllegalArgumentException("missing key dump resource [" + name + "]");
        }
        try (in) {
            return loadKeyDump(in);
        }
    }

    public static List<StorageEntry> loadKeyDump(BufferedReader reader) throws IOException {
        Map<String, StorageEntry> unique = new LinkedHashMap<>();
        int lineNo = 0;
        String line;
        while ((line = reader.readLine()) != null) {
            lineNo++;
            if (line.isBlank() || line.stripLeading().charAt(0) == '#') {
                continue;
            }
            try {
                StorageEntry parsed = parseDumpLine(line);
                unique.putIfAbsent(parsed.path().toString(), parsed);
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("key dump line " + lineNo + ": " + e.getMessage(), e);
            }
        }
        return new ArrayList<>(unique.values());
    }

    private static StorageEntry parseDumpLine(String line) {
        String[] cols = line.split("\\|", -1);
        String path = cols[0];
        if (path.isEmpty()) {
            throw new IllegalArgumentException("empty path");
        }
        long length = 100L;
        Instant lastModified = Instant.EPOCH;
        if (cols.length > 1 && cols[1].isBlank() == false) {
            length = Long.parseLong(cols[1].trim());
        }
        if (cols.length > 2 && cols[2].isBlank() == false) {
            String timePart = cols[2].trim();
            try {
                lastModified = Instant.ofEpochMilli(Long.parseLong(timePart));
            } catch (NumberFormatException e) {
                lastModified = Instant.parse(timePart);
            }
        }
        return new StorageEntry(StoragePath.of(path), length, lastModified);
    }

    private static List<StorageEntry> calendarTree(String prefix, int filesPerDay) {
        List<StorageEntry> entries = new ArrayList<>();
        for (LocalDate day = TREE_START; day.isAfter(TREE_END) == false; day = day.plusDays(1)) {
            addDay(
                entries,
                prefix,
                day.getYear(),
                Integer.toString(day.getMonthValue()),
                Integer.toString(day.getDayOfMonth()),
                filesPerDay
            );
        }
        return entries;
    }

    private static void addDay(List<StorageEntry> entries, String prefix, int year, String month, String day) {
        addDay(entries, prefix, year, month, day, FILES_PER_DAY);
    }

    private static void addDay(List<StorageEntry> entries, String prefix, int year, String month, String day, int filesPerDay) {
        for (int n = 0; n < filesPerDay; n++) {
            entries.add(entry(prefix + "/year=" + year + "/month=" + month + "/day=" + day + "/f-" + n + ".parquet"));
        }
    }

    public static StorageEntry entry(String path) {
        return new StorageEntry(StoragePath.of(path), 100, Instant.EPOCH);
    }

    /**
     * Flat prefix listing, then {@link PartitionValueMatcher} and {@link PartitionSpec#overlaps}, then
     * {@link GlobExpander#applyFileMetadataFilters}, then {@link FileOrderConfig#apply}. Path bindings use
     * the same first-wins fill as {@link org.elasticsearch.xpack.esql.datasources.HivePartitionDetector}
     * ({@link PartitionValueMatcher#folderKey} / {@link PartitionValueMatcher#folderValue}).
     */
    public static Reference reference(
        List<StorageEntry> tree,
        String glob,
        @Nullable List<PartitionFilterHint> listingHints,
        @Nullable PartitionSpec spec,
        @Nullable List<PartitionFilterHint> temporalHints,
        @Nullable Map<String, Object> config
    ) {
        StoragePath storagePath = StoragePath.of(glob);
        StoragePath prefix = storagePath.patternPrefix();
        GlobMatcher matcher = new GlobMatcher(storagePath.globPart());
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        FileOrderConfig fileOrder = FileOrderConfig.forListing(config);
        PartitionSpec overlapSpec = spec == null ? PartitionSpec.EMPTY : spec;
        List<PartitionFilterHint> matcherHints = listingHints == null ? List.of() : listingHints;
        List<PartitionFilterHint> overlapHints = temporalHints == null ? List.of() : temporalHints;

        String prefixStr = prefix.toString();
        String p = prefixStr.endsWith("/") ? prefixStr : prefixStr + "/";
        List<StorageEntry> inKeyOrder = new ArrayList<>(tree);
        inKeyOrder.sort(Comparator.comparing(e -> e.path().toString()));
        List<StorageEntry> kept = new ArrayList<>();
        int excludedByNameFilter = 0;
        int excludedByPartition = 0;
        int excludedByMatcher = 0;
        List<String> notices = new ArrayList<>();
        for (StorageEntry entry : inKeyOrder) {
            String path = entry.path().toString();
            if (path.startsWith(p) == false) {
                continue;
            }
            String relative = path.substring(p.length());
            if (relative.isEmpty() || relative.endsWith("/") || matcher.matches(relative) == false) {
                continue;
            }
            String excludedBy = nameFilter.excludedBy(relative);
            if (excludedBy != null) {
                excludedByNameFilter++;
                continue;
            }
            Map<String, String> bindings = pathBindings(entry.path());
            boolean matcherDrop = keepsIsolated(bindings, matcherHints) == false;
            boolean overlapDrop = overlapSpec.overlaps(asObjects(bindings), overlapHints) == false;
            if (matcherDrop || overlapDrop) {
                excludedByPartition++;
                if (matcherDrop) {
                    excludedByMatcher++;
                }
                continue;
            }
            kept.add(entry);
        }
        List<StorageEntry> afterPartition = kept;
        kept = new ArrayList<>(GlobExpander.applyFileMetadataFilters(afterPartition, matcherHints));
        int excludedByFileHint = afterPartition.size() - kept.size();
        // Partition-value all-miss is an inference anchor. Overlaps-only drops do not promote. An
        // all-filtered _file.* hint stashes the first listing-order reject and does not set the flag.
        boolean inferenceAnchor = afterPartition.isEmpty() && excludedByMatcher > 0;
        if (kept.isEmpty() && excludedByFileHint > 0) {
            kept.add(afterPartition.get(0));
        }
        fileOrder.apply(kept);
        PartitionMetadata metadata = GlobExpander.detectPartitions(kept, PartitionConfig.fromConfig(config), notices::add);
        Set<String> columns = metadata == null ? Set.of() : metadata.partitionColumns().keySet();
        return new Reference(
            pathsOf(kept),
            columns,
            excludedByNameFilter,
            excludedByPartition,
            excludedByFileHint,
            notices,
            inferenceAnchor
        );
    }

    /** Expand {@code glob} under AUTO/Hive detection. */
    public static FileList expand(
        ListingWalkHarness provider,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        int maxDiscoveredFiles
    ) throws IOException {
        return expand(provider, glob, hints, maxDiscoveredFiles, HIVE_ON);
    }

    public static FileList expand(
        ListingWalkHarness provider,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        @Nullable Map<String, Object> config
    ) throws IOException {
        return expand(provider, glob, hints, maxDiscoveredFiles, config, null);
    }

    public static FileList expand(
        ListingWalkHarness provider,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        return expand(provider, glob, hints, maxDiscoveredFiles, HIVE_ON, folderRange);
    }

    public static FileList expand(
        ListingWalkHarness provider,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        @Nullable Map<String, Object> config,
        @Nullable FolderRangePredicate folderRange
    ) throws IOException {
        return expand(provider, glob, hints, maxDiscoveredFiles, config, folderRange, PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS);
    }

    public static FileList expand(
        ListingWalkHarness provider,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        @Nullable Map<String, Object> config,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) throws IOException {
        return GlobExpander.expand(
            glob,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            () -> false,
            folderRange,
            maxDirectoryListings
        );
    }

    public static FileList expand(
        ListingWalkHarness provider,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        @Nullable FolderRangePredicate folderRange,
        int maxDirectoryListings
    ) throws IOException {
        return expand(provider, glob, hints, maxDiscoveredFiles, HIVE_ON, folderRange, maxDirectoryListings);
    }

    public static void expandAsync(
        ListingWalkHarness provider,
        String glob,
        @Nullable List<PartitionFilterHint> hints,
        int maxDiscoveredFiles,
        @Nullable FolderRangePredicate folderRange,
        int concurrency,
        Executor executor,
        ActionListener<FileList> listener
    ) {
        GlobExpander.expandAsync(
            glob,
            provider,
            hints,
            HIVE_ON,
            maxDiscoveredFiles,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            concurrency,
            () -> false,
            executor,
            listener,
            folderRange,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
    }

    /** TEMPORAL extract as a folder-range predicate. Null when the spec is empty or has no usable bound. */
    public static FolderRangePredicate folderRange(List<Expression> filters, PartitionSpec spec) {
        if (spec == null || spec.isEmpty()) {
            return null;
        }
        return spec.folderRangePredicate(temporalHints(filters, spec));
    }

    /**
     * Named-tree listing hints: hive keys {@code year}/{@code month}/{@code day} plus spec-projected grain INs.
     * {@code @timestamp} is dropped. Does not keep {@code _file.*} or identity-remapped keys;
     * {@code FileSplitProvider.listingHintsForQuery} does.
     */
    public static List<PartitionFilterHint> listingHints(List<Expression> filters, PartitionSpec spec) {
        List<PartitionFilterHint> hints = PartitionFilterHintExtractor.fromConjuncts(filters, Set.of(), HIVE_KEYS);
        if (spec == null || spec.isEmpty()) {
            return hints;
        }
        List<PartitionFilterHint> merged = new ArrayList<>(hints);
        merged.addAll(
            PartitionFilterHintExtractor.fromConjuncts(filters, Set.of(), spec.boundColumns(), PartitionFilterHintExtractor.TEMPORAL)
        );
        List<PartitionFilterHint> kept = new ArrayList<>();
        for (PartitionFilterHint hint : spec.projectListingHints(merged)) {
            if (HIVE_KEYS.contains(hint.columnName())) {
                kept.add(hint);
            }
        }
        return kept;
    }

    /** TEMPORAL extract used by {@link PartitionSpec#overlaps}; includes {@code @timestamp}. */
    public static List<PartitionFilterHint> temporalHints(List<Expression> filters, PartitionSpec spec) {
        if (spec == null || spec.isEmpty()) {
            return List.of();
        }
        return PartitionFilterHintExtractor.fromConjuncts(filters, Set.of(), spec.boundColumns(), PartitionFilterHintExtractor.TEMPORAL);
    }

    /** Paths in listing order. */
    public static List<String> pathsOf(FileList list) {
        List<String> paths = new ArrayList<>(list.fileCount());
        for (int i = 0; i < list.fileCount(); i++) {
            paths.add(list.path(i).toString());
        }
        return paths;
    }

    static List<String> pathsOf(List<StorageEntry> entries) {
        List<String> paths = new ArrayList<>(entries.size());
        for (StorageEntry entry : entries) {
            paths.add(entry.path().toString());
        }
        return paths;
    }

    /**
     * First-wins {@code key=value} bindings of directory segments. Same skip-if-already-bound fill as
     * {@code HivePartitionDetector.fillPartitions}; keys use the walk grammar ({@link PartitionValueMatcher#folderKey}),
     * including reserved-name surfacing.
     */
    public static Map<String, String> pathBindings(StoragePath storagePath) {
        return PartitionValueMatcher.pathBindings(storagePath.path());
    }

    private static boolean keepsIsolated(Map<String, String> bindings, List<PartitionFilterHint> hints) {
        if (hints.isEmpty()) {
            return true;
        }
        for (Map.Entry<String, String> binding : bindings.entrySet()) {
            List<PartitionFilterHint> forKey = PartitionValueMatcher.hintsFor(binding.getKey(), hints);
            if (forKey.isEmpty() == false && PartitionValueMatcher.keepsIsolated(binding.getValue(), forKey, null) == false) {
                return false;
            }
        }
        return true;
    }

    private static Map<String, Object> asObjects(Map<String, String> bindings) {
        return new HashMap<>(bindings);
    }

    private static String withTrailingSlash(String prefix) {
        return prefix.endsWith("/") ? prefix : prefix + "/";
    }

    @Override
    public boolean listsInKeyOrder() {
        return listsInKeyOrder;
    }

    @Override
    public boolean supportsDurableContinuation() {
        return supportsDurableContinuation;
    }

    /** Prefix listing is always recursive, like S3; {@code recursive} is ignored. */
    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        String p = withTrailingSlash(prefix.toString());
        listedPrefixes.add(p);
        listObjectsRequests.incrementAndGet();
        if (failListObjectsContaining != null && p.contains(failListObjectsContaining)) {
            delayListObjects(p, true);
            try {
                if (failListObjectsUnavailable) {
                    throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "HTTP 503", "", false, 0L);
                }
                if (failListObjectsRuntime) {
                    throw new RuntimeException("injected listing failure");
                }
                throw new IOException("injected listing failure");
            } finally {
                notifyListObjectsExit(p);
            }
        }
        int inFlight = listObjectsInFlight.incrementAndGet();
        maxListObjectsInFlight.accumulateAndGet(inFlight, Math::max);
        boolean handedOut = false;
        try {
            delayListObjects(p, false);
            List<StorageEntry> under = new ArrayList<>();
            for (StorageEntry e : allEntries) {
                if (e.path().toString().startsWith(p)) {
                    under.add(e);
                }
            }
            StorageIterator iterator = new StorageIterator() {
                int cursor;
                int fetched;
                boolean started;
                boolean closed;

                @Override
                public boolean hasNext() {
                    if (started == false) {
                        listObjectPages.incrementAndGet();
                        fetched = Math.min(under.size(), LIST_PAGE_SIZE);
                        started = true;
                    }
                    if (cursor < fetched) {
                        return true;
                    }
                    if (cursor >= under.size()) {
                        return false;
                    }
                    listObjectPages.incrementAndGet();
                    fetched = Math.min(under.size(), cursor + LIST_PAGE_SIZE);
                    return cursor < fetched;
                }

                @Override
                public StorageEntry next() {
                    if (hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    StorageEntry e = under.get(cursor++);
                    enumeratedFiles.add(e.path().toString());
                    keysPulled.merge(p, 1, Integer::sum);
                    return e;
                }

                @Override
                public void close() {
                    if (closed == false) {
                        closed = true;
                        listObjectsInFlight.decrementAndGet();
                        notifyListObjectsExit(p);
                    }
                }
            };
            handedOut = true;
            return iterator;
        } finally {
            if (handedOut == false) {
                listObjectsInFlight.decrementAndGet();
            }
        }
    }

    /** Prefix listing is always recursive, like S3; {@code recursive} is ignored. */
    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        if (pageListingUnsupported) {
            delayListObjects(withTrailingSlash(dir.toString()), false);
            return null;
        }
        String p = withTrailingSlash(dir.toString());
        listedPrefixes.add(p);
        listObjectsRequests.incrementAndGet();
        listObjectPages.incrementAndGet();
        if (failListObjectsContaining != null && p.contains(failListObjectsContaining)) {
            delayListObjects(p, true);
            if (failListObjectsUnavailable) {
                throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "HTTP 503", "", false, 0L);
            }
            if (failListObjectsRuntime) {
                throw new RuntimeException("injected listing failure");
            }
            throw new IOException("injected listing failure");
        }
        if (failListObjectsPageOnResume && token != null) {
            throw new IOException("invalid listing token");
        }
        if (failListObjectsPageToken != null && failListObjectsPageToken.equals(token)) {
            throw new IOException("invalid listing token");
        }
        delayListObjects(p, false);
        List<StorageEntry> under = new ArrayList<>();
        String nameLead = namePrefix == null ? "" : namePrefix;
        for (StorageEntry e : allEntries) {
            String path = e.path().toString();
            if (path.startsWith(p) == false) {
                continue;
            }
            if (nameLead.isEmpty() == false) {
                String relative = path.substring(p.length());
                if (relative.startsWith(nameLead) == false) {
                    continue;
                }
            }
            under.add(e);
        }
        int start = 0;
        if (token != null) {
            try {
                start = Integer.parseInt(token);
            } catch (NumberFormatException e) {
                throw new IOException("invalid listing token");
            }
            if (start < 0 || start > under.size()) {
                throw new IOException("invalid listing token");
            }
        }
        int end = Math.min(under.size(), start + listPageSize);
        List<StorageEntry> page = List.copyOf(under.subList(start, end));
        for (StorageEntry e : page) {
            enumeratedFiles.add(e.path().toString());
        }
        String next = end < under.size() ? Integer.toString(end) : null;
        Consumer<String> observer = onListObjectsPageExit;
        if (observer != null) {
            observer.accept(p);
        }
        return new ListingPage(page, next);
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        if (childrenUnsupported) {
            return null;
        }
        String p = withTrailingSlash(prefix.toString());
        if (failListChildrenContaining != null && p.contains(failListChildrenContaining)) {
            delayListChildren(p, true);
            if (failListChildrenUnavailable) {
                throw new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "HTTP 503", "", false, 0L);
            }
            if (failListChildrenRuntime) {
                throw new RuntimeException("injected listing failure");
            }
            throw new IOException("injected listing failure");
        }
        if (nullListChildrenContaining != null && p.contains(nullListChildrenContaining)) {
            childListedPrefixes.add(p);
            listChildrenRequests.incrementAndGet();
            int inFlight = listChildrenInFlight.incrementAndGet();
            maxListChildrenInFlight.accumulateAndGet(inFlight, Math::max);
            try {
                delayListChildren(p, false);
                return null;
            } finally {
                listChildrenInFlight.decrementAndGet();
            }
        }
        childListedPrefixes.add(p);
        listChildrenRequests.incrementAndGet();
        int inFlight = listChildrenInFlight.incrementAndGet();
        maxListChildrenInFlight.accumulateAndGet(inFlight, Math::max);
        try {
            if (nullListChildrenAfter >= 0 && listChildrenRequests.get() > nullListChildrenAfter) {
                return null;
            }
            delayListChildren(p, false);
            List<StorageEntry> files = new ArrayList<>();
            Set<String> dirs = new LinkedHashSet<>();
            for (StorageEntry e : allEntries) {
                String path = e.path().toString();
                if (path.startsWith(p) == false) {
                    continue;
                }
                String rest = path.substring(p.length());
                int slash = rest.indexOf('/');
                if (slash < 0) {
                    files.add(e);
                    enumeratedFiles.add(path);
                } else {
                    dirs.add(p + rest.substring(0, slash));
                }
                if (files.size() + dirs.size() > limit) {
                    return null;
                }
            }
            List<StoragePath> dirPaths = new ArrayList<>(dirs.size());
            for (String dir : dirs) {
                dirPaths.add(StoragePath.of(dir));
            }
            return new StorageChildren(files, dirPaths);
        } finally {
            listChildrenInFlight.decrementAndGet();
        }
    }

    /**
     * @param matchingFragmentOnly when {@code true}, delay only if {@link #delayListChildrenContaining} is set
     *                             and matches — injected failures stay instant unless a test names that prefix
     */
    private void delayListChildren(String prefix, boolean matchingFragmentOnly) {
        if (matchingFragmentOnly) {
            if (delayListChildrenContaining == null || prefix.contains(delayListChildrenContaining) == false) {
                return;
            }
        } else if (delayListChildrenContaining != null && prefix.contains(delayListChildrenContaining) == false) {
            return;
        }
        long delay = listChildrenDelayNanos.getAsLong();
        if (delay > 0) {
            LockSupport.parkNanos(delay);
        }
    }

    /**
     * @param matchingFragmentOnly when {@code true}, delay only if {@link #delayListObjectsContaining} is set
     *                             and matches — injected failures stay instant unless a test names that prefix
     */
    private void delayListObjects(String prefix, boolean matchingFragmentOnly) {
        if (matchingFragmentOnly) {
            if (delayListObjectsContaining == null || prefix.contains(delayListObjectsContaining) == false) {
                return;
            }
        } else if (delayListObjectsContaining != null && prefix.contains(delayListObjectsContaining) == false) {
            return;
        }
        long delay = listObjectsDelayNanos.getAsLong();
        if (delay > 0) {
            LockSupport.parkNanos(delay);
        }
    }

    private void notifyListObjectsExit(String prefix) {
        Consumer<String> observer = onListObjectsExit;
        if (observer != null) {
            observer.accept(prefix);
        }
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return new StubStorageObject(path, 0, exists(path));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return new StubStorageObject(path, length, exists(path));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return new StubStorageObject(path, length, exists(path));
    }

    @Override
    public boolean exists(StoragePath path) {
        String want = path.toString();
        for (StorageEntry e : allEntries) {
            if (e.path().toString().equals(want)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of("s3");
    }

    @Override
    public void close() {}

    public static boolean isDetachedCopyList(FileList fileList) {
        return fileList instanceof GenericFileList g && g.files().getClass().getName().contains("SubList") == false;
    }

    /** Files the reference keeps, plus the metadata expand must match. */
    public record Reference(
        List<String> paths,
        Set<String> partitionColumns,
        int excludedByNameFilter,
        int excludedByPartition,
        int excludedByFileHint,
        List<String> notices,
        boolean inferenceAnchor
    ) {}

    private final class StubStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final long length;
        private final boolean exists;

        StubStorageObject(StoragePath path, long length, boolean exists) {
            this.path = path;
            this.length = length;
            this.exists = exists;
        }

        @Override
        public InputStream newStream() {
            Function<StoragePath, InputStream> hook = onNewStream;
            return hook != null ? hook.apply(path) : InputStream.nullInputStream();
        }

        @Override
        public InputStream newStream(long position, long length) {
            return newStream();
        }

        @Override
        public long length() {
            return this.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return exists;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }
}
