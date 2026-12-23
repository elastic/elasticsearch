/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.PartitionConfig;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.Operator;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.PartitionSpec;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.After;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.DAY_SPEC;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.HOUR_SPEC;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.LOGS_GLOB;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.NOW;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_DAY_END;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_DAY_START;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_GLOB;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_ONE_DAY_FILES;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_ONE_DAY_FINISH_PAGES;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_PREFIX;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_PREFIXES;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_SEVEN_DAY_END;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_SEVEN_DAY_WALK_BEFORE_PEEKS;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.expand;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.expandAsync;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.fieldShapedTree;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.folderRange;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.listingHints;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.wideHiveJuneTree;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.wideHiveSevenDayTree;
import static org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness.wideHiveTree;
import static org.elasticsearch.xpack.esql.datasources.glob.PartitionPruningWalk.LIST_PAGE_SIZE;
import static org.elasticsearch.xpack.esql.datasources.glob.PartitionPruningWalk.MIN_FINISH_SAMPLE;
import static org.elasticsearch.xpack.esql.datasources.glob.PartitionPruningWalk.cheaperToFinish;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Worked checks for the finish-vs-flat page-count rule. The first survivor is already listed, so remaining
 * cost is {@code (S - 1) * ceil(k / P) <= ceil(L * k' / P)} with {@code k' = max(k, MIN_FINISH_SAMPLE)}.
 * A quiet first folder must not shrink the prefix estimate.
 */
public class PartitionPruningWalkTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final Instant LAST_DAY = Instant.parse("2026-10-14T00:00:00Z");
    private static final int FINISH_CAP_ACCOUNTS = 4;
    private static final int FINISH_CAP_FILES_PER_DAY = 4;

    @After
    public void clearFinishMode() {
        PartitionPruningWalk.clearFinishMode();
    }

    public void testSevenOfOneHundredTwentyFourDailyLeavesFinishes() {
        assertTrue(cheaperToFinish(7, 576, 124));
    }

    public void testOneHundredSixtyEightHourlyLeavesFlatten() {
        // k=5 floors to 12 on the prefix: 167 remaining pages > ceil(2880*12/1000)=35
        assertFalse(cheaperToFinish(168, 5, 2880));
    }

    public void testOneHundredSixtyEightHourlyLeavesFlattenWhenSampleExceedsMinFloor() {
        // k=50: floor is a no-op; 167 remaining pages > ceil(2880*50/1000)=144
        assertFalse(cheaperToFinish(168, 50, 2880));
    }

    public void testThreeOfTenLeavesFlatten() {
        // k=5 floors to 12: 2 remaining pages > ceil(10*12/1000)=1
        assertFalse(cheaperToFinish(3, 5, 10));
    }

    public void testFiveOfOneHundredIdsFinishWhenObjectsFillPages() {
        assertTrue("k=50: 4 remaining pages <= ceil(100*50/1000)", cheaperToFinish(5, 50, 100));
        assertTrue("k=1000: 4 pages vs 100 prefix pages", cheaperToFinish(5, 1000, 100));
    }

    public void testFiveOfOneHundredIdsFlattenWhenEachDirIsOneObject() {
        // k=1 floors to 12: 4 remaining pages > ceil(100*12/1000)=2
        assertFalse(cheaperToFinish(5, 1, 100));
    }

    public void testSingleSurvivorAlwaysFinishes() {
        assertTrue(cheaperToFinish(1, 1, 10));
        assertTrue(cheaperToFinish(1, 576, 124));
        assertTrue(cheaperToFinish(1, LIST_PAGE_SIZE + 1, 2));
        assertTrue("probe already paid; remaining cost is 0", cheaperToFinish(1, LIST_PAGE_SIZE + 1, 0.5));
    }

    public void testEmptySurvivorsFinish() {
        assertTrue(cheaperToFinish(0, 100, 10));
    }

    public void testPageSizeBoundary() {
        assertEquals(1, PartitionPruningWalk.ceilDiv(1, LIST_PAGE_SIZE));
        assertEquals(1, PartitionPruningWalk.ceilDiv(LIST_PAGE_SIZE, LIST_PAGE_SIZE));
        assertEquals(2, PartitionPruningWalk.ceilDiv(LIST_PAGE_SIZE + 1, LIST_PAGE_SIZE));
        assertEquals(0, PartitionPruningWalk.ceilDiv(0, LIST_PAGE_SIZE));
    }

    public void testEqualCostFinishes() {
        // 7 of 62 days, k=100, P=1000: 6 remaining == ceil(6.2) == 7? 6 <= 7
        assertTrue(cheaperToFinish(7, 100, 62));
    }

    public void testJustOverEqualFlattens() {
        // 8 remaining pages vs ceil(62*100/1000)=7
        assertFalse(cheaperToFinish(9, 100, 62));
    }

    public void testProbeAlreadyPaidFinishesWhenExAnteWouldFlatten() {
        // S=3, k=1001, L=4.5: ex-ante 6 vs 5 flattens; remaining 4 vs 5 finishes (totals 6 vs 7).
        assertTrue(cheaperToFinish(3, LIST_PAGE_SIZE + 1, 4.5));
    }

    public void testTwoSparseSurvivorsFinishAgainstFlooredPrefix() {
        assertTrue("1 remaining page <= ceil(100*12/1000)=2", cheaperToFinish(2, 1, 100));
    }

    public void testMultiSurvivorPagesWhenObjectsExceedPageSize() {
        assertTrue("remaining 4 <= ceil(10*1001/1000)=11", cheaperToFinish(3, LIST_PAGE_SIZE + 1, 10));
        assertFalse("remaining 4 > ceil(2*1001/1000)=3", cheaperToFinish(3, LIST_PAGE_SIZE + 1, 2));
    }

    public void testEmptyFirstListingStillCostsOnePage() {
        assertTrue(cheaperToFinish(1, 0, 10));
        // k=0 bills as 1 page/dir; prefix floors to 12: 4 remaining > ceil(100*12/1000)=2
        assertFalse("S=5 empty dirs vs floored prefix pages", cheaperToFinish(5, 0, 100));
    }

    public void testFractionalPrefixWidth() {
        assertFalse("S=2, remaining two pages vs ceil(0.5*1001/1000)=1", cheaperToFinish(2, LIST_PAGE_SIZE + 1, 0.5));
        assertTrue(cheaperToFinish(1, 1, 1.5));
    }

    public void testSparseWideHiveLeavesStillFlatten() {
        // 154 matching day dirs, k=4 floors to 12: 153 remaining pages vs ceil(462*12/1000)=6.
        assertFalse(cheaperToFinish(154, 4, 462));
    }

    public void testQuietFirstFolderDoesNotFlattenNinetyDayPrefix() {
        // 154 of 90×154 day dirs. Without the floor, k=4 sizes the prefix at ceil(13860*4/1000)=56
        // and flattens. With k'=12, 153 remaining <= ceil(13860*12/1000)=167, so finish.
        assertTrue(cheaperToFinish(154, 4, 154 * 90));
        assertTrue("k=10 still floors to 12", cheaperToFinish(154, MIN_FINISH_SAMPLE - 2, 154 * 90));
        assertTrue(cheaperToFinish(154, MIN_FINISH_SAMPLE, 154 * 90));
        // Same 1-day S, shorter retention: need k'>=71 (14-day) / already-false at 12 (30-day).
        // Quiet-folder flatten of those prefixes is accepted; 12 is the 90-day layout, not a min-sample.
        assertFalse("14-day L of the same 154 prefixes still flattens", cheaperToFinish(154, 4, 154 * 14));
        assertFalse("30-day L of the same 154 prefixes still flattens", cheaperToFinish(154, 4, 154 * 30));
        // Uniformly sparse: no floor, 153 remaining > ceil(13860*4/1000)=56.
        assertFalse(cheaperToFinish(154, 4, 154 * 90, LIST_PAGE_SIZE, false));
    }

    public void testFinishCostUsesMeasuredKNotThePrefixFloor() {
        // pageSize 10 so measured k=5 is one page and the floor (12) is two. Remaining 2 pages
        // vs ceil(2*5/10)=1 would flatten if finish used k'; measured k finishes (2 <= ceil(2*12/10)=3).
        assertTrue(cheaperToFinish(3, 5, 2, 10));
        assertFalse("flooring finish k would be 2*ceil(12/10)=4 > 3", cheaperToFinish(3, 12, 2, 10));
    }

    public void testParallelWalkMatchesSequentialOrderAndIssuedCount() throws Exception {
        List<StorageEntry> tree = fieldShapedTree();
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        int concurrency = 4;
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            List<PartitionFilterHint> hints = listingHints(filters, DAY_SPEC);
            for (int i = 0; i < 20; i++) {
                ListingWalkHarness sequential = new ListingWalkHarness(tree);
                PartitionPruningWalk.WalkResult sequentialResult = tryWalk(sequential, hints, pred, () -> false);

                ListingWalkHarness parallel = new ListingWalkHarness(tree);
                parallel.setListChildrenDelayNanos(() -> TimeUnit.MILLISECONDS.toNanos(randomIntBetween(0, 5)));
                PartitionPruningWalk.WalkResult parallelResult = tryWalkAsync(
                    parallel,
                    hints,
                    pred,
                    () -> false,
                    concurrency,
                    threadPool.generic()
                );

                assertNotNull(sequentialResult);
                assertNotNull(parallelResult);
                assertEquals(pathsOf(sequentialResult), pathsOf(parallelResult));
                assertEquals(sequential.listChildrenRequests(), parallel.listChildrenRequests());
                assertThat(parallel.maxListChildrenInFlight(), lessThanOrEqualTo(concurrency));
            }
        } finally {
            terminate(threadPool);
        }
    }

    public void testParallelWalkInFlightNeverExceedsConcurrency() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        provider.setListChildrenDelayNanos(TimeUnit.MILLISECONDS.toNanos(5));
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        int concurrency = 4;
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            tryWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, () -> false, concurrency, threadPool.generic());
            assertThat(provider.maxListChildrenInFlight(), lessThanOrEqualTo(concurrency));
        } finally {
            terminate(threadPool);
        }
    }

    public void testParallelWalkCancelSkipsUnstartedSlots() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        provider.setListChildrenDelayNanos(TimeUnit.MILLISECONDS.toNanos(10));
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        AtomicBoolean cancelled = new AtomicBoolean();
        int concurrency = 4;
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PlainActionFuture<PartitionPruningWalk.WalkResult> future = new PlainActionFuture<>();
            startWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, cancelled::get, concurrency, threadPool.generic(), future);
            assertBusy(() -> assertThat(provider.listChildrenRequests(), greaterThan(0)));
            cancelled.set(true);
            int issuedAtCancel = provider.listChildrenRequests();
            expectThrows(TaskCancelledException.class, future::actionGet);
            int issuedAtComplete = provider.listChildrenRequests();
            assertThat(
                "in-flight may finish after cancel; unstarted must not LIST",
                issuedAtComplete,
                lessThanOrEqualTo(issuedAtCancel + concurrency)
            );
            assertThat("cancel must skip the rest of the tree", issuedAtComplete, lessThan(WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES));
            assertEquals("in-flight listings must release after the future completes", 0, provider.listChildrenInFlight());
        } finally {
            terminate(threadPool);
        }
    }

    public void testAsyncWalkThrowingCancelCheckCompletesListener() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        int throwAfter = randomBoolean() ? 0 : 1;
        AtomicInteger checks = new AtomicInteger();
        BooleanSupplier boom = () -> {
            if (checks.getAndIncrement() >= throwAfter) {
                throw new RuntimeException("cancel check");
            }
            return false;
        };
        int concurrency = 4;
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PlainActionFuture<PartitionPruningWalk.WalkResult> future = new PlainActionFuture<>();
            startWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, boom, concurrency, threadPool.generic(), future);
            RuntimeException e = expectThrows(RuntimeException.class, future::actionGet);
            assertEquals("cancel check", e.getMessage());
            assertEquals("throwing cancel must still release ThrottledIterator slots", 0, provider.listChildrenInFlight());
        } finally {
            terminate(threadPool);
        }
    }

    public void testParallelWalkFailedChildFailsClosed() throws Exception {
        List<StorageEntry> tree = fieldShapedTree();
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        List<PartitionFilterHint> hints = listingHints(filters, DAY_SPEC);

        ListingWalkHarness sequential = new ListingWalkHarness(tree);
        sequential.setFailListChildrenContaining("/month=");
        assertInjectedListingFailureWithoutFlatListing(() -> tryWalk(sequential, hints, pred, () -> false), sequential);

        ListingWalkHarness parallel = new ListingWalkHarness(tree);
        parallel.setFailListChildrenContaining("/month=");
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            assertInjectedListingFailureWithoutFlatListing(
                () -> tryWalkAsync(parallel, hints, pred, () -> false, 4, threadPool.generic()),
                parallel
            );
        } finally {
            terminate(threadPool);
        }
    }

    public void testEmptyPathSegmentWithdrawsWithoutFlatListing() throws Exception {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/logs/year=2026/month=10/day=14/f.parquet"),
            ListingWalkHarness.entry("s3://bucket/logs/year=2026//ghost.parquet")
        );
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        List<PartitionFilterHint> hints = listingHints(filters, DAY_SPEC);
        ListingWalkHarness sequential = new ListingWalkHarness(tree);
        assertNull(tryWalk(sequential, hints, pred, () -> false));
        assertEquals(0, sequential.listObjectPages());

        ListingWalkHarness parallel = new ListingWalkHarness(tree);
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            assertNull(tryWalkAsync(parallel, hints, pred, () -> false, 4, threadPool.generic()));
            assertEquals(0, parallel.listObjectPages());
        } finally {
            terminate(threadPool);
        }
    }

    public void testParallelWalkNullChildSkipsUnstarted() throws Exception {
        List<StorageEntry> tree = wideHiveTree();
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        ListingWalkHarness sequential = new ListingWalkHarness(tree);
        sequential.setNullListChildrenAfter(1);
        assertNull(tryWalk(sequential, WIDE_HIVE_GLOB, List.of(), pred, () -> false));
        int sequentialIssued = sequential.listChildrenRequests();

        ListingWalkHarness parallel = new ListingWalkHarness(tree);
        parallel.setNullListChildrenAfter(1);
        parallel.setListChildrenDelayNanos(TimeUnit.MILLISECONDS.toNanos(5));
        int concurrency = 4;
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            assertNull(tryWalkAsync(parallel, WIDE_HIVE_GLOB, List.of(), pred, () -> false, concurrency, threadPool.generic()));
            assertThat(
                "null child must skip unstarted siblings, not LIST the rest of the level",
                parallel.listChildrenRequests(),
                lessThanOrEqualTo(sequentialIssued + concurrency - 1)
            );
            assertThat(parallel.listChildrenRequests(), lessThan(WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES));
        } finally {
            terminate(threadPool);
        }
    }

    public void testExpandPropagatesUnavailableFromWalk() {
        ListingWalkHarness provider = new ListingWalkHarness(fieldShapedTree());
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        provider.setFailListChildrenContaining("/");
        provider.setFailListChildrenUnavailable(true);
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PlainActionFuture<FileList> future = new PlainActionFuture<>();
            expandAsync(provider, LOGS_GLOB, listingHints(filters, DAY_SPEC), Integer.MAX_VALUE, pred, 4, threadPool.generic(), future);
            expectThrows(ExternalUnavailableException.class, future::actionGet);
            assertEquals(0, provider.listObjectPages());
        } finally {
            terminate(threadPool);
        }
    }

    public void testExpandPropagatesIOExceptionFromWalkWithoutFlatListing() throws Exception {
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        List<PartitionFilterHint> hints = listingHints(filters, DAY_SPEC);

        ListingWalkHarness sequential = new ListingWalkHarness(fieldShapedTree());
        sequential.setFailListChildrenContaining("/month=");
        assertInjectedListingFailureWithoutFlatListing(
            () -> expand(sequential, LOGS_GLOB, hints, Integer.MAX_VALUE, pred, PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS),
            sequential
        );

        ListingWalkHarness parallel = new ListingWalkHarness(fieldShapedTree());
        parallel.setFailListChildrenContaining("/month=");
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PlainActionFuture<FileList> future = new PlainActionFuture<>();
            expandAsync(parallel, LOGS_GLOB, hints, Integer.MAX_VALUE, pred, 4, threadPool.generic(), future);
            assertInjectedListingFailureWithoutFlatListing(future::actionGet, parallel);
        } finally {
            terminate(threadPool);
        }
    }

    public void testExpandPropagatesDiscoveredFilesLimitFromWalkWithoutFlatListing() throws Exception {
        List<Expression> filters = List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        List<PartitionFilterHint> hints = listingHints(filters, DAY_SPEC);
        String prefixListing = ListingWalkHarness.WIDE_HIVE_PREFIX + "/";

        ListingWalkHarness sequential = new ListingWalkHarness(wideHiveTree());
        DiscoveredFilesLimitException sequentialError = expectThrows(
            DiscoveredFilesLimitException.class,
            () -> PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> expand(sequential, WIDE_HIVE_GLOB, hints, 0, pred, PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS)
            )
        );
        assertThat(sequentialError.getMessage(), containsString("discovered too many files"));
        assertThat(sequentialError.getMessage(), containsString("folder walk"));
        assertFalse("file cap must not prefix-list the dataset", sequential.listedPrefixes().contains(prefixListing));

        ListingWalkHarness parallel = new ListingWalkHarness(wideHiveTree());
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PlainActionFuture<FileList> future = new PlainActionFuture<>();
            PartitionPruningWalk.withFinishMode(PartitionPruningWalk.FinishMode.ALWAYS_FINISH, () -> {
                expandAsync(parallel, WIDE_HIVE_GLOB, hints, 0, pred, 4, threadPool.generic(), future);
                return null;
            });
            expectThrows(DiscoveredFilesLimitException.class, future::actionGet);
            assertFalse("async file cap must not prefix-list the dataset", parallel.listedPrefixes().contains(prefixListing));
        } finally {
            terminate(threadPool);
        }
    }

    public void testAsyncWalkDoesNotNeedKeyOrder() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(fieldShapedTree());
        provider.setListsInKeyOrder(false);
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        int concurrency = 4;
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PlainActionFuture<FileList> future = new PlainActionFuture<>();
            expandAsync(
                provider,
                LOGS_GLOB,
                listingHints(filters, DAY_SPEC),
                Integer.MAX_VALUE,
                pred,
                concurrency,
                threadPool.generic(),
                future
            );
            FileList listing = future.actionGet();
            assertNotNull(listing);
            assertThat("walk must run even when listsInKeyOrder is false", provider.listChildrenRequests(), greaterThan(0));
            assertThat(provider.maxListChildrenInFlight(), lessThanOrEqualTo(concurrency));
        } finally {
            terminate(threadPool);
        }
    }

    public void testDirectExecutorWalkStaysSequential() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(fieldShapedTree());
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        PartitionPruningWalk.WalkResult result = tryWalkAsync(
            provider,
            listingHints(filters, DAY_SPEC),
            pred,
            () -> false,
            8,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        assertNotNull(result);
        assertEquals(1, provider.maxListChildrenInFlight());
    }

    public void testAsyncListenerCompletesOnceWhenOnResponseThrows() throws Exception {
        // Sequential listChildrenParallel on the calling thread. A throwing listener
        // inside ThrottledIterator completion is a contract violation, not a supported path.
        assertListenerCompletesOnce(EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    public void testDiscoveredFilesLimitPropagatesWithoutFlatListing() throws Exception {
        List<Expression> filters = List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        String prefixListing = ListingWalkHarness.WIDE_HIVE_PREFIX + "/";

        ListingWalkHarness sequential = new ListingWalkHarness(wideHiveTree());
        expectThrows(
            DiscoveredFilesLimitException.class,
            () -> PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalk(
                    sequential,
                    WIDE_HIVE_GLOB,
                    listingHints(filters, DAY_SPEC),
                    pred,
                    () -> false,
                    0,
                    PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
                )
            )
        );
        assertFalse("file cap must not prefix-list the dataset", sequential.listedPrefixes().contains(prefixListing));

        ListingWalkHarness parallel = new ListingWalkHarness(wideHiveTree());
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            expectThrows(
                DiscoveredFilesLimitException.class,
                () -> PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(
                        parallel,
                        WIDE_HIVE_GLOB,
                        listingHints(filters, DAY_SPEC),
                        pred,
                        () -> false,
                        4,
                        threadPool.generic(),
                        0,
                        PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
                    )
                )
            );
            assertFalse("async file cap must not prefix-list the dataset", parallel.listedPrefixes().contains(prefixListing));
        } finally {
            terminate(threadPool);
        }
    }

    public void testListChildrenRuntimeExceptionPropagatesWithoutFlatListing() throws Exception {
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        List<PartitionFilterHint> hints = listingHints(filters, DAY_SPEC);

        ListingWalkHarness sequential = new ListingWalkHarness(fieldShapedTree());
        sequential.setFailListChildrenContaining("/month=");
        sequential.setFailListChildrenRuntime(true);
        RuntimeException sync = expectThrows(RuntimeException.class, () -> tryWalk(sequential, hints, pred, () -> false));
        assertEquals("injected listing failure", sync.getMessage());
        assertEquals(0, sequential.listObjectPages());

        ListingWalkHarness parallel = new ListingWalkHarness(fieldShapedTree());
        parallel.setFailListChildrenContaining("/month=");
        parallel.setFailListChildrenRuntime(true);
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            RuntimeException async = expectThrows(
                RuntimeException.class,
                () -> tryWalkAsync(parallel, hints, pred, () -> false, 4, threadPool.generic())
            );
            assertEquals("injected listing failure", async.getMessage());
            assertEquals(0, parallel.listObjectPages());
        } finally {
            terminate(threadPool);
        }
    }

    public void testParallelWideHiveOneDayMatchesSequential() throws Exception {
        assertParallelWalkMatchesSequential(
            wideHiveTree(),
            List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)),
            DAY_SPEC,
            WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES,
            5
        );
    }

    public void testParallelWideHiveSevenDayMatchesSequential() throws Exception {
        assertParallelWalkMatchesSequential(
            wideHiveSevenDayTree(),
            List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_SEVEN_DAY_END)),
            HOUR_SPEC,
            WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES,
            5
        );
    }

    public void testParallelCeilingBoundaryCompletesAtOneDayWalk() throws Exception {
        List<Expression> filters = List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        provider.setListChildrenDelayNanos(() -> TimeUnit.MILLISECONDS.toNanos(randomIntBetween(0, 5)));
        int concurrency = randomIntBetween(1, 16);
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PartitionPruningWalk.WalkResult result = PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalkAsync(
                    provider,
                    WIDE_HIVE_GLOB,
                    List.of(),
                    pred,
                    () -> false,
                    concurrency,
                    threadPool.generic(),
                    Integer.MAX_VALUE,
                    WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES
                )
            );
            assertNotNull("879 listings must complete the 1-day walk", result);
            assertEquals(WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES, provider.listChildrenRequests());
            assertThat(
                "finish listObjects must not count against the directory ceiling",
                provider.listObjectPages(),
                greaterThanOrEqualTo(WIDE_HIVE_ONE_DAY_FINISH_PAGES)
            );
            assertFalse(provider.listedPrefixes().contains(WIDE_HIVE_PREFIX + "/"));
        } finally {
            terminate(threadPool);
        }
    }

    public void testParallelCeilingWithdrawsWithoutIssuingPastBudget() throws Exception {
        int ceiling = WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES - 1;
        List<Expression> filters = List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            PartitionPruningWalk.WalkResult result = tryWalkAsync(
                provider,
                WIDE_HIVE_GLOB,
                List.of(),
                pred,
                () -> false,
                16,
                threadPool.generic(),
                Integer.MAX_VALUE,
                ceiling
            );
            assertNull("878 listings must withdraw to a flat listing", result);
            assertThat(provider.listChildrenRequests(), lessThanOrEqualTo(ceiling));
            assertEquals(0, provider.listObjectPages());
        } finally {
            terminate(threadPool);
        }
    }

    public void testParallelPeekCeilingSkipsWhenSurvivorsTypedTheKey() throws Exception {
        int ceiling = WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES - 1;
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_SEVEN_DAY_END)), HOUR_SPEC);

        ListingWalkHarness sequential = new ListingWalkHarness(wideHiveSevenDayTree());
        PartitionPruningWalk.WalkResult sequentialResult = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalk(sequential, WIDE_HIVE_GLOB, List.of(), pred, () -> false, Integer.MAX_VALUE, ceiling)
        );
        assertNotNull(sequentialResult);
        assertEquals(WIDE_HIVE_SEVEN_DAY_WALK_BEFORE_PEEKS, sequential.listChildrenRequests());
        assertEquals(0, julyDayPeekCount(sequential));

        ListingWalkHarness parallel = new ListingWalkHarness(wideHiveSevenDayTree());
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            PartitionPruningWalk.WalkResult parallelResult = PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalkAsync(parallel, WIDE_HIVE_GLOB, List.of(), pred, () -> false, 8, executor, Integer.MAX_VALUE, ceiling)
            );
            assertNotNull(parallelResult);
            assertEquals(WIDE_HIVE_SEVEN_DAY_WALK_BEFORE_PEEKS, parallel.listChildrenRequests());
            assertEquals(0, julyDayPeekCount(parallel));
        } finally {
            terminate(executor);
        }
    }

    /**
     * Truncated peeks with no survivor of the new key fail closed. Skipping would drop type-widening
     * spellings under the pruned parent.
     */
    public void testParallelPeekCeilingFailsClosedWhenKeyUntyped() throws Exception {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/data/year=2024/month=06/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/data/year=2025/month=07/b.parquet")
        );
        List<PartitionFilterHint> hints = List.of(
            new PartitionFilterHint("year", Operator.EQUALS, List.of(2024)),
            new PartitionFilterHint("month", Operator.EQUALS, List.of(99))
        );
        String glob = "s3://bucket/data/year=*/month=*/*.parquet";
        int ceiling = 2;

        ListingWalkHarness sequential = new ListingWalkHarness(tree);
        assertNull(tryWalk(sequential, glob, hints, null, () -> false, Integer.MAX_VALUE, ceiling));
        assertThat(sequential.listChildrenRequests(), lessThanOrEqualTo(ceiling));

        ListingWalkHarness parallel = new ListingWalkHarness(tree);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            assertNull(tryWalkAsync(parallel, glob, hints, null, () -> false, 4, executor, Integer.MAX_VALUE, ceiling));
            assertThat(parallel.listChildrenRequests(), lessThanOrEqualTo(ceiling));
        } finally {
            terminate(executor);
        }
    }

    public void testJuneRetentionHourGrainWalkCompletesUnderCeiling() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), HOUR_SPEC);
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveJuneTree());
        PartitionPruningWalk.WalkResult result = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalk(provider, WIDE_HIVE_GLOB, List.of(), pred, () -> false)
        );
        assertNotNull(result);
        assertThat(provider.listChildrenRequests(), lessThanOrEqualTo(PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS));
        assertEquals(WIDE_HIVE_ONE_DAY_FILES, result.matched().size());
    }

    public void testParallelPeeksInFlightNeverExceedsConcurrency() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveSevenDayTree());
        provider.setDelayListChildrenContaining("/month=07/day=");
        CountDownLatch overlapped = new CountDownLatch(2);
        provider.setListChildrenDelayNanos(() -> {
            overlapped.countDown();
            try {
                overlapped.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return 0L;
        });
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_SEVEN_DAY_END)), HOUR_SPEC);
        int concurrency = 4;
        int poolSize = concurrency * 2;
        ExecutorService executor = Executors.newFixedThreadPool(poolSize);
        try {
            PartitionPruningWalk.WalkResult result = PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, () -> false, concurrency, executor)
            );
            assertNotNull(result);
            assertEquals(WIDE_HIVE_PREFIXES, julyDayPeekCount(provider));
            assertThat(provider.maxListChildrenInFlight(), lessThanOrEqualTo(concurrency));
            assertThat(
                "peek LISTs must overlap when the pool is larger than concurrency",
                provider.maxListChildrenInFlight(),
                greaterThan(1)
            );
            assertEquals(WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES, provider.listChildrenRequests());
            assertEquals(0, provider.listChildrenInFlight());
        } finally {
            terminate(executor);
        }
    }

    public void testParallelPeekCancelSkipsUnstarted() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveSevenDayTree());
        CountDownLatch firstPeek = new CountDownLatch(1);
        CountDownLatch releasePeeks = new CountDownLatch(1);
        provider.setDelayListChildrenContaining("/month=07/day=");
        provider.setListChildrenDelayNanos(() -> {
            firstPeek.countDown();
            awaitQuietly(releasePeeks);
            return 0L;
        });
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_SEVEN_DAY_END)), HOUR_SPEC);
        AtomicBoolean cancelled = new AtomicBoolean();
        int concurrency = 4;
        ExecutorService executor = Executors.newFixedThreadPool(concurrency);
        try {
            PlainActionFuture<PartitionPruningWalk.WalkResult> future = new PlainActionFuture<>();
            startWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, cancelled::get, concurrency, executor, future);
            assertTrue("July day peek batch must start", firstPeek.await(30, TimeUnit.SECONDS));
            assertThat(julyDayPeekCount(provider), greaterThan(0));
            cancelled.set(true);
            int issuedAtCancel = provider.listChildrenRequests();
            releasePeeks.countDown();
            expectThrows(TaskCancelledException.class, future::actionGet);
            int issuedAtComplete = provider.listChildrenRequests();
            assertThat(issuedAtComplete, lessThanOrEqualTo(issuedAtCancel + concurrency));
            assertThat(issuedAtComplete, lessThan(WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES));
            assertThat(julyDayPeekCount(provider), lessThan(WIDE_HIVE_PREFIXES));
            assertEquals(0, provider.listObjectPages());
            assertEquals(0, provider.listChildrenInFlight());
        } finally {
            releasePeeks.countDown();
            terminate(executor);
        }
    }

    public void testListChildrenParallelCancelAfterAllStartedDoesNotSucceed() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(ListingWalkHarness.entry("s3://bucket/a/f.parquet"), ListingWalkHarness.entry("s3://bucket/b/f.parquet"))
        );
        CountDownLatch bothStarted = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        provider.setListChildrenDelayNanos(() -> {
            bothStarted.countDown();
            awaitQuietly(release);
            return 0L;
        });
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicInteger issued = new AtomicInteger();
        List<StoragePath> dirs = List.of(StoragePath.of("s3://bucket/a"), StoragePath.of("s3://bucket/b"));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            PlainActionFuture<StorageChildren[]> future = new PlainActionFuture<>();
            PartitionPruningWalk.listChildrenParallel(provider, dirs, 2, executor, issued, cancelled::get, future);
            assertTrue(bothStarted.await(30, TimeUnit.SECONDS));
            cancelled.set(true);
            release.countDown();
            expectThrows(TaskCancelledException.class, future::actionGet);
            assertEquals("both slots already in-flight; unstarted skip does not apply", 2, issued.get());
            assertEquals(2, provider.listChildrenRequests());
            assertEquals(0, provider.listChildrenInFlight());
        } finally {
            release.countDown();
            terminate(executor);
        }
    }

    public void testParallelPeekFailedChildFailsClosed() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_SEVEN_DAY_END)), HOUR_SPEC);
        ListingWalkHarness sequential = new ListingWalkHarness(wideHiveSevenDayTree());
        sequential.setFailListChildrenContaining("/month=07/day=");
        assertInjectedListingFailureWithoutFlatListing(() -> tryWalk(sequential, WIDE_HIVE_GLOB, List.of(), pred, () -> false), sequential);
        assertEquals(WIDE_HIVE_SEVEN_DAY_WALK_BEFORE_PEEKS, sequential.listChildrenRequests());
        assertEquals(0, julyDayPeekCount(sequential));

        ListingWalkHarness parallel = new ListingWalkHarness(wideHiveSevenDayTree());
        parallel.setFailListChildrenContaining("/month=07/day=");
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            assertInjectedListingFailureWithoutFlatListing(
                () -> tryWalkAsync(parallel, WIDE_HIVE_GLOB, List.of(), pred, () -> false, 4, executor),
                parallel
            );
            assertEquals(WIDE_HIVE_SEVEN_DAY_WALK_BEFORE_PEEKS, parallel.listChildrenRequests());
            assertEquals(0, julyDayPeekCount(parallel));
        } finally {
            terminate(executor);
        }
    }

    public void testListChildrenParallelPrefersUnavailableOverNullChild() throws Exception {
        assertPrefersUnavailableOverNullChild();
    }

    private void assertPrefersUnavailableOverNullChild() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(ListingWalkHarness.entry("s3://bucket/a/f.parquet"), ListingWalkHarness.entry("s3://bucket/b/f.parquet"))
        );
        provider.setFailListChildrenContaining("/a");
        provider.setFailListChildrenUnavailable(true);
        provider.setNullListChildrenContaining("/b");
        CountDownLatch bothEntered = new CountDownLatch(2);
        CountDownLatch releaseBoth = new CountDownLatch(1);
        provider.setDelayListChildrenContaining("/");
        provider.setListChildrenDelayNanos(() -> {
            bothEntered.countDown();
            awaitQuietly(releaseBoth);
            return 0L;
        });
        AtomicInteger issued = new AtomicInteger();
        List<StoragePath> dirs = List.of(StoragePath.of("s3://bucket/a"), StoragePath.of("s3://bucket/b"));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            PlainActionFuture<StorageChildren[]> future = new PlainActionFuture<>();
            PartitionPruningWalk.listChildrenParallel(provider, dirs, 2, executor, issued, () -> false, future);
            assertTrue(bothEntered.await(30, TimeUnit.SECONDS));
            assertEquals("both in flight before either result", 2, issued.get());
            releaseBoth.countDown();
            expectThrows(ExternalUnavailableException.class, future::actionGet);
            assertEquals(0, provider.listObjectPages());
        } finally {
            releaseBoth.countDown();
            terminate(executor);
        }
    }

    public void testParallelPeeksMatchSequentialUnderPeekJitter() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_SEVEN_DAY_END)), HOUR_SPEC);
        ListingWalkHarness sequentialProvider = new ListingWalkHarness(wideHiveSevenDayTree());
        PartitionPruningWalk.WalkResult sequential = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalk(sequentialProvider, WIDE_HIVE_GLOB, List.of(), pred, () -> false)
        );
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            for (int i = 0; i < 5; i++) {
                ListingWalkHarness parallelProvider = new ListingWalkHarness(wideHiveSevenDayTree());
                parallelProvider.setDelayListChildrenContaining("/month=07/day=");
                parallelProvider.setListChildrenDelayNanos(() -> TimeUnit.MILLISECONDS.toNanos(randomIntBetween(0, 2)));
                int concurrency = randomIntBetween(2, 8);
                PartitionPruningWalk.WalkResult parallel = PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(parallelProvider, WIDE_HIVE_GLOB, List.of(), pred, () -> false, concurrency, executor)
                );
                assertEquals(sequential, parallel);
                assertEquals(WIDE_HIVE_PREFIXES, julyDayPeekCount(parallelProvider));
                assertEquals(WIDE_HIVE_SEVEN_DAY_WALK_DIRECTORIES, parallelProvider.listChildrenRequests());
            }
        } finally {
            terminate(executor);
        }
    }

    public void testDirectExecutorFinishStaysSequential() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        PartitionPruningWalk.WalkResult result = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, () -> false, 8, EsExecutors.DIRECT_EXECUTOR_SERVICE)
        );
        assertNotNull(result);
        assertEquals(1, provider.maxListChildrenInFlight());
        assertEquals(1, provider.maxListObjectsInFlight());
        assertThat(provider.listObjectPages(), greaterThanOrEqualTo(WIDE_HIVE_ONE_DAY_FINISH_PAGES));
    }

    public void testParallelFinishInFlightNeverExceedsConcurrency() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        CountDownLatch overlapped = new CountDownLatch(2);
        AtomicBoolean skipProbe = new AtomicBoolean(true);
        provider.setListObjectsDelayNanos(() -> {
            if (skipProbe.getAndSet(false)) {
                return 0L;
            }
            overlapped.countDown();
            awaitQuietly(overlapped);
            return 0L;
        });
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        int concurrency = 4;
        int poolSize = concurrency * 2;
        ExecutorService executor = Executors.newFixedThreadPool(poolSize);
        try {
            PartitionPruningWalk.WalkResult result = PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, () -> false, concurrency, executor)
            );
            assertNotNull(result);
            assertEquals(WIDE_HIVE_ONE_DAY_WALK_DIRECTORIES, provider.listChildrenRequests());
            assertThat(provider.maxListObjectsInFlight(), lessThanOrEqualTo(concurrency));
            assertThat(
                "finish listObjects must overlap when the pool is larger than concurrency",
                provider.maxListObjectsInFlight(),
                greaterThan(1)
            );
            assertThat(provider.listObjectPages(), greaterThanOrEqualTo(WIDE_HIVE_ONE_DAY_FINISH_PAGES));
            assertEquals(0, provider.listObjectsInFlight());
        } finally {
            terminate(executor);
        }
    }

    public void testParallelFinishCancelSkipsUnstarted() throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(wideHiveTree());
        CountDownLatch firstRemaining = new CountDownLatch(1);
        CountDownLatch releaseFinish = new CountDownLatch(1);
        AtomicBoolean skipProbe = new AtomicBoolean(true);
        provider.setListObjectsDelayNanos(() -> {
            if (skipProbe.getAndSet(false)) {
                return 0L;
            }
            firstRemaining.countDown();
            awaitQuietly(releaseFinish);
            return 0L;
        });
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        AtomicBoolean cancelled = new AtomicBoolean();
        int concurrency = 4;
        ExecutorService executor = Executors.newFixedThreadPool(concurrency);
        try {
            PlainActionFuture<PartitionPruningWalk.WalkResult> future = new PlainActionFuture<>();
            PartitionPruningWalk.withFinishMode(PartitionPruningWalk.FinishMode.ALWAYS_FINISH, () -> {
                startWalkAsync(provider, WIDE_HIVE_GLOB, List.of(), pred, cancelled::get, concurrency, executor, future);
                return null;
            });
            assertTrue("finish remaining batch must start", firstRemaining.await(30, TimeUnit.SECONDS));
            cancelled.set(true);
            int issuedAtCancel = provider.listObjectsRequests();
            releaseFinish.countDown();
            expectThrows(TaskCancelledException.class, future::actionGet);
            int issuedAtComplete = provider.listObjectsRequests();
            assertThat(issuedAtComplete, lessThanOrEqualTo(issuedAtCancel + concurrency));
            assertThat(issuedAtComplete, lessThan(WIDE_HIVE_PREFIXES));
            assertFalse(provider.listedPrefixes().contains(WIDE_HIVE_PREFIX + "/"));
            assertEquals(0, provider.listObjectsInFlight());
        } finally {
            releaseFinish.countDown();
            terminate(executor);
        }
    }

    public void testParallelFinishFailedChildFailsClosed() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        String failFragment = "aws-account-id=000000000002";
        String prefixListing = WIDE_HIVE_PREFIX + "/";

        ListingWalkHarness sequential = new ListingWalkHarness(wideHiveTree());
        sequential.setFailListObjectsContaining(failFragment);
        Exception sync = expectThrows(
            Exception.class,
            () -> PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalk(sequential, WIDE_HIVE_GLOB, List.of(), pred, () -> false)
            )
        );
        assertFinishFailureWithoutFlatListing(sync, sequential, prefixListing);

        ListingWalkHarness parallel = new ListingWalkHarness(wideHiveTree());
        parallel.setFailListObjectsContaining(failFragment);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            Exception async = expectThrows(
                Exception.class,
                () -> PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(parallel, WIDE_HIVE_GLOB, List.of(), pred, () -> false, 4, executor)
                )
            );
            assertFinishFailureWithoutFlatListing(async, parallel, prefixListing);
        } finally {
            terminate(executor);
        }
    }

    public void testParallelFinishMatchesSequentialUnderJitter() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        ListingWalkHarness sequentialProvider = new ListingWalkHarness(wideHiveTree());
        PartitionPruningWalk.WalkResult sequential = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalk(sequentialProvider, WIDE_HIVE_GLOB, List.of(), pred, () -> false)
        );
        assertNotNull(sequential);
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            for (int i = 0; i < 5; i++) {
                ListingWalkHarness parallelProvider = new ListingWalkHarness(wideHiveTree());
                parallelProvider.setListObjectsDelayNanos(() -> TimeUnit.MILLISECONDS.toNanos(randomIntBetween(0, 2)));
                int concurrency = randomIntBetween(2, 8);
                PartitionPruningWalk.WalkResult parallel = PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(parallelProvider, WIDE_HIVE_GLOB, List.of(), pred, () -> false, concurrency, executor)
                );
                assertEquals(sequential, parallel);
                assertEquals(sequentialProvider.listChildrenRequests(), parallelProvider.listChildrenRequests());
                assertEquals(sequentialProvider.listObjectPages(), parallelProvider.listObjectPages());
                assertEquals(sequentialProvider.listObjectsRequests(), parallelProvider.listObjectsRequests());
                assertThat(parallelProvider.maxListObjectsInFlight(), lessThanOrEqualTo(concurrency));
            }
        } finally {
            terminate(executor);
        }
    }

    /**
     * Finite {@code max_listed_objects} below the tree. Sequential throws on the +1 listed object.
     * Parallel must throw too, not return a shorter result. Placeholders in each folder sort first so
     * a raw-entry cap would stop before the trip file.
     */
    public void testParallelFinishListedObjectsLimitThrowsLikeSequential() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        String prefixListing = WIDE_HIVE_PREFIX + "/";
        int maxListed = FINISH_CAP_FILES_PER_DAY + 3;

        ListingWalkHarness sequential = new ListingWalkHarness(finishCapTree());
        ListedObjectsLimitException sync = expectThrows(
            ListedObjectsLimitException.class,
            () -> PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalk(
                    sequential,
                    WIDE_HIVE_GLOB,
                    List.of(),
                    pred,
                    () -> false,
                    Integer.MAX_VALUE,
                    maxListed,
                    PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                    Integer.MAX_VALUE
                )
            )
        );
        assertThat(sync.getMessage(), containsString("listed too many objects"));
        assertFalse("listed-objects cap must not prefix-list the dataset", sequential.listedPrefixes().contains(prefixListing));

        ListingWalkHarness parallel = new ListingWalkHarness(finishCapTree());
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            ListedObjectsLimitException async = expectThrows(
                ListedObjectsLimitException.class,
                () -> PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(
                        parallel,
                        WIDE_HIVE_GLOB,
                        List.of(),
                        pred,
                        () -> false,
                        4,
                        executor,
                        Integer.MAX_VALUE,
                        maxListed,
                        PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                        Integer.MAX_VALUE
                    )
                )
            );
            assertThat(async.getMessage(), containsString("listed too many objects"));
            assertFalse("async listed-objects cap must not prefix-list the dataset", parallel.listedPrefixes().contains(prefixListing));
        } finally {
            terminate(executor);
        }
    }

    /**
     * Bounded {@code maxFiles} truncates on the trip object instead of throwing. Parallel remaining
     * merge must match sequential: same truncated prefix, not a shorter untruncated result.
     */
    public void testParallelFinishListedObjectsLimitTruncatesLikeSequential() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        int maxListed = FINISH_CAP_FILES_PER_DAY + 3;
        int maxFiles = 100;

        ListingWalkHarness sequentialProvider = new ListingWalkHarness(finishCapTree());
        PartitionPruningWalk.WalkResult sequential = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalk(
                sequentialProvider,
                WIDE_HIVE_GLOB,
                List.of(),
                pred,
                () -> false,
                Integer.MAX_VALUE,
                maxListed,
                PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                maxFiles
            )
        );
        assertNotNull(sequential);
        assertTrue(sequential.truncated());
        assertThat(sequential.listed(), greaterThan(maxListed));

        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            ListingWalkHarness parallelProvider = new ListingWalkHarness(finishCapTree());
            PartitionPruningWalk.WalkResult parallel = PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalkAsync(
                    parallelProvider,
                    WIDE_HIVE_GLOB,
                    List.of(),
                    pred,
                    () -> false,
                    4,
                    executor,
                    Integer.MAX_VALUE,
                    maxListed,
                    PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                    maxFiles
                )
            );
            assertEquals(sequential, parallel);
            assertFalse(parallelProvider.listedPrefixes().contains(WIDE_HIVE_PREFIX + "/"));
        } finally {
            terminate(executor);
        }
    }

    /**
     * {@code max_discovered_files} equal to the first survivor folder so the throw/truncate is in remaining
     * merge, not the probe. Existing cap-0 tests trip on the first probe file.
     */
    public void testParallelFinishDiscoveredFilesLimitOnRemainingMatchesSequential() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        String prefixListing = WIDE_HIVE_PREFIX + "/";
        int maxDiscovered = FINISH_CAP_FILES_PER_DAY;

        ListingWalkHarness sequential = new ListingWalkHarness(finishCapTree());
        expectThrows(
            DiscoveredFilesLimitException.class,
            () -> PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalk(
                    sequential,
                    WIDE_HIVE_GLOB,
                    List.of(),
                    pred,
                    () -> false,
                    maxDiscovered,
                    PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
                )
            )
        );
        assertFalse(sequential.listedPrefixes().contains(prefixListing));
        assertThat(sequential.listObjectsRequests(), greaterThan(1));

        ListingWalkHarness parallel = new ListingWalkHarness(finishCapTree());
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            expectThrows(
                DiscoveredFilesLimitException.class,
                () -> PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(
                        parallel,
                        WIDE_HIVE_GLOB,
                        List.of(),
                        pred,
                        () -> false,
                        4,
                        executor,
                        maxDiscovered,
                        PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
                    )
                )
            );
            assertFalse(parallel.listedPrefixes().contains(prefixListing));
            assertThat(parallel.listObjectsRequests(), greaterThan(1));
        } finally {
            terminate(executor);
        }
    }

    /**
     * Later remaining dirs list under the current remaining listed budget, not the whole folder, so a
     * slow head slot cannot buffer siblings past {@code max_listed_objects}.
     */
    public void testParallelFinishLaterSlotsHonorListedBudget() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        int maxListed = FINISH_CAP_FILES_PER_DAY + 3;
        int laterFiles = 80;
        ListingWalkHarness provider = new ListingWalkHarness(finishCapTree(laterFiles));
        CountDownLatch laterDone = new CountDownLatch(1);
        provider.setOnListObjectsExit(prefix -> {
            if (prefix.contains("aws-account-id=000000000003")) {
                laterDone.countDown();
            }
        });
        provider.setDelayListObjectsContaining("aws-account-id=000000000002");
        provider.setListObjectsDelayNanos(() -> {
            awaitQuietly(laterDone);
            return 0L;
        });
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            expectThrows(
                ListedObjectsLimitException.class,
                () -> PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(
                        provider,
                        WIDE_HIVE_GLOB,
                        List.of(),
                        pred,
                        () -> false,
                        4,
                        executor,
                        Integer.MAX_VALUE,
                        maxListed,
                        PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                        Integer.MAX_VALUE
                    )
                )
            );
            int later = enumeratedContaining(provider, "aws-account-id=000000000003");
            assertThat("later remaining dir must stop at the remaining listed trip cap, not the whole folder", later, lessThan(laterFiles));
        } finally {
            terminate(executor);
        }
    }

    /**
     * A later remaining dir's listObjects failure must not replace a truncated result from an earlier
     * slot. Sequential never opens that later dir after the trip object.
     */
    public void testParallelFinishLaterListFailureDoesNotReplaceTruncation() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        int maxListed = FINISH_CAP_FILES_PER_DAY + 3;
        int maxFiles = 100;

        ListingWalkHarness sequentialProvider = new ListingWalkHarness(finishCapTree());
        sequentialProvider.setFailListObjectsContaining("aws-account-id=000000000004");
        PartitionPruningWalk.WalkResult sequential = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalk(
                sequentialProvider,
                WIDE_HIVE_GLOB,
                List.of(),
                pred,
                () -> false,
                Integer.MAX_VALUE,
                maxListed,
                PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                maxFiles
            )
        );
        assertNotNull(sequential);
        assertTrue(sequential.truncated());

        ListingWalkHarness parallelProvider = new ListingWalkHarness(finishCapTree());
        CountDownLatch laterFailed = new CountDownLatch(1);
        parallelProvider.setFailListObjectsContaining("aws-account-id=000000000004");
        parallelProvider.setOnListObjectsExit(prefix -> {
            if (prefix.contains("aws-account-id=000000000004")) {
                laterFailed.countDown();
            }
        });
        parallelProvider.setDelayListObjectsContaining("aws-account-id=000000000002");
        parallelProvider.setListObjectsDelayNanos(() -> {
            awaitQuietly(laterFailed);
            return 0L;
        });
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            PartitionPruningWalk.WalkResult parallel = PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalkAsync(
                    parallelProvider,
                    WIDE_HIVE_GLOB,
                    List.of(),
                    pred,
                    () -> false,
                    4,
                    executor,
                    Integer.MAX_VALUE,
                    maxListed,
                    PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                    maxFiles
                )
            );
            assertEquals(sequential, parallel);
        } finally {
            terminate(executor);
        }
    }

    /**
     * A later remaining dir that fails while an earlier slot is still listing must stop issuing
     * listObjects past that failed slot. Sequential never opens the folder after the failure.
     * Concurrency 2 so account 4 starts only after account 3 releases its permit (and has set
     * {@code earliestFailedSlot}).
     */
    public void testParallelFinishDoesNotIssueListingsBeyondFailedSlot() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        ListingWalkHarness provider = new ListingWalkHarness(finishCapLinearTree());
        provider.setFailListObjectsContaining("aws-account-id=000000000003");
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            Exception thrown = expectThrows(
                Exception.class,
                () -> PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(
                        provider,
                        WIDE_HIVE_GLOB,
                        List.of(),
                        pred,
                        () -> false,
                        2,
                        executor,
                        Integer.MAX_VALUE,
                        Integer.MAX_VALUE,
                        PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
                        Integer.MAX_VALUE
                    )
                )
            );
            Throwable io = thrown instanceof IOException ? thrown : ExceptionsHelper.unwrap(thrown, IOException.class);
            assertNotNull("expected injected listing failure, got " + thrown, io);
            assertEquals("injected listing failure", io.getMessage());
            assertFalse(
                "must not list remaining dirs after an earlier failed slot",
                listedObjectsContaining(provider, "aws-account-id=000000000004")
            );
        } finally {
            terminate(executor);
        }
    }

    public void testParallelFinishUnavailableFailsClosed() throws Exception {
        FolderRangePredicate pred = folderRange(List.of(window(WIDE_HIVE_DAY_START, WIDE_HIVE_DAY_END)), DAY_SPEC);
        String failFragment = "aws-account-id=000000000002";
        String prefixListing = WIDE_HIVE_PREFIX + "/";

        ListingWalkHarness sequential = new ListingWalkHarness(wideHiveTree());
        sequential.setFailListObjectsContaining(failFragment);
        sequential.setFailListObjectsUnavailable(true);
        Exception sync = expectThrows(
            Exception.class,
            () -> PartitionPruningWalk.withFinishMode(
                PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                () -> tryWalk(sequential, WIDE_HIVE_GLOB, List.of(), pred, () -> false)
            )
        );
        assertFinishUnavailableWithoutFlatListing(sync, sequential, prefixListing);

        ListingWalkHarness parallel = new ListingWalkHarness(wideHiveTree());
        parallel.setFailListObjectsContaining(failFragment);
        parallel.setFailListObjectsUnavailable(true);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            Exception async = expectThrows(
                Exception.class,
                () -> PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(parallel, WIDE_HIVE_GLOB, List.of(), pred, () -> false, 4, executor)
                )
            );
            assertFinishUnavailableWithoutFlatListing(async, parallel, prefixListing);
        } finally {
            terminate(executor);
        }
    }

    private void assertListenerCompletesOnce(Executor executor) throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(fieldShapedTree());
        List<Expression> filters = List.of(window(LAST_DAY, NOW));
        FolderRangePredicate pred = folderRange(filters, DAY_SPEC);
        AtomicInteger completions = new AtomicInteger();
        ActionListener<PartitionPruningWalk.WalkResult> listener = new ActionListener<>() {
            @Override
            public void onResponse(PartitionPruningWalk.WalkResult walk) {
                completions.incrementAndGet();
                throw new RuntimeException("downstream onResponse");
            }

            @Override
            public void onFailure(Exception e) {
                completions.incrementAndGet();
            }
        };
        try {
            startWalkAsync(
                provider,
                LOGS_GLOB,
                listingHints(filters, DAY_SPEC),
                pred,
                () -> false,
                1,
                executor,
                listener,
                Integer.MAX_VALUE,
                PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
            );
            fail("throwing onResponse should surface to the caller on the sequential path");
        } catch (AssertionError e) {
            // ActionListener.completeWith asserts when onResponse throws.
            assertTrue(e.getMessage(), e.getMessage().contains("downstream onResponse"));
        } catch (RuntimeException e) {
            assertEquals("downstream onResponse", e.getMessage());
        }
        assertEquals("throwing onResponse must not also complete onFailure", 1, completions.get());
    }

    private void assertParallelWalkMatchesSequential(
        List<StorageEntry> tree,
        List<Expression> filters,
        PartitionSpec spec,
        int expectedListings,
        int iterations
    ) throws Exception {
        FolderRangePredicate pred = folderRange(filters, spec);
        ListingWalkHarness sequentialProvider = new ListingWalkHarness(tree);
        PartitionPruningWalk.WalkResult sequential = PartitionPruningWalk.withFinishMode(
            PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
            () -> tryWalk(sequentialProvider, WIDE_HIVE_GLOB, List.of(), pred, () -> false)
        );
        assertNotNull(sequential);
        assertEquals(expectedListings, sequentialProvider.listChildrenRequests());

        ThreadPool threadPool = new TestThreadPool(getTestName());
        try {
            for (int i = 0; i < iterations; i++) {
                ListingWalkHarness parallelProvider = new ListingWalkHarness(tree);
                parallelProvider.setListChildrenDelayNanos(() -> TimeUnit.MILLISECONDS.toNanos(randomIntBetween(0, 1)));
                parallelProvider.setListObjectsDelayNanos(() -> TimeUnit.MILLISECONDS.toNanos(randomIntBetween(0, 1)));
                int concurrency = randomIntBetween(2, 16);
                PartitionPruningWalk.WalkResult parallel = PartitionPruningWalk.withFinishMode(
                    PartitionPruningWalk.FinishMode.ALWAYS_FINISH,
                    () -> tryWalkAsync(parallelProvider, WIDE_HIVE_GLOB, List.of(), pred, () -> false, concurrency, threadPool.generic())
                );
                assertEquals(sequential, parallel);
                assertEquals(expectedListings, parallelProvider.listChildrenRequests());
                assertEquals(sequentialProvider.listObjectPages(), parallelProvider.listObjectPages());
            }
        } finally {
            terminate(threadPool);
        }
    }

    private static void assertFinishUnavailableWithoutFlatListing(Exception thrown, ListingWalkHarness provider, String prefixListing) {
        Throwable unavailable = thrown instanceof ExternalUnavailableException
            ? thrown
            : ExceptionsHelper.unwrap(thrown, ExternalUnavailableException.class);
        assertNotNull("expected ExternalUnavailableException, got " + thrown, unavailable);
        assertFalse("failed finish must not prefix-list the dataset", provider.listedPrefixes().contains(prefixListing));
        assertThat(provider.listObjectsRequests(), greaterThan(1));
        assertEquals(0, provider.listObjectsInFlight());
    }

    /**
     * Four VPC prefixes, same glob as {@link ListingWalkHarness#wideHiveTree()}, placeholders first under
     * each matching day so a raw-entry listing cap never reaches the trip file.
     */
    private static List<StorageEntry> finishCapTree() {
        return finishCapTree(FINISH_CAP_FILES_PER_DAY);
    }

    private static List<StorageEntry> finishCapTree(int laterFiles) {
        List<StorageEntry> entries = new ArrayList<>();
        for (int a = 1; a <= FINISH_CAP_ACCOUNTS; a++) {
            String prefix = WIDE_HIVE_PREFIX
                + "/aws-account-id="
                + String.format(Locale.ROOT, "%012d", a)
                + "/aws-service=vpcflowlogs/aws-region=us-east-1";
            String day = prefix + "/year=2026/month=06/day=01";
            entries.add(ListingWalkHarness.entry(day + "/"));
            int files = a == 1 ? FINISH_CAP_FILES_PER_DAY : laterFiles;
            int n = 0;
            for (int hour = 0; hour < 2 && n < files; hour++) {
                String hourFolder = day + "/hour=" + String.format(Locale.ROOT, "%02d", hour);
                entries.add(ListingWalkHarness.entry(hourFolder + "/"));
                int perHour = hour == 0 ? Math.min(2, files) : files - n;
                for (int f = 0; f < perHour; f++) {
                    entries.add(ListingWalkHarness.entry(hourFolder + "/f-" + f + ".parquet"));
                    n++;
                }
            }
            while (n < files) {
                entries.add(ListingWalkHarness.entry(day + "/hour=01/f-" + n + ".parquet"));
                n++;
            }
            entries.add(ListingWalkHarness.entry(prefix + "/year=2026/month=06/day=02/hour=00/f-0.parquet"));
            entries.add(ListingWalkHarness.entry(prefix + "/year=2026/month=07/day=01/hour=00/f-0.parquet"));
        }
        return entries;
    }

    /**
     * Four accounts, one matching day, one hour each. Remaining finish dirs are accounts 2, 3, 4 in
     * that order so concurrency 2 occupies 2 then 3; 4 starts only after 3 releases its permit.
     */
    private static List<StorageEntry> finishCapLinearTree() {
        List<StorageEntry> entries = new ArrayList<>();
        for (int a = 1; a <= FINISH_CAP_ACCOUNTS; a++) {
            String prefix = WIDE_HIVE_PREFIX
                + "/aws-account-id="
                + String.format(Locale.ROOT, "%012d", a)
                + "/aws-service=vpcflowlogs/aws-region=us-east-1";
            String hour = prefix + "/year=2026/month=06/day=01/hour=00";
            entries.add(ListingWalkHarness.entry(hour + "/"));
            entries.add(ListingWalkHarness.entry(hour + "/f-0.parquet"));
            entries.add(ListingWalkHarness.entry(prefix + "/year=2026/month=06/day=02/hour=00/f-0.parquet"));
            entries.add(ListingWalkHarness.entry(prefix + "/year=2026/month=07/day=01/hour=00/f-0.parquet"));
        }
        return entries;
    }

    private static void assertFinishFailureWithoutFlatListing(Exception thrown, ListingWalkHarness provider, String prefixListing) {
        Throwable io = thrown instanceof IOException ? thrown : ExceptionsHelper.unwrap(thrown, IOException.class);
        assertNotNull("expected IOException, got " + thrown, io);
        assertEquals("injected listing failure", io.getMessage());
        assertFalse("failed finish must not prefix-list the dataset", provider.listedPrefixes().contains(prefixListing));
        assertThat(provider.listObjectsRequests(), greaterThan(1));
        assertEquals(0, provider.listObjectsInFlight());
    }

    private static void assertInjectedListingFailureWithoutFlatListing(CheckedRunnable<Exception> walk, ListingWalkHarness provider) {
        Exception thrown = expectThrows(Exception.class, walk::run);
        Throwable io = thrown instanceof IOException ? thrown : ExceptionsHelper.unwrap(thrown, IOException.class);
        assertNotNull("expected IOException, got " + thrown, io);
        assertEquals("injected listing failure", io.getMessage());
        assertEquals(0, provider.listObjectPages());
    }

    public void testDeclaredTypesSkipPeeksSequentialAndAsync() throws Exception {
        List<StorageEntry> tree = declaredPeekTree(true);
        String keyedHiveGlob = "s3://bucket/logs/year=*/month=*/*.csv";
        List<PartitionFilterHint> hints = List.of(
            new PartitionFilterHint("year", Operator.EQUALS, List.of(2025)),
            new PartitionFilterHint("status", Operator.EQUALS, List.of("ok"))
        );
        List<String> expectedHive = List.of("s3://bucket/logs/year=2025/month=01/f.csv", "s3://bucket/logs/year=2025/month=06/f.csv");
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (DataType declaredType : List.of(DataType.KEYWORD, DataType.INTEGER)) {
                Map<String, DataType> declaredTypes = Map.of("month", declaredType);
                assertDeclaredPeekWalk(tree, keyedHiveGlob, hints, null, declaredTypes, expectedHive, "month", declaredType, 2, executor);

                ListingWalkHarness expanded = new ListingWalkHarness(tree);
                Map<String, Object> config = Map.of(
                    PartitionConfig.CONFIG_PARTITIONING_DETECTION,
                    "hive",
                    PartitionConfig.CONFIG_PARTITION_TYPES,
                    "month:" + declaredType.typeName()
                );
                FileList files = expand(expanded, keyedHiveGlob, hints, Integer.MAX_VALUE, config);
                assertEquals(2, files.fileCount());
                assertEquals(2, expanded.listChildrenRequests());
                assertFalse(expanded.listedPrefixes().contains("s3://bucket/logs/"));
                assertEquals(declaredType, files.partitionMetadata().partitionColumns().get("month"));
            }
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        }
    }

    public void testDeclaredTypesSkipPeeksExclusionAndSafetyGuards() throws Exception {
        List<StorageEntry> hiveTree = declaredPeekTree(true);
        String unkeyedGlob = "s3://bucket/logs/*/*/*.csv";
        String keyedHiveGlob = "s3://bucket/logs/year=*/month=*/*.csv";
        List<PartitionFilterHint> hints = List.of(
            new PartitionFilterHint("year", Operator.EQUALS, List.of(2025)),
            new PartitionFilterHint("status", Operator.EQUALS, List.of("ok"))
        );
        List<String> expectedHive = List.of("s3://bucket/logs/year=2025/month=01/f.csv", "s3://bucket/logs/year=2025/month=06/f.csv");
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            // 1. Reordered-key unkeyed Hive (**/*.csv) and keyed Hive with a later unpinned segment (year=*/month=*/*/*.csv)
            // cannot skip peeks: year=2022/region=abc forces KEYWORD for region via flat fallback.
            Map<String, Object> monthIntConfig = Map.of(
                PartitionConfig.CONFIG_PARTITIONING_DETECTION,
                "hive",
                PartitionConfig.CONFIG_PARTITION_TYPES,
                "month:integer"
            );
            List<StorageEntry> reorderedTree = List.of(
                ListingWalkHarness.entry("s3://bucket/logs/year=2022/region=abc/month=1/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/month=1/region=7/f.csv")
            );
            assertReorderedExpansionKeepsKeywordRegion(reorderedTree, "s3://bucket/logs/" + "**/*.csv", hints, monthIntConfig, executor);

            List<StorageEntry> laterUnpinnedTree = List.of(
                ListingWalkHarness.entry("s3://bucket/logs/year=2022/region=abc/month=1/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2022/month=1/region=abc/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/month=1/region=7/f.csv")
            );
            assertReorderedExpansionKeepsKeywordRegion(
                laterUnpinnedTree,
                "s3://bucket/logs/year=*/month=*/*/*.csv",
                hints,
                monthIntConfig,
                executor
            );

            List<StorageEntry> earlierUnpinnedTree = List.of(
                ListingWalkHarness.entry("s3://bucket/logs/year=2022/zone=2/region=abc/month=1/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/noise=1/_SUCCESS"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/region=7/zone=1/region=abc/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/region=7/zone=2/month=1/f.csv")
            );
            List<PartitionFilterHint> r3Hints = List.of(
                new PartitionFilterHint("year", Operator.EQUALS, List.of(2025)),
                new PartitionFilterHint("noise", Operator.EQUALS, List.of(1)),
                new PartitionFilterHint("zone", Operator.EQUALS, List.of(2)),
                new PartitionFilterHint("status", Operator.EQUALS, List.of("ok"))
            );
            assertReorderedExpansionKeepsKeywordRegion(
                earlierUnpinnedTree,
                "s3://bucket/logs/year=*/*/*/month=*/*.csv",
                r3Hints,
                monthIntConfig,
                executor
            );

            // 2. Mixed current level (declared "month" + inferred "region" at walkLevel 1) must still run peeks.
            List<StorageEntry> mixedLevelTree = List.of(
                ListingWalkHarness.entry("s3://bucket/logs/year=2022/month=01/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2023/month=02/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/month=01/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/region=abc/f.csv")
            );
            Map<String, DataType> monthDeclared = Map.of("month", DataType.INTEGER);
            ListingWalkHarness mixedSeq = new ListingWalkHarness(mixedLevelTree);
            assertNotNull(tryWalk(mixedSeq, keyedHiveGlob, hints, null, monthDeclared));
            assertEquals(4, mixedSeq.listChildrenRequests());
            ListingWalkHarness mixedAsync = new ListingWalkHarness(mixedLevelTree);
            assertNotNull(tryWalkAsync(mixedAsync, keyedHiveGlob, hints, null, monthDeclared, 4, executor));
            assertEquals(4, mixedAsync.listChildrenRequests());

            ListingWalkHarness braceFile = new ListingWalkHarness(hiveTree);
            assertNotNull(tryWalk(braceFile, "s3://bucket/logs/year=*/month=*/*.{csv,json}", hints, null, monthDeclared));
            assertEquals(5, braceFile.listChildrenRequests());

            List<StorageEntry> dottedKeyTree = List.of(
                ListingWalkHarness.entry("s3://bucket/logs/year=2022/month=abc/tag.foo=a/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2023/month=01/tag.foo=b/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2024/month=06/tag.foo=c/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/month=01/tag.foo=d/f.csv"),
                ListingWalkHarness.entry("s3://bucket/logs/year=2025/month=06/tag.foo=e/f.csv")
            );
            String dottedKeyGlob = "s3://bucket/logs/year=*/month=*/tag.foo=*/*.csv";
            List<String> expectedDottedKey = List.of(
                "s3://bucket/logs/year=2025/month=01/tag.foo=d/f.csv",
                "s3://bucket/logs/year=2025/month=06/tag.foo=e/f.csv"
            );
            assertDeclaredPeekWalk(
                dottedKeyTree,
                dottedKeyGlob,
                hints,
                null,
                monthDeclared,
                expectedDottedKey,
                "month",
                DataType.INTEGER,
                5,
                executor
            );

            // 3. Partial declaration (only parent "year" declared) and empty declaredTypes must still peek child level.
            Map<String, DataType> partial = Map.of("year", DataType.INTEGER);
            assertDeclaredPeekWalk(hiveTree, keyedHiveGlob, hints, null, partial, expectedHive, "month", DataType.KEYWORD, 5, executor);

            ListingWalkHarness emptySeq = new ListingWalkHarness(hiveTree);
            PartitionPruningWalk.WalkResult emptySeqResult = tryWalk(emptySeq, keyedHiveGlob, hints, null, Map.of());
            assertEquals(5, emptySeq.listChildrenRequests());
            assertEquals(DataType.KEYWORD, emptySeqResult.columnFullTypes().get("month"));

            ListingWalkHarness emptyExpand = new ListingWalkHarness(hiveTree);
            FileList widenedFiles = expand(emptyExpand, "s3://bucket/logs/" + "**/*.csv", hints, Integer.MAX_VALUE);
            assertEquals(5, widenedFiles.fileCount());
            assertTrue(emptyExpand.listedPrefixes().contains("s3://bucket/logs/"));
            assertEquals(DataType.KEYWORD, widenedFiles.partitionMetadata().partitionColumns().get("month"));

            // 4. Template layout with declaredTypes covering child placeholder skips peeks; partial still peeks.
            List<StorageEntry> templateTree = declaredPeekTree(false);
            String template = "{year}/{month}";
            List<String> expectedTemplate = List.of("s3://bucket/logs/2025/01/f.csv", "s3://bucket/logs/2025/06/f.csv");
            for (DataType declaredType : List.of(DataType.KEYWORD, DataType.INTEGER)) {
                assertDeclaredPeekWalk(
                    templateTree,
                    unkeyedGlob,
                    hints,
                    template,
                    Map.of("month", declaredType),
                    expectedTemplate,
                    "month",
                    declaredType,
                    2,
                    executor
                );
            }
            ListingWalkHarness tplPartial = new ListingWalkHarness(templateTree);
            PartitionPruningWalk.WalkResult tplPartialResult = tryWalk(tplPartial, unkeyedGlob, hints, template, partial);
            assertEquals(DataType.KEYWORD, tplPartialResult.columnFullTypes().get("month"));
            assertEquals(5, tplPartial.listChildrenRequests());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
        }
    }

    private static void assertReorderedExpansionKeepsKeywordRegion(
        List<StorageEntry> tree,
        String glob,
        List<PartitionFilterHint> hints,
        Map<String, Object> config,
        Executor executor
    ) throws IOException {
        ListingWalkHarness seqHarness = new ListingWalkHarness(tree);
        FileList seqFiles = expand(seqHarness, glob, hints, Integer.MAX_VALUE, config);
        assertEquals(DataType.KEYWORD, seqFiles.partitionMetadata().partitionColumns().get("region"));
        assertEquals(DataType.INTEGER, seqFiles.partitionMetadata().partitionColumns().get("month"));
        assertTrue(seqHarness.listedPrefixes().contains("s3://bucket/logs/"));

        ListingWalkHarness asyncHarness = new ListingWalkHarness(tree);
        PlainActionFuture<FileList> asyncFuture = new PlainActionFuture<>();
        GlobExpander.expandAsync(
            glob,
            asyncHarness,
            hints,
            config,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            4,
            () -> false,
            executor,
            asyncFuture,
            null,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
        FileList asyncFiles = asyncFuture.actionGet();
        assertEquals(DataType.KEYWORD, asyncFiles.partitionMetadata().partitionColumns().get("region"));
        assertEquals(DataType.INTEGER, asyncFiles.partitionMetadata().partitionColumns().get("month"));
        assertTrue(asyncHarness.listedPrefixes().contains("s3://bucket/logs/"));
    }

    private static void assertDeclaredPeekWalk(
        List<StorageEntry> tree,
        String glob,
        List<PartitionFilterHint> hints,
        @Nullable String template,
        Map<String, DataType> declaredTypes,
        List<String> expectedPaths,
        String checkColumn,
        DataType expectedType,
        int expectedListChildren,
        Executor executor
    ) throws IOException {
        for (boolean async : new boolean[] { false, true }) {
            ListingWalkHarness provider = new ListingWalkHarness(tree);
            PartitionPruningWalk.WalkResult result = async
                ? tryWalkAsync(provider, glob, hints, template, declaredTypes, 4, executor)
                : tryWalk(provider, glob, hints, template, declaredTypes);
            assertNotNull(result);
            assertEquals(expectedPaths, pathsOf(result));
            assertEquals(expectedType, result.columnFullTypes().get(checkColumn));
            assertEquals(expectedListChildren, provider.listChildrenRequests());
            if (expectedListChildren == 2) {
                assertFalse(provider.childListedPrefixes().contains("s3://bucket/logs/year=2022/"));
                assertFalse(provider.childListedPrefixes().contains("s3://bucket/logs/year=2023/"));
                assertFalse(provider.childListedPrefixes().contains("s3://bucket/logs/year=2024/"));
            }
        }
    }

    private static List<StorageEntry> declaredPeekTree(boolean hive) {
        String y = hive ? "year=" : "";
        String m = hive ? "month=" : "";
        return List.of(
            ListingWalkHarness.entry("s3://bucket/logs/" + y + "2022/" + m + "abc/f.csv"),
            ListingWalkHarness.entry("s3://bucket/logs/" + y + "2023/" + m + "01/f.csv"),
            ListingWalkHarness.entry("s3://bucket/logs/" + y + "2024/" + m + "06/f.csv"),
            ListingWalkHarness.entry("s3://bucket/logs/" + y + "2025/" + m + "01/f.csv"),
            ListingWalkHarness.entry("s3://bucket/logs/" + y + "2025/" + m + "06/f.csv")
        );
    }

    public void testDiscoverSurvivorsLimitFloorsSparseFirstSurvivorInsteadOfFlattening() throws IOException {
        // 100 dirs (97 pruned + 3 surviving), each with 1 file (k=1 < MIN_FINISH_SAMPLE=12):
        // - unfloored: remaining=2, flat=ceil(100*1/1000)=1 -> gap=+1 (would flatten)
        // - floored: remaining=2, flat=ceil(100*12/1000)=2 -> gap=0 (stays paged)
        // Non-reducing LIMIT (allowSecondProbe == false) skips the second probe and must keep
        // floorPrefix = true so a tiny first survivor cannot flatten the wide prefix.
        List<StorageEntry> tree = new ArrayList<>(100);
        for (int i = 0; i < 100; i++) {
            tree.add(ListingWalkHarness.entry("s3://bucket/data/year=" + i + "/f-0.parquet"));
        }
        ListingWalkHarness harness = new ListingWalkHarness(tree);
        List<PartitionFilterHint> hints = List.of(new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(97L), false));
        GlobExpander.WalkSurvivors limitSurvivors = PartitionPruningWalk.discoverSurvivors(
            harness,
            StoragePath.of("s3://bucket/data/"),
            new GlobMatcher("year=*/*.parquet"),
            ExclusionConfig.fromConfig(null).compile(),
            hints,
            Integer.MAX_VALUE,
            "year=*/*.parquet",
            null,
            null,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            () -> false,
            null,
            Map.of("year", DataType.LONG),
            Integer.MAX_VALUE,
            null,
            PlanningMemory.NONE,
            false
        );
        try {
            assertNotNull(limitSurvivors);
            assertFalse(
                "LIMIT scan must keep floorPrefix=true rather than flatten on sparse first survivor",
                limitSurvivors.flattenFallback()
            );
            assertEquals(3, limitSurvivors.survivingDirs().size());
            assertEquals("second probe must not run under non-reducing LIMIT", -1, limitSurvivors.secondProbedDirIndex());
        } finally {
            if (limitSurvivors != null) {
                limitSurvivors.close();
            }
        }
    }

    private static PartitionPruningWalk.WalkResult tryWalk(
        ListingWalkHarness provider,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled
    ) throws IOException {
        return tryWalk(provider, LOGS_GLOB, hints, pred, cancelled);
    }

    private static PartitionPruningWalk.WalkResult tryWalk(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled
    ) throws IOException {
        return tryWalk(provider, glob, hints, pred, cancelled, Integer.MAX_VALUE, PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS);
    }

    private static PartitionPruningWalk.WalkResult tryWalk(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int maxDiscoveredFiles,
        int maxDirectoryListings
    ) throws IOException {
        return tryWalk(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            maxDiscoveredFiles,
            Integer.MAX_VALUE,
            maxDirectoryListings,
            Integer.MAX_VALUE
        );
    }

    private static PartitionPruningWalk.WalkResult tryWalk(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int maxDiscoveredFiles,
        int maxListedObjects,
        int maxDirectoryListings,
        int maxFiles
    ) throws IOException {
        return tryWalk(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            maxDiscoveredFiles,
            maxListedObjects,
            maxDirectoryListings,
            maxFiles,
            null,
            Map.of()
        );
    }

    private static PartitionPruningWalk.WalkResult tryWalk(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes
    ) throws IOException {
        return tryWalk(
            provider,
            glob,
            hints,
            null,
            () -> false,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            Integer.MAX_VALUE,
            pathTemplate,
            declaredTypes
        );
    }

    private static PartitionPruningWalk.WalkResult tryWalk(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int maxDiscoveredFiles,
        int maxListedObjects,
        int maxDirectoryListings,
        int maxFiles,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes
    ) throws IOException {
        StoragePath globPath = StoragePath.of(glob);
        return PartitionPruningWalk.tryWalk(
            provider,
            globPath.patternPrefix(),
            new GlobMatcher(globPath.globPart()),
            ExclusionConfig.fromConfig(null).compile(),
            hints,
            maxDiscoveredFiles,
            globPath.globPart(),
            pred,
            null,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            pathTemplate,
            declaredTypes,
            maxFiles,
            null
        );
    }

    private static PartitionPruningWalk.WalkResult tryWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes,
        int concurrency,
        Executor executor
    ) {
        PlainActionFuture<PartitionPruningWalk.WalkResult> future = new PlainActionFuture<>();
        startWalkAsync(
            provider,
            glob,
            hints,
            null,
            () -> false,
            concurrency,
            executor,
            future,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            Integer.MAX_VALUE,
            pathTemplate,
            declaredTypes
        );
        return future.actionGet();
    }

    private static PartitionPruningWalk.WalkResult tryWalkAsync(
        ListingWalkHarness provider,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor
    ) {
        return tryWalkAsync(provider, LOGS_GLOB, hints, pred, cancelled, concurrency, executor);
    }

    private static PartitionPruningWalk.WalkResult tryWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor
    ) {
        return tryWalkAsync(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            concurrency,
            executor,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS
        );
    }

    private static PartitionPruningWalk.WalkResult tryWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        int maxDiscoveredFiles,
        int maxDirectoryListings
    ) {
        return tryWalkAsync(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            concurrency,
            executor,
            maxDiscoveredFiles,
            Integer.MAX_VALUE,
            maxDirectoryListings,
            Integer.MAX_VALUE
        );
    }

    private static PartitionPruningWalk.WalkResult tryWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        int maxDiscoveredFiles,
        int maxListedObjects,
        int maxDirectoryListings,
        int maxFiles
    ) {
        PlainActionFuture<PartitionPruningWalk.WalkResult> future = new PlainActionFuture<>();
        startWalkAsync(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            concurrency,
            executor,
            future,
            maxDiscoveredFiles,
            maxListedObjects,
            maxDirectoryListings,
            maxFiles
        );
        return future.actionGet();
    }

    private static void startWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<PartitionPruningWalk.WalkResult> listener
    ) {
        startWalkAsync(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            concurrency,
            executor,
            listener,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            Integer.MAX_VALUE
        );
    }

    private static void startWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<PartitionPruningWalk.WalkResult> listener,
        int maxDiscoveredFiles,
        int maxDirectoryListings
    ) {
        startWalkAsync(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            concurrency,
            executor,
            listener,
            maxDiscoveredFiles,
            Integer.MAX_VALUE,
            maxDirectoryListings,
            Integer.MAX_VALUE
        );
    }

    private static void startWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<PartitionPruningWalk.WalkResult> listener,
        int maxDiscoveredFiles,
        int maxListedObjects,
        int maxDirectoryListings,
        int maxFiles
    ) {
        startWalkAsync(
            provider,
            glob,
            hints,
            pred,
            cancelled,
            concurrency,
            executor,
            listener,
            maxDiscoveredFiles,
            maxListedObjects,
            maxDirectoryListings,
            maxFiles,
            null,
            Map.of()
        );
    }

    private static void startWalkAsync(
        ListingWalkHarness provider,
        String glob,
        List<PartitionFilterHint> hints,
        FolderRangePredicate pred,
        BooleanSupplier cancelled,
        int concurrency,
        Executor executor,
        ActionListener<PartitionPruningWalk.WalkResult> listener,
        int maxDiscoveredFiles,
        int maxListedObjects,
        int maxDirectoryListings,
        int maxFiles,
        @Nullable String pathTemplate,
        Map<String, DataType> declaredTypes
    ) {
        StoragePath globPath = StoragePath.of(glob);
        PartitionPruningWalk.tryWalkAsync(
            provider,
            globPath.patternPrefix(),
            new GlobMatcher(globPath.globPart()),
            ExclusionConfig.fromConfig(null).compile(),
            hints,
            maxDiscoveredFiles,
            globPath.globPart(),
            pred,
            null,
            maxListedObjects,
            maxDirectoryListings,
            cancelled,
            concurrency,
            executor,
            listener,
            pathTemplate,
            declaredTypes,
            maxFiles,
            null
        );
    }

    private static boolean listedObjectsContaining(ListingWalkHarness provider, String fragment) {
        for (String prefix : provider.listedPrefixes()) {
            if (prefix.contains(fragment)) {
                return true;
            }
        }
        return false;
    }

    private static int enumeratedContaining(ListingWalkHarness provider, String fragment) {
        int n = 0;
        for (String path : provider.enumeratedFiles) {
            if (path.contains(fragment)) {
                n++;
            }
        }
        return n;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            if (latch.await(30, TimeUnit.SECONDS) == false) {
                throw new AssertionError("timed out waiting for peek latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted waiting for peek latch", e);
        }
    }

    private static int julyDayPeekCount(ListingWalkHarness provider) {
        int n = 0;
        for (String prefix : provider.childListedPrefixes()) {
            if (prefix.contains("/month=07/day=")) {
                n++;
            }
        }
        return n;
    }

    private static List<String> pathsOf(PartitionPruningWalk.WalkResult result) {
        List<String> paths = new ArrayList<>(result.matched().size());
        for (StorageEntry entry : result.matched()) {
            paths.add(entry.path().toString());
        }
        return paths;
    }

    private static Expression window(Instant start, Instant end) {
        return new And(SRC, gte(start), lt(end));
    }

    private static Expression gte(Instant start) {
        return new GreaterThanOrEqual(SRC, timestamp(), new Literal(SRC, start.toEpochMilli(), DataType.DATETIME));
    }

    private static Expression lt(Instant end) {
        return new LessThan(SRC, timestamp(), new Literal(SRC, end.toEpochMilli(), DataType.DATETIME));
    }

    private static FieldAttribute timestamp() {
        return new FieldAttribute(
            SRC,
            "@timestamp",
            new EsField("@timestamp", DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
    }

    public void testDiscoverSurvivorsDefersProbeWhenSlotZeroUnshapedUnderLimit() throws Exception {
        // Slot 0 is an unshaped _temporary directory; non-reducing LIMIT (allowSecondProbe=false) must defer
        // the cost probe instead of LISTing the shaped year=2025 survivor before demand reaches it.
        List<StorageEntry> files = List.of(
            ListingWalkHarness.entry("s3://bucket/logs/_temporary/junk.csv"),
            ListingWalkHarness.entry("s3://bucket/logs/year=2024/drop.csv"),
            ListingWalkHarness.entry("s3://bucket/logs/year=2025/a.csv"),
            ListingWalkHarness.entry("s3://bucket/logs/year=2026/b.csv")
        );
        List<String> pageListedDirs = new ArrayList<>();
        ListingWalkHarness base = new ListingWalkHarness(files, 1000);
        StorageProvider provider = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return base;
            }

            @Override
            public void close() throws IOException {
                base.close();
            }

            @Override
            public StorageProvider.ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, String token)
                throws IOException {
                pageListedDirs.add(dir.path());
                return base.listObjectsPage(dir, namePrefix, recursive, token);
            }
        };
        List<PartitionFilterHint> hints = List.of(new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(2025)));
        GlobExpander.WalkSurvivors discovery = PartitionPruningWalk.discoverSurvivors(
            provider,
            StoragePath.of("s3://bucket/logs/"),
            new GlobMatcher("**/*.csv"),
            ExclusionConfig.fromConfig(null).compile(),
            hints,
            Integer.MAX_VALUE,
            "**/*.csv",
            null,
            null,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            () -> false,
            null,
            Map.of("year", DataType.INTEGER),
            Integer.MAX_VALUE,
            null,
            null,
            PlanningMemory.NONE,
            false
        );
        assertNotNull(discovery);
        assertFalse(discovery.flattenFallback());
        assertEquals(-1, discovery.probedDirIndex());
        assertEquals(-1, discovery.secondProbedDirIndex());
        assertTrue("non-reducing LIMIT must not probe any survivor dir, got " + pageListedDirs, pageListedDirs.isEmpty());
        Releasables.close(discovery);
    }

    public void testDiscoverSurvivorsShortSecondPageWithTokenKeepsFloor() throws Exception {
        // 100 dirs (97 pruned + 3 surviving): survivor 0 returns 1 obj (complete), survivor 1 returns 2 objs
        // with a non-null continuation token. Non-null token must keep floorPrefix=true so discovery stays paged.
        List<StorageEntry> files = new ArrayList<>();
        for (int y = 1900; y < 1997; y++) {
            files.add(ListingWalkHarness.entry("s3://bucket/logs/year=" + y + "/drop.csv"));
        }
        files.add(ListingWalkHarness.entry("s3://bucket/logs/year=2025/a.csv"));
        files.add(ListingWalkHarness.entry("s3://bucket/logs/year=2026/b0.csv"));
        files.add(ListingWalkHarness.entry("s3://bucket/logs/year=2026/b1.csv"));
        files.add(ListingWalkHarness.entry("s3://bucket/logs/year=2026/b2.csv"));
        files.add(ListingWalkHarness.entry("s3://bucket/logs/year=2027/c.csv"));

        ListingWalkHarness base = new ListingWalkHarness(files, 1000);
        StorageProvider provider = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return base;
            }

            @Override
            public void close() throws IOException {
                base.close();
            }

            @Override
            public StorageProvider.ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, String token)
                throws IOException {
                if (dir.path().contains("year=2026") && token == null) {
                    return new StorageProvider.ListingPage(
                        List.of(
                            ListingWalkHarness.entry("s3://bucket/logs/year=2026/b0.csv"),
                            ListingWalkHarness.entry("s3://bucket/logs/year=2026/b1.csv")
                        ),
                        "more-token"
                    );
                }
                return base.listObjectsPage(dir, namePrefix, recursive, token);
            }
        };
        List<PartitionFilterHint> hints = List.of(new PartitionFilterHint("year", Operator.GREATER_THAN_OR_EQUAL, List.of(2025)));
        GlobExpander.WalkSurvivors discovery = PartitionPruningWalk.discoverSurvivors(
            provider,
            StoragePath.of("s3://bucket/logs/"),
            new GlobMatcher("**/*.csv"),
            ExclusionConfig.fromConfig(null).compile(),
            hints,
            Integer.MAX_VALUE,
            "**/*.csv",
            null,
            null,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            () -> false,
            null,
            Map.of("year", DataType.INTEGER),
            Integer.MAX_VALUE,
            null,
            null,
            PlanningMemory.NONE,
            true
        );
        assertNotNull(discovery);
        assertFalse("short second probe with continuation token must keep floorPrefix and stay paged", discovery.flattenFallback());
        assertEquals(3, discovery.survivingDirs().size());
        assertEquals("more-token", discovery.secondProbedPage().nextToken());
        Releasables.close(discovery);
    }

    public void testCompositeFolderRangePruningStrayBadAndInferenceAnchorParent() throws Exception {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/logs/dt=2026-08-28/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/logs/dt=2026-08-29/b.parquet"),
            ListingWalkHarness.entry("s3://bucket/logs/dt=2026-08-30/c.parquet"),
            ListingWalkHarness.entry("s3://bucket/logs/dt=bad/d.parquet"),
            ListingWalkHarness.entry("s3://bucket/logs/_temporary/e.parquet")
        );
        ListingWalkHarness provider = new ListingWalkHarness(tree);
        PartitionSpec spec = PartitionSpec.parse("year(@timestamp), month(@timestamp), day(@timestamp)");
        FolderRangePredicate pred = folderRange(
            List.of(window(Instant.parse("2026-08-29T00:00:00Z"), Instant.parse("2026-08-30T00:00:00Z"))),
            spec
        );
        PartitionPruningWalk.WalkResult result = tryWalk(
            provider,
            "s3://bucket/logs/dt=*/*.parquet",
            List.of(),
            pred,
            () -> false,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            Integer.MAX_VALUE,
            "dt={year}-{month}-{day}",
            Map.of()
        );
        assertNotNull(result);
        // dt=2026-08-28 and dt=2026-08-30 are pruned; dt=2026-08-29 matches; dt=bad is kept as safe superset;
        // _temporary does not match dt=* and is skipped.
        assertEquals(Set.of("s3://bucket/logs/dt=2026-08-29/b.parquet", "s3://bucket/logs/dt=bad/d.parquet"), Set.copyOf(pathsOf(result)));

        // inferenceAnchorParent ignores dt=* prefix splice and anchors at the non-wildcard spliced level.
        var layout = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/data/"),
            "us-east-1/dt=*/*.parquet",
            "{region}/dt={year}-{month}-{day}"
        );
        StoragePath anchor = GlobExpander.inferenceAnchorParent(
            "s3://bucket/data/*/*/*.parquet",
            "s3://bucket/data/us-east-1/dt=*/*.parquet",
            layout
        );
        assertEquals(StoragePath.of("s3://bucket/data/"), anchor);
    }

    public void testCompositeCanSkipDeclaredPeeksRequiresAllCompositeColumns() throws Exception {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/logs/eu/dt=2026-08-bad/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/logs/us/dt=2026-08-29/b.parquet")
        );
        String glob = "s3://bucket/logs/*/*/*.parquet";
        String template = "{region}/dt={year}-{month}-{day}";
        List<PartitionFilterHint> hints = List.of(
            new PartitionFilterHint("region", Operator.EQUALS, List.of("us")),
            new PartitionFilterHint("year", Operator.EQUALS, List.of(2026))
        );

        // Missing 'day' in declaredTypes -> cannot skip peeks on pruned 'eu' (root + us + peek(eu) = 3)
        ListingWalkHarness partialProvider = new ListingWalkHarness(tree);
        tryWalk(
            partialProvider,
            glob,
            hints,
            template,
            Map.of("region", DataType.KEYWORD, "year", DataType.INTEGER, "month", DataType.INTEGER)
        );
        assertEquals(3, partialProvider.listChildrenRequests());

        // All composite columns declared -> skips peek into pruned 'eu' (root + us = 2)
        ListingWalkHarness fullProvider = new ListingWalkHarness(tree);
        tryWalk(
            fullProvider,
            glob,
            hints,
            template,
            Map.of("region", DataType.KEYWORD, "year", DataType.INTEGER, "month", DataType.INTEGER, "day", DataType.INTEGER)
        );
        assertEquals(2, fullProvider.listChildrenRequests());
    }

    public void testAwsWafMinuteTemplateAndCompositePruning() throws Exception {
        PartitionSpec spec = PartitionSpec.parse(
            "year(@timestamp), month(@timestamp), day(@timestamp), hour(@timestamp), minute(@timestamp)"
        );
        Instant start = Instant.parse("2026-10-13T14:00:00Z");
        Instant end = Instant.parse("2026-10-13T14:10:00Z");
        List<PartitionFilterHint> hints = spec.projectListingHints(
            List.of(
                new PartitionFilterHint("@timestamp", Operator.GREATER_THAN_OR_EQUAL, List.of(start)),
                new PartitionFilterHint("@timestamp", Operator.LESS_THAN, List.of(end))
            )
        );
        FolderRangePredicate pred = folderRange(List.of(window(start, end)), spec);

        // AWS WAF layout with zero-padded minute folders.
        List<StorageEntry> wafTree = List.of(
            ListingWalkHarness.entry("s3://bucket/AWSLogs/123456/WAFLogs/us-east-1/my-acl/2026/10/13/14/00/a.log.gz"),
            ListingWalkHarness.entry("s3://bucket/AWSLogs/123456/WAFLogs/us-east-1/my-acl/2026/10/13/14/09/b.log.gz"),
            ListingWalkHarness.entry("s3://bucket/AWSLogs/123456/WAFLogs/us-east-1/my-acl/2026/10/13/14/10/c.log.gz"),
            ListingWalkHarness.entry("s3://bucket/AWSLogs/123456/WAFLogs/us-east-1/my-acl/2026/10/13/15/00/d.log.gz")
        );
        ListingWalkHarness wafProvider = new ListingWalkHarness(wafTree);
        PartitionPruningWalk.WalkResult wafResult = tryWalk(
            wafProvider,
            "s3://bucket/AWSLogs/123456/WAFLogs/us-east-1/my-acl/*/*/*/*/*/*.log.gz",
            hints,
            pred,
            () -> false,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            Integer.MAX_VALUE,
            "{year}/{month}/{day}/{hour}/{minute}",
            Map.of()
        );
        assertNotNull(wafResult);
        assertEquals(
            Set.of(
                "s3://bucket/AWSLogs/123456/WAFLogs/us-east-1/my-acl/2026/10/13/14/00/a.log.gz",
                "s3://bucket/AWSLogs/123456/WAFLogs/us-east-1/my-acl/2026/10/13/14/09/b.log.gz"
            ),
            Set.copyOf(pathsOf(wafResult))
        );

        // Composite template {year}-{month}-{day}/{hour}-{minute}.
        List<StorageEntry> compositeTree = List.of(
            ListingWalkHarness.entry("s3://bucket/logs/2026-10-13/14-00/a.log.gz"),
            ListingWalkHarness.entry("s3://bucket/logs/2026-10-13/14-09/b.log.gz"),
            ListingWalkHarness.entry("s3://bucket/logs/2026-10-13/14-10/c.log.gz")
        );
        ListingWalkHarness compositeProvider = new ListingWalkHarness(compositeTree);
        PartitionPruningWalk.WalkResult compositeResult = tryWalk(
            compositeProvider,
            "s3://bucket/logs/*/*/*.log.gz",
            List.of(),
            pred,
            () -> false,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            PartitionPruningWalk.DEFAULT_MAX_DIRECTORY_LISTINGS,
            Integer.MAX_VALUE,
            "{year}-{month}-{day}/{hour}-{minute}",
            Map.of()
        );
        assertNotNull(compositeResult);
        assertEquals(
            Set.of("s3://bucket/logs/2026-10-13/14-00/a.log.gz", "s3://bucket/logs/2026-10-13/14-09/b.log.gz"),
            Set.copyOf(pathsOf(compositeResult))
        );
    }
}
