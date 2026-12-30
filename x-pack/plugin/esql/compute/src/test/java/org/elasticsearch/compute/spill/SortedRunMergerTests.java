/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.spill;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * {@link SortedRunWriter} and {@link SortedRunMerger} over the memory store: the merge of random runs, with and
 * without a sorted source in memory, is the stable sort of their rows, cut at the limit, however many passes the
 * fan-in makes it take; the limit stops the reading; a store that holds its completions blocks the merge, which
 * resumes; a close with operations in flight, a cranky breaker and shard references leave nothing behind.
 */
public class SortedRunMergerTests extends ComputeTestCase {
    private static final long DEADLINE_SECONDS = 30;

    private TestThreadPool threadPool;
    private MemorySpillStore store;

    @Before
    public void startPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void stopPool() throws Exception {
        // the scopes complete their close on this pool, so they go before it
        closeSpillingScopes();
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    private DriverContext context(MemorySpillStore.Completion completion) {
        return context(blockFactory(), completion);
    }

    private DriverContext context(BlockFactory node, MemorySpillStore.Completion completion) {
        store = new MemorySpillStore(completion, threadPool.generic(), Long.MAX_VALUE, "test.spill", new Random(randomLong()));
        store.setShortReads(randomBoolean());
        return spillingDriverContext(node, ByteSizeValue.ofGb(1), 0, store, threadPool.executor(ThreadPool.Names.SEARCH));
    }

    record Row(BytesRef key, BytesRef value) {
        @Override
        public String toString() {
            return key + "=" + value;
        }
    }

    private static BytesRef randomBytes(int maxLength, int alphabet) {
        byte[] bytes = new byte[between(0, maxLength)];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) between(0, alphabet - 1);
        }
        return new BytesRef(bytes);
    }

    /** Rows sorted by key, with ties a plenty: a short key over a small alphabet, unsigned bytes on both ends. */
    private static List<Row> randomSortedRows(int max) {
        List<Row> rows = new ArrayList<>();
        int count = between(0, max);
        for (int i = 0; i < count; i++) {
            BytesRef key = randomBytes(3, randomBoolean() ? 3 : 256);
            BytesRef value = rarely() ? randomBytes(600, 256) : randomBytes(30, 256);
            rows.add(new Row(key, value));
        }
        // stable: rows of equal keys keep the order they were made in
        rows.sort(Comparator.comparing(Row::key));
        return rows;
    }

    /** The stable sort of every source's rows, sources in their order: what the merge must give. */
    private static List<String> expected(List<List<Row>> sources, long limit) {
        List<Row> all = new ArrayList<>();
        sources.forEach(all::addAll);
        all.sort(Comparator.comparing(Row::key));
        return all.stream().limit(limit).map(Row::toString).toList();
    }

    private SortedRunWriter.Options randomWriterOptions() {
        return new SortedRunWriter.Options(between(16, 1024), between(16, 512), between(1, 3));
    }

    private void waitFor(SubscribableListener<Void> listener) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
        while (listener.isDone() == false) {
            store.releaseRandom();
            Thread.onSpinWait();
            if (System.nanoTime() > deadline) {
                fail("not unblocked; held [" + store.heldOperations() + "] pending [" + store.pendingOperations() + "]");
            }
        }
    }

    private <T> T await(PlainActionFuture<T> future) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
        while (future.isDone() == false) {
            store.releaseRandom();
            Thread.onSpinWait();
            if (System.nanoTime() > deadline) {
                fail("not completed; held [" + store.heldOperations() + "] pending [" + store.pendingOperations() + "]");
            }
        }
        return future.actionGet();
    }

    private SortedRun writeRun(DriverContext ctx, String name, List<Row> rows, SortedRunWriter.Options options, RefCounted... pins) {
        QueryScope scope = ctx.queryScope();
        PlainActionFuture<SortedRunWriter> created = new PlainActionFuture<>();
        SortedRunWriter.create(scope.spillScope(), name, scope.rootView(), scope.codecExecutor(), options, created);
        SortedRunWriter writer = await(created);
        boolean finished = false;
        try {
            for (RefCounted pin : pins) {
                writer.pin(pin);
            }
            for (Row row : rows) {
                if (writer.mayAppend() == false) {
                    waitFor(writer.blocked().listener());
                }
                writer.append(row.key(), row.value());
            }
            assertThat(writer.rows(), equalTo((long) rows.size()));
            PlainActionFuture<SortedRun> sealed = new PlainActionFuture<>();
            finished = true;
            writer.finish(sealed);
            SortedRun run = await(sealed);
            assertThat(run.rows(), equalTo((long) rows.size()));
            assertThat(run.lastKey(), equalTo(rows.isEmpty() ? null : rows.getLast().key()));
            return run;
        } finally {
            if (finished == false) {
                PlainActionFuture<Void> aborted = new PlainActionFuture<>();
                writer.abort(aborted);
                await(aborted);
            }
        }
    }

    private static final class ListSource implements SortedRunMerger.SortedSource {
        private final List<Row> rows;
        private int next = -1;
        boolean closed;

        ListSource(List<Row> rows) {
            this.rows = rows;
        }

        @Override
        public boolean advance() {
            return ++next < rows.size();
        }

        @Override
        public BytesRef key() {
            return rows.get(next).key();
        }

        @Override
        public BytesRef value() {
            return rows.get(next).value();
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    /**
     * Drains the merge, with a consumer that stops the call now and then, as a full page does; waits whenever it is
     * blocked, and until its runs are deleted.
     */
    private List<String> drain(SortedRunMerger merger) {
        List<String> out = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
        while (merger.isFinished() == false) {
            int emitted = merger.emit((key, value) -> {
                out.add(BytesRef.deepCopyOf(key) + "=" + BytesRef.deepCopyOf(value));
                return rarely() == false;
            });
            if (emitted == 0 && merger.isFinished() == false) {
                waitFor(merger.blocked().listener());
            }
            assertTrue("the merge made no progress", System.nanoTime() < deadline);
        }
        return out;
    }

    /** Waits for the driver's operations, those a close left running included, releasing what the store holds. */
    private void settle(DriverContext ctx) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
        while (ctx.hasPendingAsyncActions()) {
            store.releaseAll();
            Thread.onSpinWait();
            assertTrue("operations still running", System.nanoTime() < deadline);
        }
    }

    private void assertNothingLeft(DriverContext ctx) throws Exception {
        settle(ctx);
        // an abort completes before the store delivers what it had in flight, which holds its chunk until then, and a
        // run that failed returns its chunk buffers once the store has completed its abort, which the store may hold
        assertBusy(() -> {
            store.releaseAll();
            assertThat("the store has nothing in flight", store.pendingOperations(), equalTo(0));
            assertThat("the runs are deleted", store.bytesInUse(), equalTo(0L));
            assertThat("the windows, frames and buffers are returned", ctx.queryScope().rootView().getUsed(), equalTo(0L));
        });
    }

    /**
     * Random runs and, half the time, a sorted source in memory, with ties within and across sources, merged under a
     * random fan-in, frame, chunk and window: the output is the stable sort of their rows, cut at the limit.
     */
    public void testMergesRandomRunsAsAnInMemorySort() throws Exception {
        DriverContext ctx = context(randomFrom(MemorySpillStore.Completion.values()));
        SortedRunWriter.Options writerOptions = randomWriterOptions();
        List<List<Row>> sources = new ArrayList<>();
        List<SortedRun> runs = new ArrayList<>();
        int runCount = between(0, 10);
        for (int r = 0; r < runCount; r++) {
            List<Row> rows = randomSortedRows(300);
            sources.add(rows);
            runs.add(writeRun(ctx, "run-" + r, rows, writerOptions));
        }
        ListSource memory = null;
        if (randomBoolean()) {
            List<Row> rows = randomSortedRows(300);
            sources.add(rows);
            memory = new ListSource(rows);
        }
        long limit = randomBoolean() ? Long.MAX_VALUE : between(0, 500);
        SortedRunMerger.Options options = new SortedRunMerger.Options(between(2, 8), between(1, 2048), writerOptions);
        try (SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, memory, limit, options)) {
            assertThat(drain(merger), equalTo(expected(sources, limit)));
            assertThat(merger.rowsEmitted(), equalTo((long) expected(sources, limit).size()));
            if (runCount + (memory == null ? 0 : 1) > options.fanIn()) {
                assertThat("more sources than the fan-in take more than one pass", merger.intermediateMerges(), greaterThan(0));
            }
        }
        if (memory != null) {
            assertTrue("the source is closed with the merger", memory.closed);
        }
        assertNothingLeft(ctx);
    }

    /**
     * The limit stops the reading: each run's frames are read only as far as the rows the limit takes from it.
     */
    public void testTheLimitStopsReading() throws Exception {
        DriverContext ctx = context(randomFrom(MemorySpillStore.Completion.values()));
        // fixed-width rows, ten to a frame: a vint and 8 key bytes, a vint and 8 value bytes, after the frame's header
        int rowBytes = 18;
        int frameBytes = SortedRunWriter.FRAME_HEADER_BYTES + 9 * rowBytes + 1;
        SortedRunWriter.Options writerOptions = new SortedRunWriter.Options(frameBytes, 512, 2);
        int runCount = between(2, 6);
        int rowsPerRun = 1000;
        List<List<Row>> sources = new ArrayList<>();
        List<SortedRun> runs = new ArrayList<>();
        long written = 0;
        for (int r = 0; r < runCount; r++) {
            List<Row> rows = new ArrayList<>();
            for (int i = 0; i < rowsPerRun; i++) {
                // the runs interleave: row i of run r has key i * runs + r
                rows.add(new Row(longBytes((long) i * runCount + r), longBytes(i)));
            }
            sources.add(rows);
            SortedRun run = writeRun(ctx, "run-" + r, rows, writerOptions);
            written += run.bytes();
            runs.add(run);
        }
        int limit = between(1, 30);
        SortedRunMerger.Options options = new SortedRunMerger.Options(runCount, 1, writerOptions);
        try (SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, null, limit, options)) {
            assertThat(drain(merger), equalTo(expected(sources, limit)));
            // a run gives at most limit / runs + 1 rows, so it reads that many frames of ten rows, and the next one
            long framesPerRun = (limit / runCount + 1) / 10 + 2;
            long frameSize = SortedRunWriter.FRAME_HEADER_BYTES + 10L * rowBytes;
            assertThat(merger.bytesRead(), lessThanOrEqualTo(runCount * framesPerRun * frameSize));
            assertThat(merger.bytesRead(), lessThan(written / 10));
        }
        assertNothingLeft(ctx);
    }

    private static BytesRef longBytes(long value) {
        byte[] bytes = new byte[8];
        for (int i = 0; i < 8; i++) {
            bytes[i] = (byte) (value >>> (56 - 8 * i));
        }
        return new BytesRef(bytes);
    }

    /**
     * Twice the fan-in in runs, and a source in memory: the runs are merged in passes into runs of their own, each cut
     * at the limit, and the output is still the stable sort.
     */
    public void testFanInAboveTheCapMergesInPasses() throws Exception {
        DriverContext ctx = context(randomFrom(MemorySpillStore.Completion.values()));
        SortedRunWriter.Options writerOptions = randomWriterOptions();
        int fanIn = between(2, 4);
        List<List<Row>> sources = new ArrayList<>();
        List<SortedRun> runs = new ArrayList<>();
        for (int r = 0; r < fanIn * 2 + between(0, 3); r++) {
            List<Row> rows = randomSortedRows(200);
            sources.add(rows);
            runs.add(writeRun(ctx, "run-" + r, rows, writerOptions));
        }
        List<Row> inMemory = randomSortedRows(200);
        sources.add(inMemory);
        long limit = randomBoolean() ? Long.MAX_VALUE : between(1, 100);
        SortedRunMerger.Options options = new SortedRunMerger.Options(fanIn, between(1, 2048), writerOptions);
        try (SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, new ListSource(inMemory), limit, options)) {
            assertThat(drain(merger), equalTo(expected(sources, limit)));
            assertThat(merger.intermediateMerges(), greaterThan(0));
        }
        assertNothingLeft(ctx);
    }

    /**
     * A store that completes only when the test lets it: the merge blocks on every open and read, and resumes each time
     * one completes, to the same output.
     */
    public void testADelayedStoreBlocksAndResumes() throws Exception {
        DriverContext ctx = context(MemorySpillStore.Completion.DEFERRED);
        SortedRunWriter.Options writerOptions = randomWriterOptions();
        List<List<Row>> sources = new ArrayList<>();
        List<SortedRun> runs = new ArrayList<>();
        int runCount = between(1, 5);
        for (int r = 0; r < runCount; r++) {
            List<Row> rows = randomSortedRows(200);
            sources.add(rows);
            runs.add(writeRun(ctx, "run-" + r, rows, writerOptions));
        }
        // no more runs than the fan-in: the merge waits on the store only, not on a writer's codec thread
        SortedRunMerger.Options options = new SortedRunMerger.Options(
            between(Math.max(2, runs.size()), 6),
            between(1, 2048),
            writerOptions
        );
        List<String> out = new ArrayList<>();
        int blocks = 0;
        try (SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, null, Long.MAX_VALUE, options)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
            while (merger.isFinished() == false) {
                int emitted = merger.emit((key, value) -> out.add(BytesRef.deepCopyOf(key) + "=" + BytesRef.deepCopyOf(value)));
                if (emitted == 0 && merger.isFinished() == false) {
                    SubscribableListener<Void> blocked = merger.blocked().listener();
                    if (blocked.isDone() == false) {
                        blocks++;
                        assertThat("an operation is held", store.heldOperations(), greaterThan(0));
                        assertThat("nothing moves while it is", merger.emit((key, value) -> true), equalTo(0));
                        store.release(1);
                    }
                }
                assertTrue("the merge made no progress", System.nanoTime() < deadline);
            }
        }
        assertThat(out, equalTo(expected(sources, Long.MAX_VALUE)));
        assertThat("the merge waited on the store", blocks, greaterThan(0));
        assertNothingLeft(ctx);
    }

    /**
     * A close in the middle of the merge, with the opens, reads, an intermediate merge's writer and the deletes held by
     * the store: once they land, the windows, frames and buffers are back and every run is gone.
     */
    public void testCloseWithReadsInFlightReleasesEverything() throws Exception {
        DriverContext ctx = context(MemorySpillStore.Completion.DEFERRED);
        SortedRunWriter.Options writerOptions = randomWriterOptions();
        List<SortedRun> runs = new ArrayList<>();
        int runCount = between(1, 6);
        for (int r = 0; r < runCount; r++) {
            runs.add(writeRun(ctx, "run-" + r, randomSortedRows(200), writerOptions));
        }
        SortedRunMerger.Options options = new SortedRunMerger.Options(between(2, 4), between(1, 2048), writerOptions);
        SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, null, Long.MAX_VALUE, options);
        int steps = between(0, 20);
        for (int i = 0; i < steps && merger.isDone() == false; i++) {
            merger.emit((key, value) -> true);
            store.release(between(0, 2));
        }
        merger.close();
        assertNothingLeft(ctx);
    }

    /**
     * The fan-in a budget allows: no more than asked, never below two, and within the budget whenever more than two fit.
     */
    public void testFittingTheFanInToABudget() {
        SortedRunMerger.Options shape = new SortedRunMerger.Options(between(2, 64), between(1, 256 * 1024), randomWriterOptions());
        long frames = randomLongBetween(0, 100_000);
        long bytes = randomLongBetween(0, shape.bytesHeld(frames) * 2);
        SortedRunMerger.Options fitted = shape.fitting(bytes, frames);
        assertThat(fitted.fanIn(), lessThanOrEqualTo(shape.fanIn()));
        assertThat(fitted.fanIn(), greaterThanOrEqualTo(2));
        assertThat(fitted.windowBytes(), equalTo(shape.windowBytes()));
        if (fitted.fanIn() > 2) {
            assertThat(fitted.bytesHeld(frames), lessThanOrEqualTo(bytes));
        }
        if (fitted.fanIn() < shape.fanIn()) {
            SortedRunMerger.Options wider = new SortedRunMerger.Options(fitted.fanIn() + 1, shape.windowBytes(), shape.writer());
            assertThat("the widest fan-in that fits", wider.bytesHeld(frames), greaterThan(bytes));
        }
        assertThat(shape.fitting(Long.MAX_VALUE, frames), equalTo(shape));
        assertThat(shape.fitting(0, frames).fanIn(), equalTo(2));
    }

    /**
     * The default options over runs of small rows, enough of them for an intermediate pass: the breaker's peak during
     * the merge stays within {@link SortedRunMerger.Options#bytesHeld} at the frames of all the runs.
     */
    public void testPeakOfADefaultMergeWithinBytesHeld() throws Exception {
        assertPeakWithinBytesHeld(SortedRunMerger.Options.DEFAULT, 4000, 100);
    }

    /**
     * Frames and windows of a few chunks each, over runs of several windows: a run that reloads holds the window it
     * moves off, the bytes read and their copy at once, while every other run holds its window and frame, and the
     * breaker's peak stays within {@link SortedRunMerger.Options#bytesHeld}.
     */
    public void testPeakOfAMergeOfLargeFramesWithinBytesHeld() throws Exception {
        int chunk = 16 * 1024;
        SortedRunWriter.Options writer = new SortedRunWriter.Options(chunk, chunk, 2);
        assertPeakWithinBytesHeld(new SortedRunMerger.Options(4, 4 * (chunk + FramedRunLayout.CHUNK_TRAILER_BYTES), writer), 200, 1000);
    }

    /**
     * Merges twice the fan-in in runs, and three more, of {@code rowsPerRun} rows of {@code rowBytes} value bytes, with
     * an inline store and the codec on this thread, so that the operations happen in the same order every time.
     */
    private void assertPeakWithinBytesHeld(SortedRunMerger.Options options, int rowsPerRun, int rowBytes) throws Exception {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking();
        PeakBreaker peak = new PeakBreaker(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        BlockFactory node = BlockFactory.builder(bigArrays).breaker(peak).build();
        store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            threadPool.generic(),
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        DriverContext ctx = spillingDriverContext(node, ByteSizeValue.ofGb(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        int runCount = 2 * options.fanIn() + 3;
        List<SortedRun> runs = new ArrayList<>();
        long frames = 0;
        for (int r = 0; r < runCount; r++) {
            List<Row> rows = new ArrayList<>();
            for (int i = 0; i < rowsPerRun; i++) {
                // the runs interleave, so that every one of them is read through to its end
                rows.add(new Row(longBytes((long) i * runCount + r), new BytesRef(new byte[rowBytes])));
            }
            SortedRun run = writeRun(ctx, "run-" + r, rows, options.writer());
            frames += run.frames();
            runs.add(run);
        }
        long baseline = peak.used.get();
        peak.peak.set(baseline);
        long rows = 0;
        try (SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, null, Long.MAX_VALUE, options)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
            while (merger.isFinished() == false) {
                int emitted = merger.emit((key, value) -> true);
                rows += emitted;
                if (emitted == 0 && merger.isFinished() == false) {
                    waitFor(merger.blocked().listener());
                }
                assertTrue("the merge made no progress", System.nanoTime() < deadline);
            }
            assertThat(merger.intermediateMerges(), greaterThan(0));
        }
        assertThat(rows, equalTo((long) runCount * rowsPerRun));
        long held = peak.peak.get() - baseline;
        logger.info("merge peak [{}] bound [{}] over [{}] frames", held, options.bytesHeld(frames), frames);
        assertThat(held, lessThanOrEqualTo(options.bytesHeld(frames)));
        assertNothingLeft(ctx);
    }

    /** Counts what is charged to the node's breaker and keeps the most it held: the peak a merge's bound must cover. */
    private static final class PeakBreaker implements CircuitBreaker {
        private final CircuitBreaker delegate;
        final AtomicLong used = new AtomicLong();
        final AtomicLong peak = new AtomicLong();

        PeakBreaker(CircuitBreaker delegate) {
            this.delegate = delegate;
        }

        private void count(long bytes) {
            peak.accumulateAndGet(used.addAndGet(bytes), Math::max);
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            delegate.circuitBreak(fieldName, bytesNeeded);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            delegate.addEstimateBytesAndMaybeBreak(bytes, label);
            count(bytes);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            delegate.addWithoutBreaking(bytes);
            count(bytes);
        }

        @Override
        public long getUsed() {
            return delegate.getUsed();
        }

        @Override
        public long getLimit() {
            return delegate.getLimit();
        }

        @Override
        public double getOverhead() {
            return delegate.getOverhead();
        }

        @Override
        public long getTrippedCount() {
            return delegate.getTrippedCount();
        }

        @Override
        public String getName() {
            return delegate.getName();
        }

        @Override
        public Durability getDurability() {
            return delegate.getDurability();
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {
            delegate.setLimitAndOverhead(limit, overhead);
        }
    }

    /**
     * A budget below what a merge of two runs holds and above what one holds: a run alone merges, and two go ahead at a
     * fan-in of two, and the breaker stops them with a trip that fails the merge, with nothing left behind and no wait
     * that never ends.
     */
    public void testAMergeThatDoesNotFitTripsTheBreaker() throws Exception {
        ByteSizeValue limit = ByteSizeValue.ofKb(256);
        DriverContext ctx = context(blockFactory(limit), randomFrom(MemorySpillStore.Completion.values()));
        SortedRunWriter.Options writerOptions = new SortedRunWriter.Options(1024, 1024, 2);
        // a run reloading holds three windows, 223 kb, and every other run one more, 74 kb: one run fits, two do not
        int window = 74 * (1024 + FramedRunLayout.CHUNK_TRAILER_BYTES);
        List<List<Row>> sources = new ArrayList<>();
        List<SortedRun> runs = new ArrayList<>();
        long frames = 0;
        for (int r = 0; r < 3; r++) {
            List<Row> rows = new ArrayList<>();
            // four windows of rows, so that a run reloads from a full window to a full window
            for (int i = 0; i < 300; i++) {
                rows.add(new Row(longBytes((long) i * 3 + r), new BytesRef(new byte[1000])));
            }
            sources.add(rows);
            SortedRun run = writeRun(ctx, "run-" + r, rows, writerOptions);
            frames += run.frames();
            runs.add(run);
        }
        SortedRunMerger.Options shape = new SortedRunMerger.Options(between(2, 8), window, writerOptions);
        SortedRunMerger.Options options = shape.fitting(limit.getBytes(), frames);
        assertThat(options.fanIn(), equalTo(2));
        assertThat(options.bytesHeld(frames), greaterThan(limit.getBytes()));
        try (
            SortedRunMerger alone = new SortedRunMerger(ctx, ctx.queryScope(), "alone", runs.subList(0, 1), null, Long.MAX_VALUE, options)
        ) {
            assertThat("one run fits", drain(alone), equalTo(expected(sources.subList(0, 1), Long.MAX_VALUE)));
        }
        SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs.subList(1, 3), null, Long.MAX_VALUE, options);
        try {
            expectThrows(CircuitBreakingException.class, () -> drain(merger));
        } finally {
            merger.close();
        }
        assertNothingLeft(ctx);
    }

    /**
     * A breaker that trips at random, under the scope's account: the merge either gives the stable sort or fails with
     * the trip, and either way leaves nothing behind.
     */
    public void testCrankyBreaker() throws Exception {
        DriverContext ctx;
        try {
            ctx = context(crankyBlockFactory(), randomFrom(MemorySpillStore.Completion.values()));
        } catch (CircuitBreakingException e) {
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
            return;
        }
        SortedRunWriter.Options writerOptions = randomWriterOptions();
        List<List<Row>> sources = new ArrayList<>();
        List<SortedRun> runs = new ArrayList<>();
        SortedRunMerger merger = null;
        try {
            int runCount = between(1, 6);
            for (int r = 0; r < runCount; r++) {
                List<Row> rows = randomSortedRows(200);
                sources.add(rows);
                runs.add(writeRun(ctx, "run-" + r, rows, writerOptions));
            }
            SortedRunMerger.Options options = new SortedRunMerger.Options(between(2, 4), between(1, 2048), writerOptions);
            merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, null, Long.MAX_VALUE, options);
            runs = List.of();
            assertThat(drain(merger), equalTo(expected(sources, Long.MAX_VALUE)));
        } catch (Exception e) {
            CircuitBreakingException trip = (CircuitBreakingException) ExceptionsHelper.unwrap(e, CircuitBreakingException.class);
            assertNotNull("a trip, or nothing: " + e, trip);
            assertThat(trip.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        } finally {
            if (merger != null) {
                merger.close();
            }
            for (SortedRun run : runs) {
                PlainActionFuture<Void> deleted = new PlainActionFuture<>();
                run.delete(deleted);
                await(deleted);
            }
        }
        assertNothingLeft(ctx);
    }

    /**
     * Rows with document references: each run holds its shards from the writer to its deletion, through intermediate
     * merges, so a shard the rows' source has let go stays open until the merge is done with the rows.
     */
    public void testDocumentRowsKeepTheirShardsPinned() throws Exception {
        DriverContext ctx = context(randomFrom(MemorySpillStore.Completion.values()));
        SortedRunWriter.Options writerOptions = randomWriterOptions();
        int shardCount = between(1, 4);
        List<RefCounted> shards = new ArrayList<>();
        for (int s = 0; s < shardCount; s++) {
            shards.add(AbstractRefCounted.of(() -> {}));
        }
        List<List<Row>> sources = new ArrayList<>();
        List<SortedRun> runs = new ArrayList<>();
        int fanIn = 2;
        // at least as many runs as shards, so that every shard is pinned by some run
        int runCount = between(Math.max(3, shardCount), 6);
        for (int r = 0; r < runCount; r++) {
            List<Row> rows = randomSortedRows(100);
            sources.add(rows);
            runs.add(writeRun(ctx, "run-" + r, rows, writerOptions, shards.get(r % shardCount), shards.get(between(0, shardCount - 1))));
        }
        // the rows' source lets its references go: only the runs hold the shards now
        for (RefCounted shard : shards) {
            shard.decRef();
            assertTrue("a run holds the shard", shard.hasReferences());
        }
        SortedRunMerger.Options options = new SortedRunMerger.Options(fanIn, between(1, 2048), writerOptions);
        try (SortedRunMerger merger = new SortedRunMerger(ctx, ctx.queryScope(), "merge", runs, null, Long.MAX_VALUE, options)) {
            List<String> out = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(DEADLINE_SECONDS);
            while (merger.isDone() == false) {
                int emitted = merger.emit((key, value) -> {
                    for (RefCounted shard : shards) {
                        assertTrue("the shard is open while its rows are emitted", shard.hasReferences());
                    }
                    out.add(BytesRef.deepCopyOf(key) + "=" + BytesRef.deepCopyOf(value));
                    return true;
                });
                if (emitted == 0 && merger.isDone() == false) {
                    waitFor(merger.blocked().listener());
                }
                assertTrue("the merge made no progress", System.nanoTime() < deadline);
            }
            assertThat(out, equalTo(expected(sources, Long.MAX_VALUE)));
            assertThat(merger.intermediateMerges(), greaterThan(0));
        }
        settle(ctx);
        for (RefCounted shard : shards) {
            assertFalse("the runs let the shard go once deleted", shard.hasReferences());
        }
        assertNothingLeft(ctx);
    }
}
