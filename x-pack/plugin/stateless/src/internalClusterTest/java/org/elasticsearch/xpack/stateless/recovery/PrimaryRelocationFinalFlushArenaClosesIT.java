/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.cluster.routing.allocation.command.MoveAllocationCommand;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndexingMemoryController;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.commits.HollowShardsService;
import org.elasticsearch.xpack.stateless.lucene.LocalFileCloseTracker;
import org.elasticsearch.xpack.stateless.recovery.metering.StatelessPrimaryRelocationMetricsCollector;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/// Shows, on a real relocation, that the final flush under the operation permits no longer spends its time closing shared
/// memory arenas, i.e. in JVM-wide thread handshakes: the compound file writer re-reads every flushed file with `READONCE`, and
/// [org.elasticsearch.xpack.stateless.lucene.IndexDirectory] serves those reads through NIO instead of a shared-arena mapping.
/// The flushing thread is found by its `finalFlushOrHollow` frame and
/// sampled every millisecond until that frame is gone; each sample is classified by what the thread is doing. The wall-clock
/// window of the flush is logged so the JVM's own handshake log (`-Xlog:handshake=info:file=...:time`) can be cut to it and the
/// `CloseScopedMemory` handshakes inside it counted.
///
/// Run with `-Dtests.heap.size=4g`: the three nodes share the test JVM and the buffer lives on its heap.
public class PrimaryRelocationFinalFlushArenaClosesIT extends AbstractStatelessPluginIntegTestCase {

    private static final String PREWARM_ACTION = TransportStatelessPrimaryRelocationPrewarmAction.PREWARM_RELOCATION_ACTION_NAME;
    private static final ByteSizeValue BUFFER_TO_FILL = ByteSizeValue.ofMb(64);

    /// The randomized multipart mock object store splits every upload into tiny parts; the fill must finish within the prewarm
    /// wait, so use the plain FS object store.
    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        var plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    /// What the flushing thread was doing in one sample, by its stack.
    private enum Activity {
        /// in `ScopedMemoryAccess.closeScope0` (a shared-arena close handshake) while building a compound file
        ARENA_CLOSE_IN_COMPOUND_FILE,
        /// in `ScopedMemoryAccess.closeScope0` anywhere else in the flush
        ARENA_CLOSE_OTHER,
        /// writing a compound file, not closing
        COMPOUND_FILE_WRITE,
        /// writing a segment (codec work) or other Lucene flush bookkeeping
        LUCENE_FLUSH,
        /// anything else in the final flush, e.g. the commit, the refresh after it, waiting
        OTHER;

        static Activity of(StackTraceElement[] stack) {
            boolean arenaClose = false;
            boolean compoundFile = false;
            boolean luceneFlush = false;
            for (StackTraceElement frame : stack) {
                if (frame.getClassName().endsWith("ScopedMemoryAccess") && frame.getMethodName().startsWith("closeScope")) {
                    arenaClose = true;
                } else if (frame.getMethodName().equals("createCompoundFile")) {
                    compoundFile = true;
                } else if (frame.getMethodName().equals("flushAllThreads") || frame.getMethodName().equals("doFlush")) {
                    luceneFlush = true;
                }
            }
            if (arenaClose) {
                return compoundFile ? ARENA_CLOSE_IN_COMPOUND_FILE : ARENA_CLOSE_OTHER;
            }
            if (compoundFile) {
                return COMPOUND_FILE_WRITE;
            }
            return luceneFlush ? LUCENE_FLUSH : OTHER;
        }
    }

    /// Finds the thread running `finalFlushOrHollow`, then samples its stack every millisecond until it leaves that method.
    private static final class FinalFlushSampler extends Thread {
        private final Map<Activity, Integer> samples = new EnumMap<>(Activity.class);
        private volatile Instant firstSample;
        private volatile Instant lastSample;
        private volatile String threadName;
        private volatile int threadsInJvm;

        FinalFlushSampler() {
            super("final-flush-sampler");
            setDaemon(true);
        }

        @Override
        public void run() {
            Thread flushing = null;
            while (flushing == null) {
                for (Map.Entry<Thread, StackTraceElement[]> entry : Thread.getAllStackTraces().entrySet()) {
                    if (inFinalFlush(entry.getValue())) {
                        flushing = entry.getKey();
                        break;
                    }
                }
                if (flushing == null) {
                    sleepUninterruptibly(2);
                }
            }
            threadName = flushing.getName();
            threadsInJvm = Thread.activeCount();
            while (true) {
                final StackTraceElement[] stack = flushing.getStackTrace();
                if (inFinalFlush(stack) == false) {
                    break;
                }
                final Instant now = Instant.now();
                if (firstSample == null) {
                    firstSample = now;
                }
                lastSample = now;
                samples.merge(Activity.of(stack), 1, Integer::sum);
                sleepUninterruptibly(1);
            }
        }

        private static boolean inFinalFlush(StackTraceElement[] stack) {
            for (StackTraceElement frame : stack) {
                if (frame.getMethodName().equals("finalFlushOrHollow")) {
                    return true;
                }
            }
            return false;
        }

        private static void sleepUninterruptibly(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }

        int total() {
            return samples.values().stream().mapToInt(Integer::intValue).sum();
        }

        int count(Activity activity) {
            return samples.getOrDefault(activity, 0);
        }
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationSourceService:DEBUG",
        reason = "marks the start and end of the flush under permits in the node log"
    )
    public void testFinalFlushUnderPermitsClosesNoSharedArenasInCompoundFile() throws Exception {
        runFinalFlush(4, 0, 0);
    }

    /// Same relocation, but with the source node loaded the way a production indexing node is while one of its shards relocates:
    /// other shards keep indexing and refreshing (busy write threads, and refreshes that close arenas of their own, i.e. concurrent
    /// closers), and pure CPU threads stand in for search and ES|QL load. The handshake cost per close depends on how many
    /// threads are running Java code when it is requested, so this is a measurement, not a CI assertion.
    @TestLogging(
        value = "org.elasticsearch.xpack.stateless.recovery.StatelessPrimaryRelocationSourceService:DEBUG",
        reason = "marks the start and end of the flush under permits in the node log"
    )
    public void testFinalFlushUnderPermitsClosesNoSharedArenasInCompoundFileUnderLoad() throws Exception {
        runFinalFlush(16, 2, 16);
    }

    /// Runs one relocation with a filled buffer; `otherIndices` shards on the source node are indexed and refreshed throughout, and
    /// `spinners` threads burn CPU throughout.
    private void runFinalFlush(int processors, int otherIndices, int spinners) throws Exception {
        startMasterOnlyNode();
        final var indexNodeSettings = Settings.builder()
            // the source waits this long for the prewarm, which is the window during which the buffer is filled
            .put(StatelessPrimaryRelocationSourceService.PREWARM_WAIT_TIMEOUT_SETTING.getKey(), TimeValue.timeValueMinutes(5))
            // several write threads, so Lucene spreads the buffer over several DocumentsWriterPerThread, i.e. several segments
            .put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), processors)
            // keep the indexing memory controller from writing the buffer behind the test's back
            .put(IndexingMemoryController.INDEX_BUFFER_SIZE_SETTING.getKey(), ByteSizeValue.ofMb(512))
            // a hollowable shard is neither prewarmed nor flushed under permits, which is the path under test
            .put(HollowShardsService.STATELESS_HOLLOW_INDEX_SHARDS_ENABLED.getKey(), false)
            .build();
        final var indexNodeA = startIndexNode(indexNodeSettings);
        final var indexName = randomIdentifier();
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1)
                .put(IndexSettings.INDEX_TRANSLOG_FLUSH_THRESHOLD_SIZE_SETTING.getKey(), ByteSizeValue.ofGb(4))
                .build()
        );
        ensureGreen(indexName);
        final int baselineDocs = between(1, 50);
        assertNoFailures(indexDocs(indexName, baselineDocs));
        flush(indexName);
        // started only now, so the shard is on node A without an allocation filter that would block the move
        final var indexNodeB = startIndexNode(indexNodeSettings);

        // background load on the source node: other shards indexing with frequent refreshes, and CPU spinners
        final var loadRunning = new AtomicBoolean(true);
        final List<Thread> loadThreads = new ArrayList<>();
        for (int i = 0; i < otherIndices; i++) {
            final String otherIndex = indexName + "-other-" + i;
            createIndex(
                otherIndex,
                indexSettings(1, 0).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1)
                    .put("index.routing.allocation.require._name", indexNodeA)
                    .build()
            );
            // stateless rejects refresh intervals under 5s, so refresh explicitly: each refresh flushes and closes arenas of its own
            final var refresher = new Thread(() -> {
                while (loadRunning.get()) {
                    client().admin().indices().prepareRefresh(otherIndex).get();
                    FinalFlushSampler.sleepUninterruptibly(100);
                }
            }, "refresher-" + otherIndex);
            refresher.setDaemon(true);
            loadThreads.add(refresher);
            for (int t = 0; t < 4; t++) {
                final var loader = new Thread(() -> {
                    while (loadRunning.get()) {
                        indexDocs(otherIndex, 50, bulk -> bulk, null, () -> Map.of("field", uniquePayload()), false);
                    }
                }, "loader-" + otherIndex + "-" + t);
                loader.setDaemon(true);
                loadThreads.add(loader);
            }
        }
        for (int i = 0; i < spinners; i++) {
            final var spinner = new Thread(() -> {
                long x = ThreadLocalRandom.current().nextLong();
                while (loadRunning.get()) {
                    x = x * 6364136223846793005L + 1442695040888963407L;
                    if (x == 42) {
                        logger.info("never");
                    }
                }
            }, "spinner-" + i);
            spinner.setDaemon(true);
            loadThreads.add(spinner);
        }
        if (otherIndices > 0) {
            ensureGreen();
        }
        loadThreads.forEach(Thread::start);

        final var docsIndexed = new AtomicInteger();
        final var sampler = new FinalFlushSampler();
        final long bufferedBytes = relocateWhileHoldingPrewarm(indexName, indexNodeA, indexNodeB, () -> {
            final IndexShard shard = findIndexShard(resolveIndex(indexName), 0, indexNodeA);
            final long fillStartNanos = System.nanoTime();
            startInParallel(4, i -> {
                while (shard.getIndexBufferRAMBytesUsed() < BUFFER_TO_FILL.getBytes()) {
                    // the write path records a metric per cache slot and TestTelemetryPlugin keeps every sample in a copy-on-write
                    // list: left alone, the fill crawls
                    getTelemetryPlugin(indexNodeA).resetMeter();
                    assertNoFailures(indexDocs(indexName, 100, bulk -> bulk, null, () -> Map.of("field", uniquePayload())));
                    if (docsIndexed.addAndGet(100) % 2000 == 0) {
                        logger.info(
                            "--> fill progress: [{}] docs, [{}] bytes buffered after [{}]ms",
                            docsIndexed.get(),
                            shard.getIndexBufferRAMBytesUsed(),
                            TimeValue.nsecToMSec(System.nanoTime() - fillStartNanos)
                        );
                    }
                }
            });
            // the final flush starts once the prewarm is released; the sampler must be looking before that
            sampler.start();
        });
        sampler.join(TimeValue.timeValueMinutes(1).millis());
        loadRunning.set(false);
        for (Thread loadThread : loadThreads) {
            loadThread.join();
        }
        assertFalse("the sampler never saw the final flush end", sampler.isAlive());

        final int total = sampler.total();
        final int closeInCompound = sampler.count(Activity.ARENA_CLOSE_IN_COMPOUND_FILE);
        final int closeOther = sampler.count(Activity.ARENA_CLOSE_OTHER);
        logger.info(
            "--> final flush (processors [{}], other indices [{}], spinners [{}]) of [{}] buffered bytes ([{}] docs) on thread [{}] "
                + "with [{}] threads in the JVM: window [{}] to [{}], "
                + "[{}] samples: arena close in compound file [{}], arena close elsewhere [{}], compound file write [{}], "
                + "lucene flush [{}], other [{}]",
            processors,
            otherIndices,
            spinners,
            bufferedBytes,
            docsIndexed.get(),
            sampler.threadName,
            sampler.threadsInJvm,
            sampler.firstSample,
            sampler.lastSample,
            total,
            closeInCompound,
            closeOther,
            sampler.count(Activity.COMPOUND_FILE_WRITE),
            sampler.count(Activity.LUCENE_FLUSH),
            sampler.count(Activity.OTHER)
        );

        assertThat("the buffer was filled while the prewarm was held", bufferedBytes, greaterThanOrEqualTo(BUFFER_TO_FILL.getBytes()));
        assertThat("the final flush was long enough to sample", total, greaterThan(20));
        // closes elsewhere in the flush (e.g. of temporary files opened with a DEFAULT context) are logged but not asserted on
        assertThat("compound file creation closed a shared arena during the final flush", closeInCompound, equalTo(0));

        // the source's own instrumentation of the same flush: it ran after the last resetMeter() of the fill, so it is all there
        final var sourceTelemetry = getTelemetryPlugin(indexNodeA);
        sourceTelemetry.collect();
        final List<Measurement> flushOnly = sourceTelemetry.getDoubleHistogramMeasurement(
            StatelessPrimaryRelocationMetricsCollector.RELOCATION_FINAL_FLUSH_ONLY_TIME_METRIC_IN_SECONDS
        );
        final List<Measurement> closeTime = sourceTelemetry.getDoubleHistogramMeasurement(
            StatelessPrimaryRelocationMetricsCollector.RELOCATION_FINAL_FLUSH_LOCAL_FILE_CLOSE_TIME_METRIC_IN_SECONDS
        );
        final List<Measurement> closeCount = sourceTelemetry.getLongHistogramMeasurement(
            StatelessPrimaryRelocationMetricsCollector.RELOCATION_FINAL_FLUSH_LOCAL_FILE_CLOSE_COUNT_METRIC
        );
        final List<Measurement> bufferSize = sourceTelemetry.getLongHistogramMeasurement(
            StatelessPrimaryRelocationMetricsCollector.RELOCATION_FINAL_FLUSH_INDEX_BUFFER_SIZE_METRIC_IN_BYTES
        );
        final List<Measurement> uploadWait = sourceTelemetry.getDoubleHistogramMeasurement(
            StatelessPrimaryRelocationMetricsCollector.RELOCATION_UPLOAD_WAIT_TIME_METRIC_IN_SECONDS
        );
        final List<Measurement> uploadWaitCloseTime = sourceTelemetry.getDoubleHistogramMeasurement(
            StatelessPrimaryRelocationMetricsCollector.RELOCATION_UPLOAD_WAIT_LOCAL_FILE_CLOSE_TIME_METRIC_IN_SECONDS
        );
        assertThat(flushOnly, hasSize(1));
        assertThat(closeTime, hasSize(1));
        assertThat(closeCount, hasSize(1));
        assertThat(bufferSize, hasSize(1));
        assertThat(uploadWait, hasSize(1));
        assertThat(uploadWaitCloseTime, hasSize(1));
        // the upload runs on several threads, so its close time is a sum across threads and may exceed the wall-clock wait
        assertThat(uploadWait.getFirst().getDouble(), greaterThan(0.0));
        assertThat("the upload closed local files", uploadWaitCloseTime.getFirst().getDouble(), greaterThan(0.0));
        final double flushOnlySeconds = flushOnly.getFirst().getDouble();
        final double closeSeconds = closeTime.getFirst().getDouble();
        final long closes = closeCount.getFirst().getLong();
        final long nodeWideCloses = sourceTelemetry.getLongCounterMeasurement(LocalFileCloseTracker.CLOSE_TOTAL_METRIC)
            .stream()
            .mapToLong(Measurement::getLong)
            .sum();
        logger.info(
            "--> source metrics: final flush only [{}]s for [{}] buffered bytes, [{}] local file closes on the flushing thread "
                + "taking [{}]s, then upload wait [{}]s with closes taking [{}]s summed over the upload threads, "
                + "[{}] closes node-wide since the fill",
            flushOnlySeconds,
            bufferSize.getFirst().getLong(),
            closes,
            closeSeconds,
            uploadWait.getFirst().getDouble(),
            uploadWaitCloseTime.getFirst().getDouble(),
            nodeWideCloses
        );
        // the flush-only time is measured on the raw clock and the sampler saw the flush run for over 20ms
        assertThat(flushOnlySeconds, greaterThan(0.0));
        assertThat(bufferSize.getFirst().getLong(), equalTo(bufferedBytes));
        assertThat("the final flush closed local files", closes, greaterThan(0L));
        assertThat("close time is part of the flush time", closeSeconds, lessThanOrEqualTo(flushOnlySeconds));
        assertThat("the shard's closes are a subset of the node's", nodeWideCloses, greaterThanOrEqualTo(closes));

        refresh(indexName);
        assertThat(
            findIndexShard(resolveIndex(indexName), 0, indexNodeB).docStats().getCount(),
            equalTo((long) baselineDocs + docsIndexed.get())
        );
    }

    /// A 4 KB string of random letters, safe to call from the fill threads, which do not own the test's random generator.
    private static String uniquePayload() {
        final var random = ThreadLocalRandom.current();
        final var chars = new char[4096];
        for (int i = 0; i < chars.length; i++) {
            chars[i] = (char) ('a' + random.nextInt(26));
        }
        return new String(chars);
    }

    /// Moves the shard from `source` to `target`, holding the prewarm request on the target until `duringHold` has run.
    /// Returns the IndexWriter buffer size of the source shard just before the prewarm is released.
    private long relocateWhileHoldingPrewarm(String indexName, String source, String target, Runnable duringHold) throws Exception {
        final Queue<Runnable> heldPrewarms = new ConcurrentLinkedQueue<>();
        final var prewarmReachedTarget = new CountDownLatch(1);
        final var targetThreadPool = internalCluster().getInstance(ThreadPool.class, target);
        final var targetTransport = MockTransportService.getInstance(target);
        targetTransport.addRequestHandlingBehavior(PREWARM_ACTION, (handler, request, channel, task) -> {
            heldPrewarms.add(targetThreadPool.getThreadContext().preserveContext(() -> {
                try {
                    handler.messageReceived(request, channel, task);
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }));
            prewarmReachedTarget.countDown();
        });

        logger.info("--> relocating [{}] from [{}] to [{}]", indexName, source, target);
        ClusterRerouteUtils.reroute(client(), new MoveAllocationCommand(indexName, 0, source, target));
        safeAwait(prewarmReachedTarget);

        duringHold.run();
        final long bufferedBytes = findIndexShard(resolveIndex(indexName), 0, source).getIndexBufferRAMBytesUsed();

        Runnable heldPrewarm;
        while ((heldPrewarm = heldPrewarms.poll()) != null) {
            targetThreadPool.generic().execute(heldPrewarm);
        }
        ensureGreen(indexName);
        targetTransport.clearAllRules();
        return bufferedBytes;
    }
}
