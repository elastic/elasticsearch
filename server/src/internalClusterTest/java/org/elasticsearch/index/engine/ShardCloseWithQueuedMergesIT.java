/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FilterCodecReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.MergeScheduler;
import org.apache.lucene.index.MergeTrigger;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.OneMergeWrappingMergePolicy;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.ShardLock;
import org.elasticsearch.env.ShardLockObtainFailedException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.MergeSchedulerConfig;
import org.elasticsearch.index.codec.FilterDocValuesProducer;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.plugins.EnginePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/// Closing a shard aborts the merges that it has queued, rather than waiting for a merge thread to discard them, so that its shard lock is
/// released even when the merge threads are busy with merges of other shards.
public class ShardCloseWithQueuedMergesIT extends ESIntegTestCase {

    /// The merges of this index block, without writing anything and without noticing that they are aborted, until
    /// [TestPlugin#releaseBlockingMerges] is released. They stand in for long-running merges of other shards.
    private static final String BLOCKING_INDEX = "blocking-index";

    public static class TestPlugin extends Plugin implements EnginePlugin {

        // Releases all blocked merges
        private final CountDownLatch releaseBlockingMerges = new CountDownLatch(1);

        // Per index, the merges that are running, and are therefore occupying a merge thread
        private final Map<String, AtomicInteger> runningMerges = ConcurrentCollections.newConcurrentMap();

        // Per index, the merges that the IndexWriter handed to the merge scheduler but that have not started running yet. Lucene considers
        // those as running, and waits for them in IndexWriter#abortMerges.
        private final Map<String, AtomicInteger> queuedMerges = ConcurrentCollections.newConcurrentMap();

        private final boolean isDataNode;

        public TestPlugin(Settings settings) {
            this.isDataNode = DiscoveryNode.hasDataRole(settings);
        }

        int runningMerges(String indexName) {
            return runningMerges.computeIfAbsent(indexName, k -> new AtomicInteger()).get();
        }

        int queuedMerges(String indexName) {
            return queuedMerges.computeIfAbsent(indexName, k -> new AtomicInteger()).get();
        }

        @Override
        public Optional<EngineFactory> getEngineFactory(IndexSettings indexSettings) {
            if (isDataNode == false) {
                return Optional.of(InternalEngine::new);
            }
            final boolean isBlockingIndex = indexSettings.getIndex().getName().equals(BLOCKING_INDEX);
            return Optional.of(config -> {
                var builder = EngineConfig.builder(config);
                if (isBlockingIndex) {
                    builder.mergePolicy(new OneMergeWrappingMergePolicy(config.getMergePolicy(), BlockingOneMerge::new));
                }
                return new CountTrackingEngine(builder.build());
            });
        }

        /// A merge that blocks, without writing anything and without noticing that it is aborted, until [#releaseBlockingMerges] is
        /// released.
        private class BlockingOneMerge extends MergePolicy.OneMerge {

            BlockingOneMerge(MergePolicy.OneMerge toWrap) {
                super(toWrap);
            }

            @Override
            public CodecReader wrapForMerge(CodecReader reader) {
                return new BlockingCodecReader(reader);
            }
        }

        private class BlockingCodecReader extends FilterCodecReader {

            private static final TimeValue TIMEOUT = TimeValue.timeValueMinutes(5);

            private void awaitRelease() {
                final long deadlineNanos = System.nanoTime() + TIMEOUT.nanos();
                try {
                    while (releaseBlockingMerges.await(10, TimeUnit.MILLISECONDS) == false) {
                        if (System.nanoTime() > deadlineNanos) {
                            throw new AssertionError("blocked merge was never released");
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }

            BlockingCodecReader(CodecReader reader) {
                super(reader);
            }

            @Override
            public CacheHelper getCoreCacheHelper() {
                return in.getCoreCacheHelper();
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return in.getReaderCacheHelper();
            }

            @Override
            public DocValuesProducer getDocValuesReader() {
                return new FilterDocValuesProducer(super.getDocValuesReader()) {
                    @Override
                    public NumericDocValues getNumeric(FieldInfo field) throws IOException {
                        awaitRelease();
                        return super.getNumeric(field);
                    }
                };
            }
        }

        private class CountTrackingEngine extends InternalEngine {

            CountTrackingEngine(EngineConfig engineConfig) {
                super(engineConfig);
            }

            @Override
            protected ElasticsearchMergeScheduler createMergeScheduler(
                ShardId shardId,
                IndexSettings indexSettings,
                ThreadPoolMergeExecutorService executor,
                MergeMetrics metrics
            ) {
                // called from the InternalEngine constructor, so this must not rely on fields of this subclass
                final String indexName = shardId.getIndexName();
                final var queued = queuedMerges.computeIfAbsent(indexName, k -> new AtomicInteger());
                final var running = runningMerges.computeIfAbsent(indexName, k -> new AtomicInteger());
                return new ThreadPoolMergeScheduler(shardId, indexSettings, executor, merge -> 0L, metrics) {
                    @Override
                    public void merge(MergeSource mergeSource, MergeTrigger trigger) {
                        super.merge(new CountTrackingMergeSourceWrapper(mergeSource, queued, running), trigger);
                    }
                };
            }

        }

        private record CountTrackingMergeSourceWrapper(MergeScheduler.MergeSource mergeSource, AtomicInteger queued, AtomicInteger running)
            implements
                MergeScheduler.MergeSource {

            @Override
            public MergePolicy.OneMerge getNextMerge() {
                var merge = mergeSource.getNextMerge();
                if (merge != null) {
                    queued.incrementAndGet();
                }
                return merge;
            }

            @Override
            public void onMergeFinished(MergePolicy.OneMerge merge) {
                mergeSource.onMergeFinished(merge);
            }

            @Override
            public boolean hasPendingMerges() {
                return mergeSource.hasPendingMerges();
            }

            @Override
            public void merge(MergePolicy.OneMerge merge) throws IOException {
                queued.decrementAndGet();
                running.incrementAndGet();
                try {
                    mergeSource.merge(merge);
                } finally {
                    running.decrementAndGet();
                }
            }
        }
    }

    @Override
    protected boolean addMockInternalEngine() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), TestPlugin.class);
    }

    public void testShardLockReleasedPromptlyWhenMergesAreQueuedBehindOtherShards() throws Exception {
        internalCluster().startMasterOnlyNode();
        final int maxMergeThreads = randomIntBetween(1, 3);
        final var dataNode = startDataNode(maxMergeThreads);
        final var plugin = getTestPlugin(dataNode);

        final int maxThreadCount = Integer.MAX_VALUE; // let the merge executor, not the per-shard backlog, hold the merges
        createIndex(BLOCKING_INDEX, dataNode, maxThreadCount);
        final var closingIndex = "closing-index";
        createIndex(closingIndex, dataNode, maxThreadCount);

        try {
            // Occupy every merge thread with merges of the blocking index, as long-running merges of other shards would
            indexDocsInManySegmentsUntil(BLOCKING_INDEX, 0, () -> plugin.runningMerges(BLOCKING_INDEX) == maxMergeThreads);
            assertThat(plugin.runningMerges(BLOCKING_INDEX), equalTo(maxMergeThreads));

            // Get merges of the closing index pulled from Lucene and queued behind them
            indexDocsInManySegmentsUntil(closingIndex, 0, () -> plugin.queuedMerges(closingIndex) > 0);
            final int queuedMerges = plugin.queuedMerges(closingIndex);
            assertThat(queuedMerges, greaterThan(0));

            deleteIndexAndAssertShardLockReleasedPromptly(
                plugin,
                dataNode,
                closingIndex,
                format("%d merge(s) of the shard queued behind %d running merge(s) of another shard", queuedMerges, maxMergeThreads)
            );
        } finally {
            plugin.releaseBlockingMerges.countDown();
        }
        assertAcked(indicesAdmin().prepareDelete(BLOCKING_INDEX));
    }

    private static String startDataNode(int maxMergeThreads) {
        return internalCluster().startDataOnlyNode(
            Settings.builder()
                .put(ThreadPoolMergeScheduler.USE_THREAD_POOL_MERGE_SCHEDULER_SETTING.getKey(), true)
                .put("thread_pool." + ThreadPool.Names.MERGE + ".max", maxMergeThreads)
                .build()
        );
    }

    private static TestPlugin getTestPlugin(String dataNode) {
        return internalCluster().getInstance(PluginsService.class, dataNode).filterPlugins(TestPlugin.class).findFirst().orElseThrow();
    }

    private void createIndex(String indexName, String dataNode, int maxThreadCount) {
        createIndex(
            indexName,
            indexSettings(1, 0).put(IndexMetadata.INDEX_ROUTING_INCLUDE_GROUP_PREFIX + ".name", dataNode)
                .put(MergeSchedulerConfig.MAX_THREAD_COUNT_SETTING.getKey(), maxThreadCount)
                // no indexing throttling
                .put(MergeSchedulerConfig.MAX_MERGE_COUNT_SETTING.getKey(), Integer.MAX_VALUE)
                .build()
        );
    }

    /// Deletes the index and asserts that its shard lock is released promptly, while the blocking merges are still running.
    private void deleteIndexAndAssertShardLockReleasedPromptly(
        TestPlugin plugin,
        String dataNode,
        String indexName,
        String mergesDescription
    ) throws Exception {
        final var shardId = new ShardId(resolveIndex(indexName), 0);
        final long startNanos = System.nanoTime();
        assertAcked(indicesAdmin().prepareDelete(indexName));

        final var nodeEnvironment = internalCluster().getInstance(NodeEnvironment.class, dataNode);
        TimeValue timeout = TimeValue.timeValueSeconds(10);
        try {
            ShardLock shardLock = nodeEnvironment.shardLock(shardId, getTestName(), timeout.millis());
            shardLock.close();
        } catch (ShardLockObtainFailedException e) {
            fail(
                e,
                "shard lock of %s still held %s after deleting the index, with %s; the shard now has %d running and %d not yet "
                    + "started merge(s); threads waiting in IndexWriter#abortMerges: %s",
                shardId,
                TimeValue.timeValueNanos(System.nanoTime() - startNanos),
                mergesDescription,
                plugin.runningMerges(indexName),
                plugin.queuedMerges(indexName),
                threadsWaitingInAbortMerges()
            );
        }
    }

    private static List<String> threadsWaitingInAbortMerges() {
        final var threadBean = ManagementFactory.getThreadMXBean();
        return Arrays.stream(threadBean.getThreadInfo(threadBean.getAllThreadIds(), Integer.MAX_VALUE))
            .filter(Objects::nonNull)
            .filter(
                threadInfo -> Arrays.stream(threadInfo.getStackTrace())
                    .anyMatch(
                        frame -> frame.getClassName().equals(IndexWriter.class.getName()) && frame.getMethodName().equals("abortMerges")
                    )
            )
            .map(ThreadInfo::getThreadName)
            .toList();
    }

    /// Indexes documents, refreshing often to create many segments, until the stop condition holds. Documents get a padding field of
    /// `paddingLength` characters, to control the size of the merges.
    private void indexDocsInManySegmentsUntil(String indexName, int paddingLength, Supplier<Boolean> stopCondition) {
        final long timeoutMillis = TimeValue.timeValueSeconds(30).millis();
        long millisWaited = 0L;
        do {
            if (millisWaited >= timeoutMillis) {
                logger.warn(format("timed out after waiting for [%d] ms", millisWaited));
                return;
            }
            var client = client();
            for (int request = 0; request < 10; request++) {
                var bulkRequest = client.prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
                for (int doc = 0; doc < 10; doc++) {
                    var indexRequest = client.prepareIndex(indexName).setCreate(true);
                    if (paddingLength > 0) {
                        indexRequest.setSource("value", randomIntBetween(0, 1024), "padding", randomAlphaOfLength(paddingLength));
                    } else {
                        indexRequest.setSource("value", randomIntBetween(0, 1024));
                    }
                    bulkRequest.add(indexRequest);
                }
                bulkRequest.get();
            }
            long sleepInMillis = randomLongBetween(50L, 200L);
            safeSleep(sleepInMillis);
            millisWaited += sleepInMillis;
        } while (stopCondition.get() == false);
    }
}
