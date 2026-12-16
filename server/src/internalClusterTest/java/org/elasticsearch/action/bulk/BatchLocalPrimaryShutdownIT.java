/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.Build;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.replication.TransportReplicationAction.ConcreteShardRequest;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexingOperationListener;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.node.NodeMocksPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.threadpool.ThreadPoolStats;
import org.junit.ClassRule;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;

/**
 * A primary on the coordinating node reads the shard batch that the coordinator built in pooled pages. When the node stops, the
 * transport fails the coordinator's shard request while that primary is still indexing. The primary goes on after the transport
 * stopped and before the shards close, and must still read the batch as the coordinator built it.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class BatchLocalPrimaryShutdownIT extends ESIntegTestCase {

    @ClassRule
    public static TestRule snapshotBuildRule = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
            base.evaluate();
        }
    };

    /** Holds the first indexed chunk of the primary until {@link StopGate} opens it, when the node stops. */
    private static final AtomicReference<CountDownLatch> GATE = new AtomicReference<>();
    /** Counted down once the primary waits at {@link #GATE}. */
    private static final AtomicReference<CountDownLatch> PRIMARY_WAITING = new AtomicReference<>();

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .build();
    }

    @SuppressWarnings("unchecked")
    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopyNoNullElements(super.nodePlugins(), StopGatePlugin.class, MockTransportService.TestPlugin.class);
    }

    /** Always installs {@link NodeMocksPlugin}: its recycler fills released pages with random bytes. */
    @Override
    protected Collection<Class<? extends Plugin>> getMockPlugins() {
        Set<Class<? extends Plugin>> mocks = new LinkedHashSet<>(super.getMockPlugins());
        mocks.add(NodeMocksPlugin.class);
        return mocks;
    }

    public void testLocalPrimaryReadsBatchAfterTransportStops() throws Exception {
        final String node = internalCluster().startNode();
        final String index = "test-batch";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        // only columnar and time-series indices index a batch as a batch; others parse it row by row
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                // strict, so the primary needs no mapping update from the master, which stops before the transport
                .setMapping("""
                    {"dynamic": "strict", "properties": {"name": {"type": "keyword"}, "value": {"type": "long"}}}""")
        );
        ensureGreen(index);

        final AtomicBoolean primaryGotBatch = new AtomicBoolean();
        MockTransportService.getInstance(node)
            .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                if (request instanceof ConcreteShardRequest<?> concrete
                    && concrete.getRequest() instanceof BulkShardRequest bulkShardRequest
                    && bulkShardRequest.getBulkShardBatch() != null) {
                    primaryGotBatch.set(true);
                }
                handler.messageReceived(request, channel, task);
            });

        // two chunks, so the primary maps the second chunk after the gate opens; at most 10000, the search result window
        final int numDocs = randomIntBetween(ShardBatchIndexer.BATCH_CHUNK_SIZE + 1, 2 * ShardBatchIndexer.BATCH_CHUNK_SIZE);
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id(Integer.toString(i))
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "doc-" + i, "value", valueOf(i)))
            );
        }
        final CountDownLatch primaryWaiting = new CountDownLatch(1);
        GATE.set(new CountDownLatch(1));
        PRIMARY_WAITING.set(primaryWaiting);
        final PlainActionFuture<BulkResponse> bulkFuture = new PlainActionFuture<>();
        client(node).bulk(bulkRequest, bulkFuture);
        safeAwait(primaryWaiting);
        assertTrue("the shard request carried no batch, so this test checks nothing", primaryGotBatch.get());

        // the transport fails the coordinator's shard request, then the gate lets the primary go on before the shard closes
        internalCluster().restartNode(node);
        assertTrue(bulkFuture.isDone());

        ensureGreen(index);
        refresh(index);
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(numDocs).setTrackTotalHits(true), response -> {
            assertThat("the primary indexed every document", response.getHits().getTotalHits().value(), equalTo((long) numDocs));
            for (SearchHit hit : response.getHits()) {
                final int i = Integer.parseInt(hit.getId());
                final Map<String, Object> source = hit.getSourceAsMap();
                assertThat(hit.getId(), source.get("name"), equalTo("doc-" + i));
                assertThat(hit.getId(), ((Number) source.get("value")).longValue(), equalTo(valueOf(i)));
            }
        });
    }

    /** Spreads values over all 8 bytes, so a page refilled with one random byte cannot decode as the right value. */
    private static long valueOf(int i) {
        return 0x0102030405060708L * (i + 1);
    }

    private static ThreadPoolStats.Stats writeStats(ThreadPool threadPool) {
        for (ThreadPoolStats.Stats stats : threadPool.stats()) {
            if (stats.name().equals(ThreadPool.Names.WRITE)) {
                return stats;
            }
        }
        throw new AssertionError("no write pool");
    }

    public static class StopGatePlugin extends Plugin {
        @Override
        public void onIndexModule(IndexModule indexModule) {
            indexModule.addIndexOperationListener(new IndexingOperationListener() {
                @Override
                public IndexOperationBatch preIndexBatch(ShardId shardId, IndexOperationBatch batch) {
                    final CountDownLatch primaryWaiting = PRIMARY_WAITING.getAndSet(null);
                    if (primaryWaiting != null) {
                        final CountDownLatch gate = GATE.get();
                        primaryWaiting.countDown();
                        safeAwait(gate, TimeValue.timeValueSeconds(30));
                    }
                    return batch;
                }
            });
        }

        @Override
        public Collection<?> createComponents(PluginServices services) {
            return List.of(new StopGate(services.threadPool()));
        }
    }

    /**
     * Plugin components stop after the transport and before the indices service. On stop this one opens {@link #GATE} and waits
     * until the write pool is idle, so the primary finishes while its shard is still open.
     */
    private static class StopGate extends AbstractLifecycleComponent {
        private final ThreadPool threadPool;

        StopGate(ThreadPool threadPool) {
            this.threadPool = threadPool;
        }

        @Override
        protected void doStart() {}

        @Override
        protected void doStop() {
            final CountDownLatch gate = GATE.getAndSet(null);
            if (gate != null) {
                gate.countDown();
                assertTrue(waitUntil(() -> {
                    ThreadPoolStats.Stats stats = writeStats(threadPool);
                    return stats.active() == 0 && stats.queue() == 0;
                }, 30, TimeUnit.SECONDS));
            }
        }

        @Override
        protected void doClose() {}
    }
}
