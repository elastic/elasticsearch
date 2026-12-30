/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.elasticsearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.PluggableDirectoryMetricsHolder;
import org.elasticsearch.index.store.SelfAccountingIndexInput;
import org.elasticsearch.index.store.StoreMetrics;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.test.junit.annotations.TestIssueLogging;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.stateless.AbstractStatelessPluginIntegTestCase;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryPlugin;
import org.elasticsearch.xpack.stateless.StatelessMockRepositoryStrategy;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.cache.reader.MutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.commits.BatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.SearchEngine;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.elasticsearch.index.query.QueryBuilders.boolQuery;
import static org.elasticsearch.index.query.QueryBuilders.rangeQuery;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.rest.RestStatus.NOT_FOUND;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_UPLOAD_VBCC_MAX_AGE;
import static org.elasticsearch.xpack.stateless.recovery.TransportStatelessUnpromotableRelocationAction.START_HANDOFF_ACTION_NAME;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class PointInTimeRelocationIT extends AbstractStatelessPluginIntegTestCase {

    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        var plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(TestUtils.StatelessPluginWithTrialLicense.class);
        plugins.add(PITRelocationTestPlugin.class);
        plugins.add(StatelessMockRepositoryPlugin.class);
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    /**
     * Stateless plugin that wraps every {@link SearchDirectory} with a tracking subclass.
     * The tracker records any {@link IndexInput}s that are still open when the directory closes,
     * exposing reader-manager leaks as test failures.
     */
    public static class PITRelocationTestPlugin extends TestUtils.StatelessPluginWithTrialLicense {

        public PITRelocationTestPlugin(Settings settings) {
            super(settings);
        }

        @Override
        protected SearchDirectory createSearchDirectory(
            StatelessSharedBlobCacheService cacheService,
            CacheBlobReaderService cacheBlobReaderService,
            MutableObjectStoreUploadTracker objectStoreUploadTracker,
            ShardId shardId,
            IndexVersion creationVersion
        ) {
            return new TrackingSearchDirectory(cacheService, cacheBlobReaderService, objectStoreUploadTracker, shardId, creationVersion);
        }

        private static class TrackingSearchDirectory extends SearchDirectory {

            /** Maps the unwrapped delegate IndexInput to its file name so we can report what was leaked. */
            private final Map<IndexInput, String> openInputs = new ConcurrentHashMap<>();

            TrackingSearchDirectory(
                StatelessSharedBlobCacheService cacheService,
                CacheBlobReaderService cacheBlobReaderService,
                MutableObjectStoreUploadTracker objectStoreUploadTracker,
                ShardId shardId,
                IndexVersion creationVersion
            ) {
                super(cacheService, cacheBlobReaderService, objectStoreUploadTracker, shardId, randomBoolean(), creationVersion);
            }

            @Override
            protected IndexInput doOpenInput(String name, IOContext context, BlobFileRanges blobFileRanges) {
                final IndexInput delegate = super.doOpenInput(name, context, blobFileRanges);
                openInputs.put(delegate, name);
                return new TrackedIndexInput(name, delegate);
            }

            @Override
            public void close() throws IOException {
                super.close();
                assert openInputs.isEmpty() : "open inputs " + openInputs.values() + " not closed";
            }

            private final class TrackedIndexInput extends FilterIndexInput implements SelfAccountingIndexInput {
                private final AtomicBoolean closed = new AtomicBoolean(false);

                TrackedIndexInput(String name, IndexInput delegate) {
                    super("tracked(" + name + ")", delegate);
                }

                @Override
                public void accountBytesReadTo(PluggableDirectoryMetricsHolder<StoreMetrics> holder) {
                    asInstanceOf(SelfAccountingIndexInput.class, in).accountBytesReadTo(holder);
                }

                @Override
                public void close() throws IOException {
                    if (closed.compareAndSet(false, true)) {
                        try {
                            super.close();
                        } finally {
                            openInputs.remove(in);
                        }
                    }
                }
            }
        }
    }

    @Override
    protected Settings.Builder nodeSettings() {
        return super.nodeSettings().put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            // ensure that we don't upload immediately to the object store, since some tests rely on it
            .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 100)
            .put(disableIndexingDiskAndMemoryControllersNodeSettings());
    }

    private final Settings nodeSettings = Settings.builder()
        // speed up search context keepalive checks
        .put(SearchService.KEEPALIVE_INTERVAL_SETTING.getKey(), TimeValue.timeValueSeconds(1))
        .put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
        // ensure that we don't upload immediately to the object store, since some tests rely on it
        .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 100)
        .put(disableIndexingDiskAndMemoryControllersNodeSettings())
        .build();

    /**
     * Stress-tests PIT relocation with a large number of open PITs to verify that the receiving
     * node does not run out of memory (OOM) when it shares one {@code SharedPITCommitReader}
     * per distinct commit across all relocated PITs referencing that commit, rather than opening
     * a separate {@link org.apache.lucene.index.StandardDirectoryReader} per PIT.
     */
    public void testPointInTimeRelocationManyPits() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = 6;
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);

        var testDataSetup = commonTestdataSetup(indexName, numberOfShards);

        var pitId1 = testDataSetup.pitId1;
        var numDocs_pit1 = testDataSetup.numDocs_pit1;
        var pitId2 = testDataSetup.pitId2;
        var numDocs_pit2 = testDataSetup.numDocs_pit2;

        int lotsOfPits = 2000;
        Set<BytesReference> lotsOfPitsIds = new HashSet<>(lotsOfPits);
        for (int i = 0; i < lotsOfPits / 2; i++) {
            var pointInTimeId = openPointInTime(indexName, TimeValue.timeValueMinutes(5)).getPointInTimeId();
            lotsOfPitsIds.add(pointInTimeId);
        }

        // index even some more documents
        int additionalDocs = randomIntBetween(1, 100);
        indexDocs(indexName, additionalDocs);
        flushAndRefresh(indexName);

        for (int i = 0; i < lotsOfPits / 2; i++) {
            var pointInTimeId = openPointInTime(indexName, TimeValue.timeValueMinutes(5)).getPointInTimeId();
            lotsOfPitsIds.add(pointInTimeId);
        }
        flushAndRefresh(indexName);
        forceMerge(true);

        // check both PITs with the initial search node
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId1));
            assertHitCount(resp, numDocs_pit1);
        });
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId2));
            assertHitCount(resp, numDocs_pit2);
        });
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, numDocs_pit2 + additionalDocs); });
        SearchService searchService1 = internalCluster().getInstance(SearchService.class, searchNodeA);

        var searchNodeB = startSearchNode(nodeSettings);

        SearchService searchService2 = internalCluster().getInstance(SearchService.class, searchNodeB);
        logger.info("Current search node: " + searchNodeA);
        logger.info("Next search node: " + searchNodeB);

        var startHandOffSent = new CountDownLatch(1);
        MockTransportService.getInstance(searchNodeB).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.equals(START_HANDOFF_ACTION_NAME)) {
                startHandOffSent.countDown();
                assertThat(connection.getNode().getName(), is(equalTo(searchNodeA)));
            }
            connection.sendRequest(requestId, action, request, options);
        });

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA));
        safeAwait(startHandOffSent);
        ensureGreen(indexName);
        assertBusy(
            () -> { assertEquals("Open contexts after shard relocation.", 0, searchService1.getActivePITContexts()); },
            15,
            TimeUnit.SECONDS
        );

        // stop the current search node in some cases, this i.e. checks that we close contexts after relocation and don't leak open contexts
        boolean stopFirstNode = true;
        if (stopFirstNode) {
            internalCluster().stopNode(searchNodeA);
            logger.info("Search node " + searchNodeA + " stopped.");
            assertThat(internalCluster().nodesInclude(indexName), not(hasItem(searchNodeA)));
        }
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeB));

        // search should still work without PIT
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, numDocs_pit2 + additionalDocs); });

        AtomicReference<BytesReference> updated_pit1 = new AtomicReference<>();
        AtomicReference<BytesReference> updated_pit2 = new AtomicReference<>();
        // search with PIT should still work
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertFalse("pit1 should have changed.", isEquivalentId(resp.pointInTimeId(), pitId1));
            assertHitCount(resp, numDocs_pit1);
            updated_pit1.set(resp.pointInTimeId());
        });
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)), resp -> {
            assertFalse("pit2 should have changed.", isEquivalentId(resp.pointInTimeId(), pitId2));
            assertHitCount(resp, numDocs_pit2);
            updated_pit2.set(resp.pointInTimeId());
        });

        assertBusy(
            // six shards per PIT, we have 2000 for the stress test and 2 pits from the test data setup, so adding 12 for that
            () -> assertEquals("Expected all PIT contexts to be relocated.", lotsOfPits * 6 + 12, searchService2.getActivePITContexts()),
            15,
            TimeUnit.SECONDS
        );

        // Close the stress PITs. After relocation the PIT ID encodes the source node; a search
        // response carries the updated ID encoding the target node, which is required for the
        // close request to reach the right node.
        for (var lotsOfPitId : lotsOfPitsIds) {
            var updatedId = new BytesReference[] { lotsOfPitId };
            assertResponse(
                prepareSearch().setSize(0).setPointInTime(new PointInTimeBuilder(lotsOfPitId)),
                resp -> updatedId[0] = resp.pointInTimeId()
            );
            closePointInTime(updatedId[0]);
        }

        // close the PIT
        assertClosePit(updated_pit1.get(), numberOfShards);
        assertClosePit(updated_pit2.get(), numberOfShards);
    }

    /**
     * Verifies that PIT contexts opened against an unflushed index state (where the backing
     * BCC has not been uploaded to the object store) are correctly relocated to a new search node.
     * Multiple refreshes open PITs at different VBCC positions, and updates/deletes are interleaved
     * to exercise tombstone and version-conflict handling during relocation.
     */
    public void testPointInTimeRelocationPitOnUnflushedIndexState() throws Exception {

        var testNodeSettings = Settings.builder().put(nodeSettings).put(STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1)).build();

        var indexNode = startMasterAndIndexNode(testNodeSettings);
        var searchNodeA = startSearchNode(testNodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = 6;
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);

        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);

        record PitSnapshot(BytesReference pitId, int expectedDocs, int expectedUpdatedDocs) {}
        List<PitSnapshot> pits = new ArrayList<>();
        List<String> allDocIds = new ArrayList<>();
        Set<String> updatedDocIds = new HashSet<>();
        AtomicInteger currentDocCount = new AtomicInteger(0);

        // Runs an index-only round: indexes new docs, refreshes, opens a PIT
        Runnable indexOnlyRound = () -> {
            int newDocs = randomIntBetween(10, 50);
            var bulk = indexDocs(indexName, newDocs);
            allDocIds.addAll(Arrays.stream(bulk.getItems()).map(BulkItemResponse::getId).toList());
            refresh(indexName);
            int totalDocs = currentDocCount.addAndGet(newDocs);

            var vbcc = commitService.getCurrentVirtualBcc(shardId);
            awaitUntilSearchNodeGetsCommit(indexName, vbcc.getMaxGeneration());
            var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(5)).getPointInTimeId();
            pits.add(new PitSnapshot(pitId, totalDocs, updatedDocIds.size()));
        };

        // Runs a mutating round: updates + deletes + new docs, refreshes, opens a PIT
        Runnable mutatingRound = () -> {
            int updateCount = randomIntBetween(1, Math.max(1, allDocIds.size() / 4));
            List<String> idsToUpdate = randomSubsetOf(updateCount, allDocIds);
            var updateBulk = client().prepareBulk();
            for (String id : idsToUpdate) {
                updateBulk.add(client().prepareIndex(indexName).setId(id).setSource(Map.of("value", "updated")));
            }
            assertNoFailures(updateBulk.get());
            updatedDocIds.addAll(idsToUpdate);

            List<String> deleteCandidates = new ArrayList<>(allDocIds);
            deleteCandidates.removeAll(idsToUpdate);
            int deleteCount = randomIntBetween(1, Math.max(1, deleteCandidates.size() / 4));
            List<String> idsToDelete = randomSubsetOf(deleteCount, deleteCandidates);
            var deleteBulk = client().prepareBulk();
            for (String id : idsToDelete) {
                deleteBulk.add(client().prepareDelete(indexName, id));
            }
            assertNoFailures(deleteBulk.get());
            allDocIds.removeAll(idsToDelete);
            updatedDocIds.removeAll(idsToDelete);
            currentDocCount.addAndGet(-idsToDelete.size());

            int newDocs = randomIntBetween(1, 50);
            var bulk = indexDocs(indexName, newDocs);
            allDocIds.addAll(Arrays.stream(bulk.getItems()).map(BulkItemResponse::getId).toList());
            refresh(indexName);
            int totalDocs = currentDocCount.addAndGet(newDocs);

            var vbcc = commitService.getCurrentVirtualBcc(shardId);
            awaitUntilSearchNodeGetsCommit(indexName, vbcc.getMaxGeneration());
            var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(5)).getPointInTimeId();
            pits.add(new PitSnapshot(pitId, totalDocs, updatedDocIds.size()));
        };

        // always run at least one indexing-only and mutation round first
        indexOnlyRound.run();
        mutatingRound.run();
        int numberOfRounds = randomIntBetween(0, 10);
        for (int i = 0; i < numberOfRounds; i++) {
            if (randomBoolean()) {
                indexOnlyRound.run();
            } else {
                mutatingRound.run();
            }
        }

        int totalPits = pits.size();
        int latestDocCount = pits.getLast().expectedDocs;

        // Verify all PITs before relocation
        for (int i = 0; i < totalPits; i++) {
            var pit = pits.get(i);
            int idx = i;
            assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pit.pitId)), resp -> {
                assertThat("pit[" + idx + "] id should not change before relocation", resp.pointInTimeId(), equalTo(pit.pitId));
                assertHitCount(resp, pit.expectedDocs);
            });
            if (pit.expectedUpdatedDocs > 0) {
                assertResponse(
                    prepareSearch().setPointInTime(new PointInTimeBuilder(pit.pitId)).setQuery(termQuery("value", "updated")),
                    resp -> assertHitCount(resp, pit.expectedUpdatedDocs)
                );
            }
        }
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, latestDocCount); });

        // Relocate shards to a new search node
        var searchNodeB = startSearchNode(testNodeSettings);
        SearchService searchService1 = internalCluster().getInstance(SearchService.class, searchNodeA);
        SearchService searchService2 = internalCluster().getInstance(SearchService.class, searchNodeB);

        var startHandOffSent = new CountDownLatch(1);
        MockTransportService.getInstance(searchNodeB).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.equals(START_HANDOFF_ACTION_NAME)) {
                startHandOffSent.countDown();
                assertThat(connection.getNode().getName(), is(equalTo(searchNodeA)));
            }
            connection.sendRequest(requestId, action, request, options);
        });

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA));
        safeAwait(startHandOffSent);
        ensureGreen(indexName);
        assertBusy(
            () -> { assertEquals("Open contexts after shard relocation.", 0, searchService1.getActivePITContexts()); },
            15,
            TimeUnit.SECONDS
        );

        internalCluster().stopNode(searchNodeA);
        logger.info("Search node " + searchNodeA + " stopped.");
        assertThat(internalCluster().nodesInclude(indexName), not(hasItem(searchNodeA)));
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeB));

        assertBusy(
            () -> assertEquals(
                "Expected all PIT contexts to be relocated.",
                totalPits * numberOfShards,
                searchService2.getActivePITContexts()
            ),
            15,
            TimeUnit.SECONDS
        );

        // Regular search should still work
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, latestDocCount); });

        // PIT searches should still work after relocation
        List<BytesReference> updatedPitIds = new ArrayList<>();
        for (int i = 0; i < totalPits; i++) {
            var pit = pits.get(i);
            int idx = i;
            assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pit.pitId)), resp -> {
                assertFalse("pit[" + idx + "] should have changed after relocation.", isEquivalentId(resp.pointInTimeId(), pit.pitId));
                assertHitCount(resp, pit.expectedDocs);
                updatedPitIds.add(resp.pointInTimeId());
            });
            if (pit.expectedUpdatedDocs > 0) {
                var relocatedPitId = updatedPitIds.getLast();
                assertResponse(
                    prepareSearch().setPointInTime(new PointInTimeBuilder(relocatedPitId)).setQuery(termQuery("value", "updated")),
                    resp -> assertHitCount(resp, pit.expectedUpdatedDocs)
                );
            }
        }

        for (BytesReference updatedPitId : updatedPitIds) {
            assertClosePit(updatedPitId, numberOfShards);
        }
    }

    public void testPointInTimeRelocation() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = randomIntBetween(1, 5);
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);

        var testDataSetup = commonTestdataSetup(indexName, numberOfShards);

        var pitId1 = testDataSetup.pitId1;
        var numDocs_pit1 = testDataSetup.numDocs_pit1;
        var pitId2 = testDataSetup.pitId2;
        var numDocs_pit2 = testDataSetup.numDocs_pit2;

        // index even some more documents
        int additionalDocs = randomIntBetween(1, 100);
        indexDocs(indexName, additionalDocs);
        flushAndRefresh(indexName);

        // check both PITs with the initial search node
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId1));
            assertHitCount(resp, numDocs_pit1);
        });
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId2));
            assertHitCount(resp, numDocs_pit2);
        });
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, numDocs_pit2 + additionalDocs); });

        var searchNodeCurrent = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeA : searchNodeB;
        var searchNodeNext = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeB : searchNodeA;

        SearchService searchService1 = internalCluster().getInstance(SearchService.class, searchNodeCurrent);
        SearchService searchService2 = internalCluster().getInstance(SearchService.class, searchNodeNext);
        assertEquals(numberOfShards * 2, searchService1.getActivePITContexts() + searchService2.getActivePITContexts());

        logger.info("Current search node: " + searchNodeCurrent);
        logger.info("Next search node: " + searchNodeNext);

        var startHandOffSent = new CountDownLatch(1);
        MockTransportService.getInstance(searchNodeNext).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.equals(START_HANDOFF_ACTION_NAME)) {
                startHandOffSent.countDown();
                assertThat(connection.getNode().getName(), is(equalTo(searchNodeCurrent)));
            }
            connection.sendRequest(requestId, action, request, options);
        });

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeCurrent));
        safeAwait(startHandOffSent);
        ensureGreen(indexName);
        waitForNoPITContextOnNode(searchNodeCurrent, 5);

        // stop the current search node in some cases, this i.e. checks that we close contexts after relocation and don't leak open contexts
        boolean stopFirstNode = randomBoolean();
        if (stopFirstNode) {
            internalCluster().stopNode(searchNodeCurrent);
            logger.info("Search node " + searchNodeCurrent + " stopped.");
            assertThat(internalCluster().nodesInclude(indexName), not(hasItem(searchNodeCurrent)));
        }
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeNext));

        // search should still work without PIT
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, numDocs_pit2 + additionalDocs); });

        AtomicReference<BytesReference> updated_pit1 = new AtomicReference<>();
        AtomicReference<BytesReference> updated_pit2 = new AtomicReference<>();
        // search with PIT should still work
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertFalse("pit1 should have changed.", isEquivalentId(resp.pointInTimeId(), pitId1));
            assertHitCount(resp, numDocs_pit1);
            updated_pit1.set(resp.pointInTimeId());
        });
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)), resp -> {
            assertFalse("pit2 should have changed.", isEquivalentId(resp.pointInTimeId(), pitId2));
            assertHitCount(resp, numDocs_pit2);
            updated_pit2.set(resp.pointInTimeId());
        });

        // repeated search with either updated or old PIT should still work and not change the PIT further
        BytesReference oldOrNewPit = randomBoolean() ? pitId1 : updated_pit1.get();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(oldOrNewPit)), resp -> {
            assertTrue("pit1 should not have changed further.", isEquivalentId(resp.pointInTimeId(), updated_pit1.get()));
            assertHitCount(resp, numDocs_pit1);
            updated_pit1.set(resp.pointInTimeId());
        });
        oldOrNewPit = randomBoolean() ? pitId2 : updated_pit2.get();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(oldOrNewPit)), resp -> {
            assertTrue("pit2 should not have changed further.", isEquivalentId(resp.pointInTimeId(), updated_pit2.get()));
            assertHitCount(resp, numDocs_pit2);
            updated_pit2.set(resp.pointInTimeId());
        });

        // close the PIT
        assertClosePit(updated_pit1.get(), numberOfShards);
        assertClosePit(updated_pit2.get(), numberOfShards);
        assertEquals("Open contexts on node " + searchNodeCurrent + ".", 0L, searchService1.getActivePITContexts());
        assertEquals("Open contexts on node " + searchNodeNext + ".", 0L, searchService2.getActivePITContexts());
    }

    public void testNoPointInTimeRelocationWithSettingDisabled() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = randomIntBetween(1, 5);
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);

        // make sure all shards initially land on one search node
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeB), indexName);
        var testDataSetup = commonTestdataSetup(indexName, numberOfShards);

        var pitId1 = testDataSetup.pitId1;
        var numDocs_pit1 = testDataSetup.numDocs_pit1;
        var pitId2 = testDataSetup.pitId2;
        var numDocs_pit2 = testDataSetup.numDocs_pit2;

        // index even some more documents
        int additionalDocs = randomIntBetween(1, 100);
        indexDocs(indexName, additionalDocs);
        flushAndRefresh(indexName);

        // check both PITs with the initial search node
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId1));
            assertHitCount(resp, numDocs_pit1);
        });
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId2));
            assertHitCount(resp, numDocs_pit2);
        });

        var searchNodeCurrent = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeA : searchNodeB;
        var searchNodeNext = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeB : searchNodeA;

        SearchService searchService1 = internalCluster().getInstance(SearchService.class, searchNodeCurrent);
        SearchService searchService2 = internalCluster().getInstance(SearchService.class, searchNodeNext);
        assertEquals(numberOfShards * 2, searchService1.getActivePITContexts() + searchService2.getActivePITContexts());

        logger.info("Current search node: " + searchNodeCurrent);
        logger.info("Next search node: " + searchNodeNext);

        // disable PIT relocation via setting
        assertAcked(
            clusterAdmin().updateSettings(
                new ClusterUpdateSettingsRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).persistentSettings(
                    Settings.builder().put(SearchService.PIT_RELOCATION_ENABLED.getKey(), false)
                )
            )
        );

        var startHandOffSent = new CountDownLatch(1);
        MockTransportService.getInstance(searchNodeNext).addSendBehavior((connection, requestId, action, request, options) -> {
            if (action.equals(START_HANDOFF_ACTION_NAME)) {
                startHandOffSent.countDown();
                assertThat(connection.getNode().getName(), is(equalTo(searchNodeCurrent)));
            }
            connection.sendRequest(requestId, action, request, options);
        });

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeCurrent), indexName);
        safeAwait(startHandOffSent);
        ensureGreen(indexName);

        assertBusy(() -> {
            assertEquals("Each PIT should have opened a context per shard.", 2 * numberOfShards, searchService1.getActivePITContexts());
        }, 5, TimeUnit.SECONDS);

        // PIT search still works even though PIT relocation is disabled because the node is still alive
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertTrue("pit1 should not have changed.", isEquivalentId(resp.pointInTimeId(), pitId1));
            final TotalHits totalHits = resp.getHits().getTotalHits();
            assertTrue(
                "pit1: expected " + numDocs_pit1 + " hits but was " + totalHits,
                totalHits != null && totalHits.value() == numDocs_pit1
            );
        });
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)), resp -> {
            assertTrue("pit2 should not have changed.", isEquivalentId(resp.pointInTimeId(), pitId2));
            final TotalHits totalHits = resp.getHits().getTotalHits();
            assertTrue(
                "pit2 expected " + numDocs_pit2 + " hits but was " + totalHits,
                totalHits != null && totalHits.value() == numDocs_pit2
            );
        });

        // stop the current search node
        internalCluster().stopNode(searchNodeCurrent);
        logger.info("Search node " + searchNodeCurrent + " stopped.");
        assertThat(internalCluster().nodesInclude(indexName), not(hasItem(searchNodeCurrent)));
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeNext));

        // search should still work without PIT
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, numDocs_pit2 + additionalDocs); });

        // search with PIT will fail on all shards when the original node is gone and PIT relocation is disabled
        assertFailures(
            prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)),
            Set.of(NOT_FOUND),
            containsString("SearchContextMissingException")
        );
        assertFailures(
            prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)),
            Set.of(NOT_FOUND),
            containsString("SearchContextMissingException")
        );

        // close the PIT
        closePointInTime(pitId1);
        closePointInTime(pitId2);
        assertEquals("Open contexts on node " + searchNodeCurrent + ".", 0L, searchService1.getActivePITContexts());
        assertEquals("Open contexts on node " + searchNodeNext + ".", 0L, searchService2.getActivePITContexts());
    }

    public void testPointInTimeRelocationConcurrentSearches() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);
        // start a third search node that will always be up since we will restart both searchNodeA and searchNodeB later
        var searchCoordinationNode = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = randomIntBetween(1, 5);
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchCoordinationNode), indexName);

        var testDataSetup = commonTestdataSetup(indexName, numberOfShards);
        AtomicReference<BytesReference> pitId1 = new AtomicReference<>(testDataSetup.pitId1);
        var numDocs_pit1 = testDataSetup.numDocs_pit1;
        AtomicReference<BytesReference> pitId2 = new AtomicReference<>(testDataSetup.pitId2);
        var numDocs_pit2 = testDataSetup.numDocs_pit2;

        SearchService searchService1 = internalCluster().getInstance(SearchService.class, searchNodeA);
        SearchService searchService2 = internalCluster().getInstance(SearchService.class, searchNodeB);

        AtomicReference<Boolean> pit1SearchRunning = new AtomicReference<>(true);
        AtomicReference<Boolean> pit2SearchRunning = new AtomicReference<>(true);
        CountDownLatch latch = new CountDownLatch(40);
        AtomicReference<CountDownLatch> latchRef = new AtomicReference<>(latch);

        // start two threads that continuously search with either PIT1 or PIT2 and assert doc count until stopped
        Thread pit1SearchThread = new Thread(() -> {
            while (pit1SearchRunning.get()) {
                latchRef.get().countDown();
                assertResponse(
                    client(searchCoordinationNode).prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1.get())),
                    resp -> {
                        assertHitCount(resp, numDocs_pit1);
                        pitId1.set(resp.pointInTimeId());
                    }
                );
                // wait a bit to not flood the cluster
                safeSleep(randomTimeValue(50, 100, TimeUnit.MILLISECONDS));
            }
        });
        pit1SearchThread.start();

        Thread pit2SearchThread = new Thread(() -> {
            while (pit2SearchRunning.get()) {
                latchRef.get().countDown();
                assertResponse(
                    client(searchCoordinationNode).prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2.get())),
                    resp -> {
                        assertHitCount(resp, numDocs_pit2);
                        pitId2.set(resp.pointInTimeId());
                    }
                );
                // wait a bit to not flood the cluster
                safeSleep(randomTimeValue(50, 100, TimeUnit.MILLISECONDS));
            }
        });
        pit2SearchThread.start();

        latch.await();
        updateIndexSettings(
            Settings.builder().put("index.routing.allocation.exclude._name", String.join(",", searchNodeA, searchCoordinationNode)),
            indexName
        );
        ensureGreen(indexName);
        internalCluster().restartNode(searchNodeA);
        ensureGreen(indexName);
        logger.info("Search node " + searchNodeA + " restarted.");

        CountDownLatch latch2 = new CountDownLatch(40);
        latchRef.set(latch2);
        latch2.await();

        updateIndexSettings(
            Settings.builder().put("index.routing.allocation.exclude._name", String.join(",", searchNodeB, searchCoordinationNode)),
            indexName
        );
        ensureGreen(indexName);
        internalCluster().restartNode(searchNodeB);
        ensureGreen(indexName);
        logger.info("Search node " + searchNodeB + " restarted.");

        CountDownLatch latch3 = new CountDownLatch(40);
        latchRef.set(latch3);
        latch3.await();

        pit1SearchRunning.set(false);
        pit2SearchRunning.set(false);
        try {
            pit1SearchThread.join();
            pit2SearchThread.join();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        logger.info("Search threads stopped. Closing PITs now.");

        // close the PIT
        assertClosePit(pitId1.get(), numberOfShards);
        assertClosePit(pitId2.get(), numberOfShards);
        assertEquals("Open contexts on node " + searchNodeA + ".", 0L, searchService1.getActivePITContexts());
        assertEquals("Open contexts on node " + searchNodeB + ".", 0L, searchService2.getActivePITContexts());
    }

    @TestIssueLogging(
        issueUrl = "https://github.com/elastic/elasticsearch/issues/150288",
        value = "org.elasticsearch.action.search:TRACE,"
            + "org.elasticsearch.search.SearchService:TRACE,"
            + "co.elastic.elasticsearch.stateless.recovery.TransportStatelessUnpromotableRelocationAction:DEBUG,"
            + "co.elastic.elasticsearch.stateless.recovery.PITRelocationService:DEBUG"
    )
    public void testPointInTimeRelocationClosingSourceContexts() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = randomIntBetween(1, 5);
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);

        var testDataSetup = commonTestdataSetup(indexName, numberOfShards);
        // only use PIT1 for this test, close the other
        assertClosePit(testDataSetup.pitId2, numberOfShards);
        var searchNodeCurrent = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeA : searchNodeB;
        var searchNodeNext = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeB : searchNodeA;

        AtomicReference<BytesReference> pitId1 = new AtomicReference<>(testDataSetup.pitId1);
        var numDocs_pit1 = testDataSetup.numDocs_pit1;

        SearchService searchService1 = internalCluster().getInstance(SearchService.class, searchNodeCurrent);
        SearchService searchService2 = internalCluster().getInstance(SearchService.class, searchNodeNext);

        AtomicReference<Boolean> thread1Running = new AtomicReference<>(true);
        AtomicReference<Boolean> thread2Running = new AtomicReference<>(true);
        AtomicInteger searchCount = new AtomicInteger(0);

        // start threads that continuously search with either PIT and assert doc count until stopped
        Thread searchThread1 = new Thread(() -> {
            while (thread1Running.get()) {
                int i = searchCount.incrementAndGet();
                logger.info("Executing search t1 #" + i);
                assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1.get())), resp -> {
                    final TotalHits totalHits = resp.getHits().getTotalHits();
                    assertEquals("Wrong hits for search " + i + ", response: " + resp, numDocs_pit1, totalHits.value());
                    pitId1.set(resp.pointInTimeId());
                });
            }
        });
        searchThread1.start();

        Thread searchThread2 = new Thread(() -> {
            while (thread2Running.get()) {
                int i = searchCount.incrementAndGet();
                logger.info("Executing search t2 #" + i);
                assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1.get())), resp -> {
                    final TotalHits totalHits = resp.getHits().getTotalHits();
                    assertEquals("Wrong hits for search " + i + ", response: " + resp, numDocs_pit1, totalHits.value());
                    pitId1.set(resp.pointInTimeId());
                });
            }
        });
        searchThread2.start();

        assertBusy(
            () -> assertTrue("At least one search with pit1 should happen before we continue.", searchCount.get() > 0),
            1,
            TimeUnit.SECONDS
        );

        // relocate all shards off the first node
        updateIndexSettings(
            Settings.builder().put("index.routing.allocation.exclude._name", String.join(",", searchNodeCurrent)),
            indexName
        );
        ensureGreen(indexName);
        logger.info("Search node " + searchNodeCurrent + " excluded.");

        // All contexts on the source node should be closed once the shard has relocated away.
        waitForNoPITContextOnNode(searchNodeCurrent, 5);
        // pitId1 is updated asynchronously by the search threads, so it can briefly still hold the
        // pre-relocation id even after the source node's contexts are gone; retry until it catches up.
        assertBusy(() -> assertFalse("pit1 should have changed.", isEquivalentId(pitId1.get(), testDataSetup.pitId1)), 5, TimeUnit.SECONDS);

        thread1Running.set(false);
        thread2Running.set(false);
        try {
            searchThread1.join();
            searchThread2.join();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        logger.info("Search threads stopped. Closing PITs now.");

        // close the PIT
        assertClosePit(pitId1.get(), numberOfShards);
        assertEquals("Open contexts on node " + searchNodeCurrent + ".", 0L, searchService1.getActivePITContexts());
        assertEquals("Open contexts on node " + searchNodeNext + ".", 0L, searchService2.getActivePITContexts());
    }

    public void testPointInTimeRelocationWithUpdatesAndDeletes() {
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = 1;
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);

        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);

        // Index initial documents and collect their auto-generated IDs
        int initialDocs = randomIntBetween(20, 100);
        var bulkResponse = indexDocs(indexName, initialDocs);
        List<String> docIds = Arrays.stream(bulkResponse.getItems()).map(BulkItemResponse::getId).toList();

        final long pit1Generation;
        if (randomBoolean()) {
            flush(indexName);
            var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
            assertThat(latestUploadedBcc, is(notNullValue()));
            pit1Generation = lastUploadedCompoundCommitGeneration(latestUploadedBcc);
        } else {
            refresh(indexName);
            var currentVirtualBCC = commitService.getCurrentVirtualBcc(shardId);
            pit1Generation = currentVirtualBCC.getMaxGeneration();
        }
        awaitUntilSearchNodeGetsCommit(indexName, pit1Generation);

        // Open PIT1 capturing the initial state before any modifications
        var pitId1 = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();
        assertNotNull(pitId1);
        int numDocsPit1 = initialDocs;

        // Update a random subset of documents (update some documents — count stays the same)
        List<String> idsToUpdate = randomSubsetOf(randomIntBetween(1, initialDocs / 2), docIds);
        var updateBulk = client().prepareBulk();
        for (String id : idsToUpdate) {
            updateBulk.add(client().prepareIndex(indexName).setId(id).setSource(Map.of("value", "updated")));
        }
        assertNoFailures(updateBulk.get());

        // Delete a different random subset of documents
        List<String> remainingIds = new ArrayList<>(docIds);
        remainingIds.removeAll(idsToUpdate);
        List<String> idsToDelete = randomSubsetOf(randomIntBetween(1, Math.max(1, remainingIds.size() / 2)), remainingIds);
        var deleteBulk = client().prepareBulk();
        for (String id : idsToDelete) {
            deleteBulk.add(client().prepareDelete(indexName, id));
        }
        assertNoFailures(deleteBulk.get());

        // Index additional new documents
        int additionalDocs = randomIntBetween(1, 50);
        indexDocs(indexName, additionalDocs);
        final long pit2Generation;
        if (randomBoolean()) {
            flush(indexName);
            var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
            assertThat(latestUploadedBcc, is(notNullValue()));
            pit2Generation = lastUploadedCompoundCommitGeneration(latestUploadedBcc);
        } else {
            refresh(indexName);
            var currentVirtualBCC = commitService.getCurrentVirtualBcc(shardId);
            pit2Generation = currentVirtualBCC.getMaxGeneration();
        }
        awaitUntilSearchNodeGetsCommit(indexName, pit2Generation);

        int numDocsPit2 = initialDocs - idsToDelete.size() + additionalDocs;

        // Open PIT2 capturing the state after updates, deletes, and additions
        var pitId2 = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();
        assertNotNull(pitId2);

        // Index even more documents after PIT2
        int additionalDocsAfterPit2 = randomIntBetween(1, 100);
        indexDocs(indexName, additionalDocsAfterPit2);
        flushAndRefresh(indexName);
        int totalDocsBeforeRelocation = numDocsPit2 + additionalDocsAfterPit2;

        if (randomBoolean()) {
            forceMerge(true);
        }

        // Verify both PITs return the correct counts before relocation
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId1));
            assertHitCount(resp, numDocsPit1);
        });

        pitId2 = searchAllPagesAndAssertHitCount(pitId2, numDocsPit2);
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)).setQuery(termQuery("value", "updated")),
            resp -> assertHitCount(resp, idsToUpdate.size())
        );

        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, totalDocsBeforeRelocation); });

        var searchNodeCurrent = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeA : searchNodeB;
        var searchNodeNext = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeB : searchNodeA;

        // Relocate shards to the other search node
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeCurrent));
        ensureGreen(indexName);
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeNext));

        // search should still work without PIT
        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, totalDocsBeforeRelocation); });

        var updatedPit1 = new AtomicReference<BytesReference>();
        // PIT1 must still see the original document count (before updates/deletes)
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId1)), resp -> {
            assertHitCount(resp, numDocsPit1);
            updatedPit1.set(resp.pointInTimeId());
        });
        var maybeUpdatedPit1 = searchAllPagesAndAssertHitCount(updatedPit1.get(), numDocsPit1);
        updatedPit1.set(maybeUpdatedPit1);

        var updatedPit2 = new AtomicReference<BytesReference>();
        // PIT2 must see the count after deletes and additions (updates don't change count)
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId2)), resp -> {
            assertHitCount(resp, numDocsPit2);
            updatedPit2.set(resp.pointInTimeId());
        });
        var maybeUpdatedPit2 = searchAllPagesAndAssertHitCount(updatedPit2.get(), numDocsPit2);
        updatedPit2.set(maybeUpdatedPit2);
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(updatedPit2.get())).setQuery(termQuery("value", "updated")),
            resp -> assertHitCount(resp, idsToUpdate.size())
        );

        // Index more documents after relocation
        var indexResponseAfterRelocation = indexDocs(indexName, randomIntBetween(1, 100));
        var newDocIds = Arrays.stream(indexResponseAfterRelocation.getItems()).map(BulkItemResponse::getId).toList();
        if (randomBoolean()) {
            flush(indexName);
        } else {
            refresh(indexName);
        }

        forceMerge(true);

        // Ensure that the PIT with updates/deletes still returns the correct count after the force merge
        var maybeUpdatedPit2AfterForceMerge = searchAllPagesAndAssertHitCount(updatedPit2.get(), numDocsPit2);
        updatedPit2.set(maybeUpdatedPit2AfterForceMerge);
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(updatedPit2.get())).setQuery(termQuery("value", "updated")),
            resp -> assertHitCount(resp, idsToUpdate.size())
        );

        // Delete more documents after relocation to ensure that generational files still work properly
        var newDocIdsToDelete = randomNonEmptySubsetOf(newDocIds);
        var deleteBulkAfterRelocation = client().prepareBulk();
        for (String id : newDocIdsToDelete) {
            deleteBulkAfterRelocation.add(client().prepareDelete(indexName, id));
        }
        assertNoFailures(deleteBulkAfterRelocation.get());
        flush(indexName);
        final long generationAfterPostRelocationWrites = lastUploadedCompoundCommitGeneration(commitService.getLatestUploadedBcc(shardId));
        awaitUntilSearchNodeGetsCommit(indexName, generationAfterPostRelocationWrites);
        var totalDocsAfterRelocation = totalDocsBeforeRelocation + newDocIds.size() - newDocIdsToDelete.size();

        assertResponse(prepareSearch(), resp -> { assertHitCount(resp, totalDocsAfterRelocation); });

        // close the PITs
        closePointInTime(updatedPit1.get());
        closePointInTime(updatedPit2.get());
    }

    public void testPointInTimeRelocationReferencingTheSameCommit() throws Exception {
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);

        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);

        int numDocs = randomIntBetween(1, 100);
        indexDocs(indexName, numDocs);
        flushAndRefresh(indexName);

        var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
        assertThat(latestUploadedBcc, is(notNullValue()));
        var generation = lastUploadedCompoundCommitGeneration(latestUploadedBcc);
        awaitUntilSearchNodeGetsCommit(indexName, generation);

        var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();
        assertNotNull(pitId);

        // Verify PIT works before relocation
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> {
            assertThat(resp.pointInTimeId(), equalTo(pitId));
            assertHitCount(resp, numDocs);
        });

        var searchNodeCurrent = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeA : searchNodeB;
        var searchNodeNext = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeB : searchNodeA;

        // Relocate the search shard to the other node
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeCurrent));
        ensureGreen(indexName);
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeNext));

        // ensureGreen is not enough, the source node serves this PIT with the old id until its PIT contexts are gone.
        waitForNoPITContextOnNode(searchNodeCurrent, 5);

        // PIT search should still work after relocation, with an updated PIT id
        var updatedPitId = new AtomicReference<BytesReference>();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> {
            assertFalse("PIT id should have changed after relocation.", isEquivalentId(resp.pointInTimeId(), pitId));
            assertHitCount(resp, numDocs);
            updatedPitId.set(resp.pointInTimeId());
        });

        // Close the PIT with the updated id
        closePointInTime(updatedPitId.get());
    }

    /**
     * Verifies that when multiple PITs all reference the same Lucene commit, each relocated PIT
     * opens its own independent {@link org.apache.lucene.index.DirectoryReader} on the receiving node.
     * <p>
     * This documents the current O(PITs &times; segments) memory behaviour: because
     * {@code acquireSearcherForCommit} opens a fresh reader per incoming PIT, N PITs at the same
     * commit produce N readers rather than one shared reader. The assertion
     * {@code openReaderCount == numPits} should be flipped to {@code == 1} once the
     * {@code SharedPITCommitReader} cache is introduced.
     */
    public void testRelocatedPitsAtSameCommitHaveOneReaderPerPit() throws Exception {
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        // Pin all shards on A so B is the predictable relocation target.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeB), indexName);
        ensureGreen(indexName);

        int numDocs = randomIntBetween(1, 50);
        indexDocs(indexName, numDocs);
        flushAndRefresh(indexName);
        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);
        var latestBcc = commitService.getLatestUploadedBcc(shardId);
        assertThat(latestBcc, is(notNullValue()));
        awaitUntilSearchNodeGetsCommit(indexName, lastUploadedCompoundCommitGeneration(latestBcc));

        // Open N PITs without any intervening flush — all reference the same Lucene commit.
        int numPits = 3;
        var pitIds = new ArrayList<BytesReference>();
        for (int i = 0; i < numPits; i++) {
            pitIds.add(openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId());
        }

        // Index more docs and force-merge so searchNodeB's current reader uses entirely different
        // segments from the PIT commit, ensuring openIfChanged returns a new reader on the target.
        indexDocs(indexName, randomIntBetween(1, 50));
        flushAndRefresh(indexName);
        forceMerge(true);

        SearchService searchServiceA = internalCluster().getInstance(SearchService.class, searchNodeA);
        SearchService searchServiceB = internalCluster().getInstance(SearchService.class, searchNodeB);

        // Trigger relocation A → B.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);

        // Wait for all PIT contexts to be established on B and cleared from A.
        // A's cleanup happens asynchronously after B confirms each handoff, so both checks need assertBusy.
        assertBusy(
            () -> assertEquals("All PIT contexts should be on searchNodeB.", (long) numPits, searchServiceB.getActivePITContexts()),
            10,
            TimeUnit.SECONDS
        );
        assertBusy(
            () -> assertEquals("Source node should have no PIT contexts after relocation.", 0L, searchServiceA.getActivePITContexts()),
            10,
            TimeUnit.SECONDS
        );

        // All PITs point to the same commit, so they share one SharedPITCommitReader.
        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        assertEquals(
            "All relocated PITs at the same commit should share one SharedPITCommitReader.",
            1,
            searchEngine.getSharedPITCommitReaderCount()
        );

        // Verify all PITs still return correct results after relocation.
        // After relocation the search response carries an updated PIT ID encoding searchNodeB; use
        // that updated ID for the close request so it routes to B, not the old A node ID.
        for (var pitId : pitIds) {
            var updatedPitId = new BytesReference[] { pitId };
            assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> {
                assertHitCount(resp, numDocs);
                updatedPitId[0] = resp.pointInTimeId();
            });
            closePointInTime(updatedPitId[0]);
        }
        assertEquals(0L, searchServiceB.getActivePITContexts());
    }

    /// Reproduces a leak of a PIT context, and of the store it references, when the PIT's shard relocates back to the node
    /// that opened the PIT (A -> B -> A).
    ///
    /// The PIT context id carries A's session id. When the shard comes back to A, the handoff re-creates the context on A
    /// under a fresh local key plus a relocation mapping, but A looks up and removes ids with its own session id by their
    /// numeric id only. The reaper can then never free that context, so when the shard leaves A again, A keeps a store
    /// reference and the shard lock forever, and the shard can't be allocated back to A.
    public void testPitRelocatedBackToOriginNodeIsReleased() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        final var searchNodeA = startSearchNode(nodeSettings);
        final var searchNodeB = startSearchNode(nodeSettings);

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put("index.routing.allocation.exclude._name", searchNodeB).build());
        ensureGreen(indexName);
        final int numDocs = randomIntBetween(1, 50);
        indexDocs(indexName, numDocs);
        flushAndRefresh(indexName);
        final var shardId = new ShardId(resolveIndex(indexName), 0);

        final var searchServiceA = internalCluster().getInstance(SearchService.class, searchNodeA);
        final var searchServiceB = internalCluster().getInstance(SearchService.class, searchNodeB);
        final var nodeEnvironmentA = internalCluster().getInstance(NodeEnvironment.class, searchNodeA);

        // Open the PIT on A, its context id carries A's session id.
        final var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(5)).getPointInTimeId();
        assertEquals(1L, searchServiceA.getActivePITContexts());

        logger.info("--> relocating the search shard from [{}] to [{}]", searchNodeA, searchNodeB);
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);
        assertBusy(() -> {
            assertEquals(1L, searchServiceB.getActivePITContexts());
            assertEquals(0L, searchServiceA.getActivePITContexts());
        });

        logger.info("--> relocating the search shard back from [{}] to [{}]", searchNodeB, searchNodeA);
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeB), indexName);
        ensureGreen(indexName);
        assertBusy(() -> {
            assertEquals(1L, searchServiceA.getActivePITContexts());
            assertEquals(0L, searchServiceB.getActivePITContexts());
        });
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> assertHitCount(resp, numDocs));

        logger.info("--> relocating the search shard from [{}] to [{}] again", searchNodeA, searchNodeB);
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);
        assertBusy(() -> assertEquals(1L, searchServiceB.getActivePITContexts()));

        // The PIT context on A is marked as relocating when the shard closes, so the reaper should free it within a few
        // seconds, which releases the store and the shard lock.
        assertBusy(() -> {
            assertEquals("PIT contexts left on " + searchNodeA, 0L, searchServiceA.getActivePITContexts());
            assertThat("shards still locked on " + searchNodeA, nodeEnvironmentA.lockedShards(), not(hasItem(shardId)));
        }, 30, TimeUnit.SECONDS);

        final var updatedPitId = new AtomicReference<BytesReference>();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> {
            assertHitCount(resp, numDocs);
            updatedPitId.set(resp.pointInTimeId());
        });
        assertClosePit(updatedPitId.get(), 1);
    }

    /**
     * Verifies that no {@link IndexInput}s are leaked when the target shard's engine closes while
     * a PIT relocation handoff is in progress.
     * <p>
     * Two PITs are opened on different commits. The blob read for one of the two PIT BCCs is randomly
     * blocked so that both cleanup paths are exercised: a reader registered before engine close (cleaned
     * up by {@code relocatedPITsReadersManager}) and a reader whose registration races with engine close
     * (cleaned up in the {@code acquireSearcherForCommit} finally block).
     * <p>
     * Leaks are detected by {@link PITRelocationTestPlugin.TrackingSearchDirectory}.
     */
    public void testRelocatedPitContextsReleasedWhenShardClosedDuringHandoff() throws Exception {

        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);

        int numDocs = randomIntBetween(1, 50);
        indexDocs(indexName, numDocs);
        flushAndRefresh(indexName);
        var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
        assertThat(latestUploadedBcc, is(notNullValue()));
        long pit1BccBlobGeneration = latestUploadedBcc.primaryTermAndGeneration().generation();
        awaitUntilSearchNodeGetsCommit(indexName, lastUploadedCompoundCommitGeneration(latestUploadedBcc));

        var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();
        assertNotNull(pitId);

        indexDocs(indexName, randomIntBetween(1, 50));
        flushAndRefresh(indexName);
        // ensure that the PIT commits do not reference between them to block the blob read
        forceMerge(true);
        var latestUploadedBcc2 = commitService.getLatestUploadedBcc(shardId);
        assertThat(latestUploadedBcc2, is(notNullValue()));
        long pit2BccBlobGeneration = latestUploadedBcc2.primaryTermAndGeneration().generation();
        awaitUntilSearchNodeGetsCommit(indexName, lastUploadedCompoundCommitGeneration(latestUploadedBcc2));

        var pitId2 = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();
        assertNotNull(pitId2);

        // Index more docs so the target's current reader is on a different commit than the PIT,
        // ensuring openIfChanged returns a new reader (not null) during the handoff.
        indexDocs(indexName, randomIntBetween(1, 50));
        flushAndRefresh(indexName);
        forceMerge(true);

        var searchNodeCurrent = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeA : searchNodeB;
        var searchNodeNext = internalCluster().nodesInclude(indexName).contains(searchNodeA) ? searchNodeB : searchNodeA;

        // Block blob reads on the target for the PIT's BCC blob. This intercepts
        // acquireSearcherForCommit while it is inside openIfChanged opening the PIT commit.
        var blobReadStarted = new CountDownLatch(1);
        var blobReadBlocked = new CountDownLatch(1);
        var blobNameToBlock = BccBlob.blobNameFromGeneration(randomBoolean() ? pit1BccBlobGeneration : pit2BccBlobGeneration);
        setNodeRepositoryStrategy(searchNodeNext, new StatelessMockRepositoryStrategy() {
            @Override
            public InputStream blobContainerReadBlob(
                CheckedSupplier<InputStream, IOException> originalSupplier,
                OperationPurpose purpose,
                String blobName,
                long position,
                long length
            ) throws IOException {
                if (blobNameToBlock.equals(blobName)) {
                    blobReadStarted.countDown();
                    safeAwait(blobReadBlocked);
                }
                return super.blobContainerReadBlob(originalSupplier, purpose, blobName, position, length);
            }
        });
        // Trigger the relocation; acquireSearcherForCommit will block inside openIfChanged
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeCurrent));
        safeAwait(blobReadStarted);

        // Delete the index while one PIT relocation is opening its reader. The engine closes,
        // disposing of any PendingPITReaders already registered by the non-blocked PIT relocation.
        assertAcked(indicesAdmin().prepareDelete(indexName));

        // Unblock. The blocked PIT relocation resumes opening its reader and tries to register it
        // on a closed engine; the reader is cleaned up in the finally block.
        blobReadBlocked.countDown();
    }

    public void testRelocationWithPITReferencingPinnedGenFiles() throws Exception {
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);

        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);

        // Index initial documents and collect their auto-generated IDs
        int initialDocs = randomIntBetween(75, 100);
        var bulkResponse = indexDocs(indexName, initialDocs);
        List<String> docIds = Arrays.stream(bulkResponse.getItems()).map(BulkItemResponse::getId).toList();
        flush(indexName);

        var idDocumentInSegment1 = "random";
        {
            // First generational doc values
            var updateBulk = client().prepareBulk();
            // Update one document from segment _0 to create a generational file targeting that segment
            String updatedDoc = randomFrom(docIds);
            updateBulk.add(
                client().prepareIndex(indexName).setId(updatedDoc).setSource(Map.of("field", randomUnicodeOfCodepointLengthBetween(10, 25)))
            );
            // Add a new document to target the segment in a future update in segment _1
            updateBulk.add(
                client().prepareIndex(indexName)
                    .setId(idDocumentInSegment1)
                    .setSource(Map.of("field", randomUnicodeOfCodepointLengthBetween(10, 25)))
            );
            BulkResponse response = updateBulk.get();
            assertNoFailures(response);
            flush(indexName);
        }

        {
            var updateBulk = client().prepareBulk();
            // Update one document from segment _1 so the PIT references generational files in different commits
            updateBulk.add(
                client().prepareIndex(indexName)
                    .setId(idDocumentInSegment1)
                    .setSource(Map.of("field", randomUnicodeOfCodepointLengthBetween(10, 25)))
            );
            updateBulk.add(client().prepareIndex(indexName).setSource(Map.of("field", randomUnicodeOfCodepointLengthBetween(10, 25))));
            assertNoFailures(updateBulk.get());
            flush(indexName);
        }

        // Open the PIT capturing the second commit which would include references to generational files with two generations,
        // the first one is pinned to the initial commit generation in the blob locations
        var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
        assertThat(latestUploadedBcc, is(notNullValue()));
        awaitUntilSearchNodeGetsCommit(indexName, lastUploadedCompoundCommitGeneration(latestUploadedBcc));

        var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();
        assertNotNull(pitId);

        // Force merge so once we relocate the search shard we start with a commit without generational files
        forceMerge(true);

        var newSearchNode = startSearchNode(nodeSettings);

        // Relocate shards to the other search node
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA));
        ensureGreen(indexName);
        assertThat(internalCluster().nodesInclude(indexName), hasItem(newSearchNode));

        // ensureGreen is not enough, the source node serves this PIT with the old id until its PIT contexts are gone.
        waitForNoPITContextOnNode(searchNodeA, 5);

        // PIT search should still work after relocation, with an updated PIT id
        var updatedPitId = new AtomicReference<BytesReference>();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> {
            // We index two new documents together with the updates
            assertHitCount(resp, initialDocs + 2);
            assertFalse("PIT id should have changed after relocation.", isEquivalentId(resp.pointInTimeId(), pitId));
            updatedPitId.set(resp.pointInTimeId());
        });

        // Close the PIT with the updated id
        assertClosePit(updatedPitId.get(), 1);
    }

    /**
     * Reproduces the production failure where a relocation target opens a PIT commit whose generational files span several BCCs, with the
     * PIT commit's own BCC not yet uploaded.
     * <p>
     * We place {@code _0}'s soft-delete generational file in an uploaded BCC and {@code _1}'s in the still-unuploaded VBCC, then open a
     * PIT on that multi-BCC commit. A force-merge (without flush) followed by a refresh drops those segments from the current commit and
     * advances it past the PIT, so the files are only reachable through the PIT (and the same-commit lazy-reconstruction fallback no longer
     * applies).
     * <p>
     * Since the PIT's BCC is unuploaded, the handoff builds PIT metadata from the multi-BCC {@code SearchDirectory} and the target opens
     * the commit from scratch, requiring every generational file's BCC to be acquired at once. Without the fix (elasticsearch#159905),
     * {@code SearchDirectory#mergeMetadata} pins only one BCC, the handoff fails with "Cannot acquire [...] for generational file [...]"
     * (swallowed), no context is created, and the PIT search then fails with a missing search context. With the fix all referenced BCCs are
     * pinned and the PIT search succeeds.
     */
    public void testRelocatedPitOpensGenFilesAcrossUploadedAndUnuploadedBccs() throws Exception {
        // A high commit-count threshold plus a large max size and max age means nothing auto-uploads: the ONLY BCC upload is the single
        // explicit flush() below. In stateless a refresh performs a Lucene commit that is batched into the current VBCC but NOT queued for
        // upload, whereas a real flush() forces the current generation to be uploaded (see IndexEngine#flushHoldingLock / afterFlush). We
        // exploit that difference to place _0's soft-delete generational file into an uploaded BCC while _1's stays in an in-memory VBCC.
        final var testNodeSettings = Settings.builder()
            .put(nodeSettings)
            .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1000)
            .put(STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
            // Keep the PIT's VBCC in memory for the whole test: never let the age-based uploader flush it.
            .put(STATELESS_UPLOAD_VBCC_MAX_AGE.getKey(), TimeValue.timeValueMinutes(30))
            .build();
        final var indexNode = startMasterAndIndexNode(testNodeSettings);
        final var searchNodeA = startSearchNode(testNodeSettings);

        final var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), -1).build());
        ensureGreen(indexName);

        final var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        final var shardId = new ShardId(resolveIndex(indexName), 0);
        final var indexShard = findIndexShard(indexName);

        int totalDocs = 0;

        // Segment _0 and _1 via two refreshes (each refresh flushes the buffer into a new segment + batched, unuploaded commit).
        final int docsInSegment0 = randomIntBetween(10, 50);
        final var bulkResponseA = indexDocs(indexName, docsInSegment0, UnaryOperator.identity(), null, () -> Map.of("field", "a"));
        final List<String> docIdsSegment0 = Arrays.stream(bulkResponseA.getItems()).map(BulkItemResponse::getId).toList();
        totalDocs += docsInSegment0;
        refresh(indexName);

        final int docsInSegment1 = randomIntBetween(30, 50);
        final var bulkResponseB = indexDocs(indexName, docsInSegment1, UnaryOperator.identity(), null, () -> Map.of("field", "b"));
        final List<String> docIdsSegment1 = Arrays.stream(bulkResponseB.getItems()).map(BulkItemResponse::getId).toList();
        totalDocs += docsInSegment1;
        refresh(indexName);

        // Soft-delete a doc from _0 and refresh: _0's soft-delete generational file is written into the current (unuploaded) VBCC.
        assertNoFailures(client().prepareBulk().add(client().prepareDelete(indexName, randomFrom(docIdsSegment0))).get());
        refresh(indexName);

        // A single real flush forces the current VBCC (holding _0's soft-delete generational file) to be uploaded and starts a fresh,
        // in-memory VBCC. This is the ONLY upload in the test.
        flush(indexName);
        final long seg0DeleteCommitGeneration = indexShard.withEngine(e -> e.getLastCommittedSegmentInfos().getGeneration());
        assertBusy(() -> assertThat(latestUploadedGeneration(commitService, shardId), greaterThanOrEqualTo(seg0DeleteCommitGeneration)));

        // Soft-delete a doc from _1 and refresh (no flush): _1's soft-delete generational file lands in the fresh, still-unuploaded VBCC,
        // which becomes the PIT commit and references generational files across two BCCs (the uploaded one for _0, this one for _1).
        assertNoFailures(client().prepareBulk().add(client().prepareDelete(indexName, randomFrom(docIdsSegment1))).get());
        refresh(indexName);

        final long pitCommitGeneration = indexShard.withEngine(e -> e.getLastCommittedSegmentInfos().getGeneration());
        assertThat(pitCommitGeneration, greaterThan(seg0DeleteCommitGeneration));
        awaitUntilSearchNodeGetsCommit(indexName, pitCommitGeneration);

        final int liveDocs = totalDocs - 2; // two soft-deleted docs

        // Preconditions on the source search shard: the commit references generational files across (at least) two distinct BCCs, and
        // the newest of those BCCs (the PIT commit's own BCC) is not uploaded — the combination that forces the multi-BCC handoff path.
        {
            final var sourceShard = findSearchShard(indexName);
            final var sourceDirectory = SearchDirectory.unwrapDirectory(sourceShard.store().directory());
            try (var commitRef = sourceShard.acquireLastIndexCommit(false)) {
                final var ranges = sourceDirectory.getBlobFileRangesForFiles(commitRef.getIndexCommit().getFileNames());
                final var genFileBccs = ranges.entrySet()
                    .stream()
                    .filter(e -> StatelessCompoundCommit.isGenerationalFile(e.getKey()))
                    .map(e -> e.getValue().getBatchedCompoundCommitTermAndGeneration())
                    .collect(Collectors.toSet());
                assertThat(
                    "commit must reference generational files across at least two distinct BCCs: " + ranges,
                    genFileBccs,
                    hasSize(greaterThanOrEqualTo(2))
                );
                assertThat(
                    "at least one generational file must live in a BCC that is not uploaded: " + genFileBccs,
                    genFileBccs.stream().anyMatch(bcc -> sourceDirectory.isBccUploaded(bcc) == false),
                    is(true)
                );
            }
        }

        ensureGreen(indexName);
        assertHitCount(prepareSearch(indexName).setSize(0).setTrackTotalHits(true), liveDocs);

        // Open the PIT at the multi-BCC commit (its BCC is unuploaded).
        final var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(2)).getPointInTimeId();
        assertNotNull(pitId);

        // Force-merge (without flushing, so no upload is triggered) then refresh: the single merged segment drops the soft-deleted docs, so
        // the current commit no longer references _0's/_1's generational files, and it advances past the PIT — defeating the same-commit
        // "lazy reconstruction" fallback in SearchService#createOrGetReaderContext. The merged commit stays in the same unuploaded VBCC.
        assertNoFailures(client().admin().indices().prepareForceMerge(indexName).setMaxNumSegments(1).setFlush(false).get());
        refresh(indexName);
        final long mergedCommitGeneration = indexShard.withEngine(e -> e.getLastCommittedSegmentInfos().getGeneration());
        assertThat(mergedCommitGeneration, greaterThan(pitCommitGeneration));
        awaitUntilSearchNodeGetsCommit(indexName, mergedCommitGeneration);

        // The PIT commit's BCC must still be unuploaded, so the handoff uses the multi-BCC SearchDirectory metadata (not store-canonical).
        assertThat(latestUploadedGeneration(commitService, shardId), lessThan(pitCommitGeneration));

        // Relocate the search shard to a fresh node. The target opens the PIT commit from scratch during handoff.
        final var newSearchNode = startSearchNode(testNodeSettings);
        ensureStableCluster(3);
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);
        assertThat(internalCluster().nodesInclude(indexName), hasItem(newSearchNode));

        // The source keeps serving the old PIT id until its contexts are gone.
        waitForNoPITContextOnNode(searchNodeA, 5);

        // Regular search on the relocated shard still works.
        assertHitCount(prepareSearch(indexName).setSize(0).setTrackTotalHits(true), liveDocs);

        // The relocated PIT search must still return the doc count captured at the PIT commit. Without the fix, the handoff failed to
        // acquire one of the BCCs (swallowed) and no context was relocated, so this search fails; with the fix it succeeds.
        final var updatedPitId = new AtomicReference<BytesReference>();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> {
            assertHitCount(resp, liveDocs);
            assertFalse("PIT id should have changed after relocation.", isEquivalentId(resp.pointInTimeId(), pitId));
            updatedPitId.set(resp.pointInTimeId());
        });

        assertClosePit(updatedPitId.get(), 1);
    }

    private static long latestUploadedGeneration(StatelessCommitService commitService, ShardId shardId) {
        final var uploaded = commitService.getLatestUploadedBcc(shardId);
        return uploaded == null ? -1L : lastUploadedCompoundCommitGeneration(uploaded);
    }

    /**
     * Lucene generation of the newest compound commit contained in the uploaded BCC.
     * {@link BatchedCompoundCommit#primaryTermAndGeneration()} is the VBCC / blob key (opening commit),
     * which can be strictly older than {@link BatchedCompoundCommit#lastCompoundCommit()} when the
     * batch holds multiple commits — waiting on the former can unblock before the search shard has applied the latest CC.
     */
    private static long lastUploadedCompoundCommitGeneration(BatchedCompoundCommit latestUploadedBcc) {
        return latestUploadedBcc.lastCompoundCommit().generation();
    }

    private static void awaitUntilSearchNodeGetsCommit(String indexName, long generation) {
        var primaryTerm = findIndexShard(indexName).getOperationPrimaryTerm();
        var searchEngine = getShardEngine(findSearchShard(indexName), SearchEngine.class);
        var uploadedBCCRefreshedListener = new SubscribableListener<Long>();
        searchEngine.addPrimaryTermAndGenerationListener(primaryTerm, generation, uploadedBCCRefreshedListener);
        safeAwait(uploadedBCCRefreshedListener);
    }

    public void testPointInTimeRelocationHandoffBccReadFailureFallsBackToLazyReconstruction() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        // pin all shards on searchNodeA so it is the predictable relocation source
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeB), indexName);
        ensureGreen(indexName);

        // index docs and flush to ensure a BCC is committed to the object store
        int numDocs = randomIntBetween(1, 100);
        indexDocs(indexName, numDocs);
        flushAndRefresh(indexName);

        var pitId = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();
        assertNotNull(pitId);

        // inject a read failure on the source node for all BCC blobs to prevent PIT context transfer
        setNodeRepositoryFailureStrategy(searchNodeA, true, false, Map.of(OperationPurpose.INDICES, "stateless_commit_.*"));

        // relocate shards from searchNodeA to searchNodeB
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeB));

        // stop the source node so that its search contexts are gone
        internalCluster().stopNode(searchNodeA);

        // normal search should still work after relocation
        assertResponse(prepareSearch(), resp -> assertHitCount(resp, numDocs));

        // PIT search should also succeed: even though the BCC read failure prevented an explicit context
        // transfer during handoff, stateless search reconstructs the context on-demand.
        var updatedPitId = new AtomicReference<BytesReference>();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitId)), resp -> {
            assertHitCount(resp, numDocs);
            updatedPitId.set(resp.pointInTimeId());
        });

        closePointInTime(updatedPitId.get());
    }

    /**
     * Verifies that PIT relocation correctly handles shard search context IDs after node restarts.
     * <p>
     * When nodes restart and acquire new node IDs, subsequent PIT searches may encounter the batch query
     * optimization path ({@code canReturnNullResponseIfMatchNoDocs=true}) which returns null context IDs
     * for shards with no matching documents. This test ensures that {@code maybeReEncodeNodeIds} detects
     * the node ID change and properly reconstructs context IDs instead of writing null entries into the
     * updated PIT id.
     * <p>
     * The test opens a PIT across multiple indices, relocates and restarts all search nodes to change
     * their node IDs, then performs range queries that cause some shards to return null context instances.
     * It verifies that the response PIT id contains no null {@code ShardSearchContextId} entries and that
     * search results remain correct.
     */
    public void testPointInTimeRelocationNullContextInId() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);
        var searchNodeC = startSearchNode(nodeSettings);

        String[] indexNames = { "index1", "index2", "index3", "index4", "index5" };

        for (int i = 0; i < 5; i++) {
            assertAcked(prepareCreate(indexNames[i]).setSettings(indexSettings(6, 1).build()).setMapping("finished", "type=date"));
        }
        ensureGreen(indexNames);

        indexTestData(indexNames);

        BytesReference originalPitId = client().execute(
            TransportOpenPointInTimeAction.TYPE,
            new OpenPointInTimeRequest(indexNames).keepAlive(TimeValue.timeValueMinutes(5))
        ).actionGet().getPointInTimeId();
        assertNotNull(originalPitId);

        // Run a first search to verify the PIT works
        AtomicLong expectedHits = new AtomicLong();
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(originalPitId))
                .setQuery(rangeQuery("finished").gte("2025-02-15"))
                .setTrackTotalHits(true),
            resp -> {
                assertNotNull(resp.getHits().getTotalHits());
                assertTrue(resp.getHits().getTotalHits().value() > 0);
                expectedHits.set(resp.getHits().getTotalHits().value());
            }
        );

        // index 500 more docs not included in the open PIT
        indexTestData(indexNames);

        // Relocate shards off each search node and restart it. The restart gives each node
        // a new node ID. After this, the original PIT id references stale node IDs.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA));
        ensureGreen(indexNames);
        internalCluster().restartNode(searchNodeA);

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeB));
        ensureGreen(indexNames);
        internalCluster().restartNode(searchNodeB);

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeC));
        ensureGreen(indexNames);
        internalCluster().restartNode(searchNodeC);

        ensureGreen(indexNames);

        // check PIT still works after the update
        var updatedPitId = new AtomicReference<BytesReference>();
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(originalPitId)).setTrackTotalHits(true), resp -> {
            assertNotNull(resp.getHits().getTotalHits());
            assertTrue(resp.getHits().getTotalHits().value() > 0);
            updatedPitId.set(resp.pointInTimeId());
        });

        // Search with the original PIT id using the batch query path.
        // On each data node, after the first shard responds, subsequent shards can get canReturnNullResponseIfMatchNoDocs=true.
        // The range query matches no documents in index1 (January data vs >= Feb 15 filter), so
        // those shards hit the canReturnNullResponseIfMatchNoDocs optimization returning
        // nullInstance() with contextId=null. Since maybeReEncodeNodeIds detects the node ID change
        // for these shards, it writes null context IDs into the response PIT id.
        // Which shard executes first on each data node is non-deterministic, so we try a couple of times to make sure
        // the optimization triggers more likely.
        for (int i = 0; i < 50; i++) {
            int finalI = i;
            assertResponse(
                prepareSearch().setPointInTime(new PointInTimeBuilder(originalPitId))
                    .setQuery(rangeQuery("finished").gte("2025-02-15"))
                    .setTrackTotalHits(true),
                resp -> {
                    // check that the response PIT id has no null context IDs
                    SearchContextId decoded = SearchContextId.decode(
                        new NamedWriteableRegistry(Collections.emptyList()),
                        resp.pointInTimeId()
                    );
                    boolean hasNullContext = decoded.shards().values().stream().anyMatch(entry -> entry.getSearchContextId() == null);
                    assertFalse(
                        "Updated PIT ids should not contain SearchContextIdForNode entries with a 'null' ShardSearchContextId",
                        hasNullContext
                    );
                    // check search hit count
                    assertEquals(expectedHits.get(), resp.getHits().getTotalHits().value());
                }
            );
        }
        closePointInTime(updatedPitId.get());
    }

    private void indexTestData(String[] indexNames) {
        for (int i = 0; i < 5; i++) {
            final int month = i + 1;
            var bulkRequest = client().prepareBulk();
            for (int j = 0; j < 500; j++) {
                String date = String.format(
                    Locale.ROOT,
                    "2025-%02d-%02dT%02d:%02d:%02d.000Z",
                    month,
                    // use 28 as maximum days in month since thats also true for February dates
                    randomIntBetween(1, 28),
                    randomIntBetween(0, 23),
                    randomIntBetween(0, 59),
                    randomIntBetween(0, 59)
                );
                bulkRequest.add(client().prepareIndex(indexNames[i]).setSource(Map.of("finished", date)));
            }
            assertNoFailures(bulkRequest.get());
        }
        flushAndRefresh(indexNames);
    }

    /**
     * Verifies that PITs opened at different CC positions within the same BCC are all correctly
     * transferred during shard relocation. Three rounds of indexing with refresh-only (no flush)
     * accumulate three CCs in a single VBCC. Each PIT is matched to its CC entry when building the handoff.
     */
    public void testPointInTimeRelocationPitPositionsInBcc() throws Exception {
        // ensure three refresh cycles do not trigger a count-based VBCC upload before relocation
        var nodeSettings = Settings.builder()
            .put(this.nodeSettings)
            .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 10)
            .build();
        var indexNode = startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 1).build());
        ensureGreen(indexName);
        // pin all shards on searchNodeA so it is the predictable relocation source
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeB), indexName);
        ensureGreen(indexName);

        var commitService = internalCluster().getInstance(StatelessCommitService.class, indexNode);
        var shardId = new ShardId(resolveIndex(indexName), 0);

        // Three rounds of indexing and refresh (not flush). Each refresh creates a new Lucene commit
        // (flush-by-refresh) that is added to the VBCC without uploading it, so all three CCs
        // accumulate in the same VBCC.
        int numDocsFirst = randomIntBetween(1, 50);
        indexDocs(
            indexName,
            numDocsFirst,
            bulkRequestBuilder -> bulkRequestBuilder.add(client().prepareIndex(indexName).setSource(Map.of("value", "first")))
        );
        refresh(indexName);

        var currentVirtualBCC = commitService.getCurrentVirtualBcc(shardId);
        assertNotNull(currentVirtualBCC);

        final var firstPitGeneration = currentVirtualBCC.getMaxGeneration();
        awaitUntilSearchNodeGetsCommit(indexName, firstPitGeneration);
        final var pitFirst = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();

        int numDocsMiddle = randomIntBetween(1, 50);
        indexDocs(
            indexName,
            numDocsMiddle,
            bulkRequestBuilder -> bulkRequestBuilder.add(client().prepareIndex(indexName).setSource(Map.of("value", "middle")))
        );
        refresh(indexName);

        final var pitMiddleGeneration = currentVirtualBCC.getMaxGeneration();
        awaitUntilSearchNodeGetsCommit(indexName, pitMiddleGeneration);
        final var pitMiddle = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();

        int numDocsLast = randomIntBetween(1, 50);
        indexDocs(
            indexName,
            numDocsLast,
            bulkRequestBuilder -> bulkRequestBuilder.add(client().prepareIndex(indexName).setSource(Map.of("value", "last")))
        );
        refresh(indexName);

        final var pitLastGeneration = currentVirtualBCC.getMaxGeneration();
        awaitUntilSearchNodeGetsCommit(indexName, pitLastGeneration);
        final var pitLast = openPointInTime(indexName, TimeValue.timeValueMinutes(1)).getPointInTimeId();

        flush(indexName);

        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);
        assertThat(internalCluster().nodesInclude(indexName), hasItem(searchNodeB));
        waitForNoPITContextOnNode(searchNodeA, 5);

        AtomicReference<BytesReference> updatedPitFirst = new AtomicReference<>(pitFirst);
        AtomicReference<BytesReference> updatedPitMiddle = new AtomicReference<>(pitMiddle);
        AtomicReference<BytesReference> updatedPitLast = new AtomicReference<>(pitLast);

        // each PIT should see only the docs that were indexed before it was opened
        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitFirst)), resp -> {
            // To account for the marker document
            assertHitCount(resp, numDocsFirst + 1);
            assertFalse("pit should have changed.", isEquivalentId(resp.pointInTimeId(), pitFirst));
            updatedPitFirst.set(resp.pointInTimeId());
        });
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(updatedPitFirst.get())).setQuery(termQuery("value", "first")),
            resp -> assertHitCount(resp, 1)
        );

        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitMiddle)).setSize(1000), resp -> {
            // To account for the marker documents
            assertHitCount(resp, numDocsFirst + numDocsMiddle + 2);
            assertFalse("pit should have changed.", isEquivalentId(resp.pointInTimeId(), pitMiddle));
            updatedPitMiddle.set(resp.pointInTimeId());
        });
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(updatedPitMiddle.get()))
                .setQuery(boolQuery().should(termQuery("value", "first")).should(termQuery("value", "middle"))),
            resp -> assertHitCount(resp, 2)
        );

        assertResponse(prepareSearch().setPointInTime(new PointInTimeBuilder(pitLast)).setSize(1000), resp -> {
            // To account for the marker documents
            assertHitCount(resp, numDocsFirst + numDocsMiddle + numDocsLast + 3);
            assertFalse("pit should have changed.", isEquivalentId(resp.pointInTimeId(), pitLast));
            updatedPitLast.set(resp.pointInTimeId());
        });
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(updatedPitLast.get()))
                .setQuery(
                    boolQuery().should(termQuery("value", "first")).should(termQuery("value", "middle")).should(termQuery("value", "last"))
                ),
            resp -> assertHitCount(resp, 3)
        );

        assertClosePit(updatedPitFirst.get(), 1);
        assertClosePit(updatedPitMiddle.get(), 1);
        assertClosePit(updatedPitLast.get(), 1);
    }

    /**
     * Verifies that the five PIT relocation metrics are emitted with the expected values during a shard relocation.
     * The funnel invariant — offered == handled == re-created — is the key assertion: if any counter diverges, a
     * context is being silently dropped during handoff.
     */
    public void testPitRelocationMetricsRecorded() throws Exception {
        startMasterAndIndexNode(nodeSettings);
        var searchNodeA = startSearchNode(nodeSettings);
        var searchNodeB = startSearchNode(nodeSettings);

        var indexName = randomIdentifier();
        int numberOfShards = randomIntBetween(1, 3);
        createIndex(indexName, indexSettings(numberOfShards, 1).build());
        ensureGreen(indexName);

        // Pin all shards to searchNodeA so we have an unambiguous single source and target.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeB), indexName);
        ensureGreen(indexName);

        // Open two PITs — each creates one context per shard.
        var testDataSetup = commonTestdataSetup(indexName, numberOfShards);

        // Extra flush ensures both PIT commits are uploaded to the object store before relocation.
        // Without this, fetchOpenPitContextInfo may not find the second PIT's BCC blob in time.
        indexDocs(indexName, randomIntBetween(1, 10));
        flushAndRefresh(indexName);

        // Reset meters after setup so only the relocation event is captured.
        getTelemetryPlugin(searchNodeA).resetMeter();
        getTelemetryPlugin(searchNodeB).resetMeter();

        // Relocate all shards from searchNodeA to searchNodeB.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", searchNodeA), indexName);
        ensureGreen(indexName);
        waitForNoPITContextOnNode(searchNodeA, 5);

        getTelemetryPlugin(searchNodeA).collect();
        getTelemetryPlugin(searchNodeB).collect();

        long sourceHandoffs = getTotalLongCounterValue(PitRelocationMetrics.SOURCE_HANDOFF_COUNTER, getTelemetryPlugin(searchNodeA));
        long sourceContexts = getTotalLongCounterValue(PitRelocationMetrics.SOURCE_CONTEXTS_COUNTER, getTelemetryPlugin(searchNodeA));
        long targetResponses = getTotalLongCounterValue(PitRelocationMetrics.TARGET_RESPONSE_COUNTER, getTelemetryPlugin(searchNodeB));
        long targetContexts = getTotalLongCounterValue(PitRelocationMetrics.TARGET_CONTEXTS_COUNTER, getTelemetryPlugin(searchNodeB));
        long targetReaderContexts = getTotalLongCounterValue(
            PitRelocationMetrics.TARGET_READER_CONTEXT_COUNTER,
            getTelemetryPlugin(searchNodeB)
        );

        // One doHandleStartHandoff call per shard relocation.
        assertEquals("Source handoffs should equal number of shards.", (long) numberOfShards, sourceHandoffs);
        // Two PITs, each with one context per shard.
        assertEquals("Source contexts offered should be shards × PITs.", (long) numberOfShards * 2, sourceContexts);
        // One handlePitHandoffResponse call per shard relocation on the target.
        assertEquals("Target responses should match source handoffs.", sourceHandoffs, targetResponses);
        // The funnel invariant: offered == handled == re-created (no silent drops).
        assertEquals("Contexts handled on target must match contexts offered by source.", sourceContexts, targetContexts);
        assertEquals("Reader contexts created must match contexts handled.", targetContexts, targetReaderContexts);

        // Search with the original PIT IDs to obtain updated IDs carrying the new node routing, then
        // close those. Closing the original IDs would route to searchNodeA (stale) and free nothing,
        // leaving relocated contexts on searchNodeB to leak until keep-alive expiry.
        var updatedPit1 = new AtomicReference<BytesReference>();
        var updatedPit2 = new AtomicReference<BytesReference>();
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(testDataSetup.pitId1)),
            r -> updatedPit1.set(r.pointInTimeId())
        );
        assertResponse(
            prepareSearch().setPointInTime(new PointInTimeBuilder(testDataSetup.pitId2)),
            r -> updatedPit2.set(r.pointInTimeId())
        );
        assertClosePit(updatedPit1.get(), numberOfShards);
        assertClosePit(updatedPit2.get(), numberOfShards);
    }

    private void waitForNoPITContextOnNode(String searchNodeName, long maxWaitTimeSeconds) throws Exception {
        assertBusy(
            () -> assertEquals(
                "Node " + searchNodeName + " should have no active PIT contexts.",
                0,
                internalCluster().getInstance(SearchService.class, searchNodeName).getActivePITContexts()
            ),
            maxWaitTimeSeconds,
            TimeUnit.SECONDS
        );
    }

    private void assertClosePit(BytesReference pitId, int expectedFreedContexts) {
        ClosePointInTimeResponse closePit = closePointInTime(pitId);
        assertEquals("Closing pit should free open contexts.", expectedFreedContexts, closePit.getNumFreed());
    }

    record TestDataSetup(BytesReference pitId1, int numDocs_pit1, BytesReference pitId2, int numDocs_pit2) {}

    private TestDataSetup commonTestdataSetup(String indexName, int numberOfShards) {
        logger.info("number of shards: " + numberOfShards);

        int numDocsPit1 = randomIntBetween(1, 100);
        indexDocs(indexName, numDocsPit1);
        flushAndRefresh(indexName);

        // open a point in time
        var openPITResponse = openPointInTime(indexName, TimeValue.timeValueMinutes(5));
        BytesReference pitId1 = openPITResponse.getPointInTimeId();
        assertNotNull(pitId1);
        logger.info(
            "Original PIT id1: " + new PointInTimeBuilder(pitId1).getSearchContextId(this.writableRegistry()).toString().replace("},", "\n")
        );

        // index some more documents
        int moreDocs = randomIntBetween(1, 100);
        indexDocs(indexName, moreDocs);
        flushAndRefresh(indexName);
        int numDocs_pit2 = numDocsPit1 + moreDocs;

        // open a second point in time
        openPITResponse = openPointInTime(indexName, TimeValue.timeValueMinutes(5));
        BytesReference pitId2 = openPITResponse.getPointInTimeId();
        assertNotNull(pitId2);
        logger.info(
            "Original PIT id2: " + new PointInTimeBuilder(pitId2).getSearchContextId(this.writableRegistry()).toString().replace("},", "\n")
        );
        TestDataSetup testDataSetup = new TestDataSetup(pitId1, numDocsPit1, pitId2, numDocs_pit2);
        logger.info("TestDataSetup: " + testDataSetup);
        return testDataSetup;
    }

    private boolean isEquivalentId(BytesReference id1bytes, BytesReference id2bytes) {
        var id1 = SearchContextId.decode(this.writableRegistry(), id1bytes);
        var id2 = SearchContextId.decode(this.writableRegistry(), id2bytes);
        return id1.equals(id2);
    }

    private OpenPointInTimeResponse openPointInTime(String index, TimeValue keepAlive) {
        return client().execute(TransportOpenPointInTimeAction.TYPE, new OpenPointInTimeRequest(index).keepAlive(keepAlive)).actionGet();
    }

    private ClosePointInTimeResponse closePointInTime(BytesReference readerId) {
        return client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(readerId)).actionGet();
    }

    private static BytesReference searchAllPagesAndAssertHitCount(BytesReference pitId, int expectedNumDocs) {
        var nextPitId = new AtomicReference<>(pitId);
        var searchAfter = new AtomicReference<Object[]>();
        var totalHits = new AtomicInteger();
        var firstPage = new AtomicBoolean(true);

        do {
            var request = prepareSearch().setPointInTime(new PointInTimeBuilder(nextPitId.get()))
                .setSize(randomIntBetween(1, expectedNumDocs))
                .addSort(SortBuilders.pitTiebreaker());

            if (searchAfter.get() != null && searchAfter.get().length > 0) {
                request.searchAfter(searchAfter.get());
            }

            assertResponse(request, resp -> {
                if (firstPage.getAndSet(false)) {
                    assertHitCount(resp, expectedNumDocs);
                }
                SearchHit[] hits = resp.getHits().getHits();
                totalHits.addAndGet(hits.length);
                nextPitId.set(resp.pointInTimeId());
                if (hits.length > 0) {
                    searchAfter.set(hits[hits.length - 1].getSortValues());
                    for (SearchHit hit : hits) {
                        assertThat(hit.getSourceAsMap(), is(notNullValue()));
                    }
                } else {
                    searchAfter.set(null);
                }
            });
            assertThat(
                "pagination returned more hits than expected — likely stuck on the same page",
                totalHits.get(),
                lessThanOrEqualTo(expectedNumDocs)
            );

        } while (searchAfter.get() != null);
        assertEquals(expectedNumDocs, totalHits.get());
        return nextPitId.get();
    }

    /**
     * With two search replicas, a PIT search for a relocated shard must be answered by the relocation target. After the old node answers
     * with a shard-not-available failure, the coordinator tries the other searchable copies in random order, and the pre-existing replica
     * cannot rebuild the handed-off context once its latest commit differs from the one of the PIT. Each PIT is affected with a
     * probability of about one half, so several PITs on the same copy make the test fail reliably without a fix.
     */
    public void testPointInTimeSearchAfterRelocationWithTwoSearchReplicas() throws Exception {
        var indexNode = startMasterAndIndexNode(nodeSettings);
        for (int i = 0; i < 3; i++) {
            startSearchNode(nodeSettings);
        }
        var indexNodeClient = client(indexNode);
        var indexName = randomIdentifier();
        createIndex(indexName, indexSettings(1, 2).build());
        ensureGreen(indexName);
        indexDocs(indexName, 100);
        flushAndRefresh(indexName);

        // The PITs are spread over the two search copies, so at least half of them are on the same copy.
        var pitKeepAlive = TimeValue.timeValueSeconds(30);
        Map<String, List<BytesReference>> pitsByNodeId = new HashMap<>();
        for (int i = 0; i < 8; i++) {
            var pitId = indexNodeClient.execute(
                TransportOpenPointInTimeAction.TYPE,
                new OpenPointInTimeRequest(indexName).keepAlive(pitKeepAlive)
            ).actionGet().getPointInTimeId();
            var nodeId = new PointInTimeBuilder(pitId).getSearchContextId(writableRegistry()).shards().values().iterator().next().getNode();
            pitsByNodeId.computeIfAbsent(nodeId, k -> new ArrayList<>()).add(pitId);
        }
        var source = Collections.max(pitsByNodeId.entrySet(), Map.Entry.comparingByValue(Comparator.comparingInt(List::size)));
        var pitsOnSource = source.getValue();
        var pitSearcherId = new PointInTimeBuilder(pitsOnSource.get(0)).getSearchContextId(writableRegistry())
            .shards()
            .values()
            .iterator()
            .next()
            .getSearchContextId()
            .getSearcherId();

        // The latest commit of every copy must differ from the one of the PITs, otherwise a copy can rebuild the context lazily.
        indexDocs(indexName, 100);
        flushAndRefresh(indexName);
        assertBusy(() -> {
            var commitIds = Arrays.stream(indicesAdmin().prepareStats(indexName).get().getShards())
                .filter(shardStats -> shardStats.getCommitStats() != null)
                .map(shardStats -> shardStats.getCommitStats().getId())
                .toList();
            assertThat(commitIds, not(empty()));
            assertThat(commitIds, not(hasItem(pitSearcherId)));
        });

        // Move the copy the PITs are on. The old node keeps running, but no longer has the shard.
        var sourceNodeName = internalCluster().clusterService().state().nodes().get(source.getKey()).getName();
        assertAcked(
            indicesAdmin().prepareUpdateSettings(indexName)
                .setSettings(Settings.builder().put("index.routing.allocation.exclude._name", sourceNodeName))
        );
        ensureGreen(indexName);

        var failures = new ArrayList<String>();
        var pitsToClose = new ArrayList<BytesReference>();
        pitsByNodeId.values().stream().filter(pits -> pits != pitsOnSource).forEach(pitsToClose::addAll);
        for (var pitId : pitsOnSource) {
            try {
                assertResponse(
                    indexNodeClient.prepareSearch()
                        .setPointInTime(new PointInTimeBuilder(pitId).setKeepAlive(pitKeepAlive))
                        .setAllowPartialSearchResults(false)
                        .setSize(1),
                    response -> pitsToClose.add(response.pointInTimeId())
                );
            } catch (SearchPhaseExecutionException e) {
                pitsToClose.add(pitId);
                failures.add(e.getMessage());
            }
        }
        pitsToClose.forEach(
            pitId -> indexNodeClient.execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(pitId)).actionGet()
        );
        assertThat("PIT searches failed after relocation", failures, empty());
    }
}
