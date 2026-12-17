/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.WriteRequest.RefreshPolicy;
import org.elasticsearch.cluster.action.index.MappingUpdatedAction;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.MockBytesRefRecycler;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Tests that a bulk primary holds the batch of its request for the whole primary phase, so that a primary on the coordinating node
 * can read it after the coordinator released it.
 */
public class TransportShardBulkActionPrimaryBatchTests extends ESTestCase {

    private ThreadPool threadPool;
    private ClusterService clusterService;
    private MockTransportService transportService;
    private MockBytesRefRecycler recycler;

    @Before
    public void createServices() {
        threadPool = new TestThreadPool(getTestName());
        clusterService = ClusterServiceUtils.createClusterService(threadPool);
        transportService = MockTransportService.createNewService(
            Settings.EMPTY,
            VersionInformation.CURRENT,
            TransportVersion.current(),
            threadPool
        );
        recycler = new MockBytesRefRecycler();
    }

    @After
    public void closeServices() throws IOException {
        IOUtils.close(transportService, clusterService, () -> terminate(threadPool), recycler);
    }

    public void testPrimaryHoldsBatchAfterCoordinatorReleasesIt() throws IOException {
        TransportShardBulkAction action = createAction(Settings.EMPTY);
        BulkShardRequest request = requestWithBatch();
        SourceBatch batch = request.getBulkShardBatch().getBatch();

        Releasable primaryLimits = action.checkPrimaryLimits(request, true, false);
        batch.close();
        assertThat("released the primary's batch", recycler.activePageCount(), greaterThan(0));
        for (int i = 0; i < batch.docCount(); i++) {
            assertNotNull(batch.row(i));
        }

        primaryLimits.close();
        assertThat(recycler.activePageCount(), equalTo(0));
    }

    public void testPrimaryRejectsReleasedBatch() throws IOException {
        IndexingPressure indexingPressure = new IndexingPressure(Settings.EMPTY);
        TransportShardBulkAction action = createAction(Settings.EMPTY, indexingPressure);
        BulkShardRequest request = requestWithBatch();
        request.getBulkShardBatch().getBatch().close();

        expectThrows(IllegalStateException.class, () -> action.checkPrimaryLimits(request, true, false));
        assertThat("charged a rejected primary", indexingPressure.stats().getCurrentPrimaryBytes(), equalTo(0L));
    }

    /** Only a primary rerouted from another node checks the limits: a local reroute counted its bytes on the coordinator. */
    public void testPrimaryReleasesBatchWhenLimitsReject() throws IOException {
        Settings settings = Settings.builder().put(IndexingPressure.MAX_INDEXING_BYTES.getKey(), "1b").build();
        TransportShardBulkAction action = createAction(settings);
        BulkShardRequest request = requestWithBatch();
        SourceBatch batch = request.getBulkShardBatch().getBatch();

        expectThrows(EsRejectedExecutionException.class, () -> action.checkPrimaryLimits(request, false, false));
        batch.close();
        assertThat("the rejected primary kept its reference", recycler.activePageCount(), equalTo(0));
    }

    private TransportShardBulkAction createAction(Settings settings) {
        return createAction(settings, new IndexingPressure(settings));
    }

    private TransportShardBulkAction createAction(Settings settings, IndexingPressure indexingPressure) {
        return new TransportShardBulkAction(
            settings,
            transportService,
            clusterService,
            null, // indices service is unused: only the primary limits run
            threadPool,
            null, // shard state action is unused: nothing replicates
            new MappingUpdatedAction(Settings.EMPTY, ClusterSettings.createBuiltInClusterSettings()),
            null, // update helper is unused: no item runs
            ActionFilters.EMPTY,
            indexingPressure,
            EmptySystemIndices.INSTANCE,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            DocumentParsingProvider.EMPTY_INSTANCE,
            BigArrays.NON_RECYCLING_INSTANCE
        );
    }

    /** A request for a batch built in pooled pages of {@link #recycler}, as the coordinating node builds it. */
    private BulkShardRequest requestWithBatch() throws IOException {
        int docCount = between(1, 20);
        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder(recycler)) {
            for (int i = 0; i < docCount; i++) {
                encoder.addDocument(new BytesArray("{\"i\":" + i + "}"), XContentType.JSON, 0);
            }
            batch = encoder.buildPartition(0);
        }
        BulkShardRequest request = new BulkShardRequest(
            new ShardId("index", "_na_", 0),
            SplitShardCountSummary.fromInt(1),
            RefreshPolicy.NONE,
            new BulkItemRequest[0],
            false
        );
        request.setBulkShardBatch(new BulkShardBatch(batch));
        assertThat(recycler.activePageCount(), greaterThan(0));
        return request;
    }
}
