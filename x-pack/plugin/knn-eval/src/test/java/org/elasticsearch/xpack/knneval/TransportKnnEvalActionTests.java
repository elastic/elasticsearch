/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.knneval;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.admin.indices.mapping.get.GetFieldMappingsAction;
import org.elasticsearch.action.admin.indices.mapping.get.GetFieldMappingsRequest;
import org.elasticsearch.action.admin.indices.mapping.get.GetFieldMappingsResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.env.Environment;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorIndexType;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.functionscore.FunctionScoreQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.vectors.ExactKnnQueryBuilder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.search.vectors.RescoreVectorBuilder;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockUtils;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests recall aggregation and the ordered execution of baseline and candidate searches. */
public class TransportKnnEvalActionTests extends ESTestCase {

    private static final int K = 5;

    /** The stub's total hit count, which an exact baseline counts as vector operations. */
    private static final long TOTAL_HITS = 30;

    /** Real {@link ClusterSettings}, since the action reads them; only {@link ClusterService} is mocked. */
    private static ClusterService clusterService(boolean allowExpensiveQueries) {
        return clusterService(allowExpensiveQueries, true);
    }

    private static ClusterService clusterService(boolean allowExpensiveQueries, boolean knnEvalEnabled) {
        // the stub client's mappings name "index"
        return clusterService(allowExpensiveQueries, knnEvalEnabled, Map.of("index", true), Set.of());
    }

    /**
     * {@code indexEnabled} maps each index in cluster state to its {@code index.knn_eval.enabled}; {@code metadataBlocked} carry
     * an {@code index.blocks.metadata} block.
     */
    private static ClusterService clusterService(
        boolean allowExpensiveQueries,
        boolean knnEvalEnabled,
        Map<String, Boolean> indexEnabled,
        Set<String> metadataBlocked
    ) {
        ClusterSettings clusterSettings = new ClusterSettings(
            Settings.builder()
                .put(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey(), allowExpensiveQueries)
                .put(KnnEvalPlugin.ENABLED.getKey(), knnEvalEnabled)
                .build(),
            Sets.union(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS, Set.of(KnnEvalPlugin.ENABLED))
        );
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(clusterSettings);
        when(clusterService.localNode()).thenReturn(DiscoveryNodeUtils.create("knn-eval-test-node"));
        ProjectMetadata.Builder project = ProjectMetadata.builder(Metadata.DEFAULT_PROJECT_ID);
        // new, so unassigned: no shard copy is active, which only a failed mapping lookup consults
        RoutingTable.Builder routing = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
        indexEnabled.forEach((name, enabled) -> {
            IndexMetadata index = IndexMetadata.builder(name)
                .settings(indexSettings(IndexVersion.current(), 1, 0).put(KnnEvalPlugin.INDEX_ENABLED.getKey(), enabled))
                .build();
            project.put(index, false);
            routing.addAsNew(index);
        });
        ClusterBlocks.Builder blocks = ClusterBlocks.builder();
        metadataBlocked.forEach(index -> blocks.addIndexBlock(Metadata.DEFAULT_PROJECT_ID, index, IndexMetadata.INDEX_METADATA_BLOCK));
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(project))
            .routingTable(Metadata.DEFAULT_PROJECT_ID, routing.build())
            .blocks(blocks)
            .build();
        when(clusterService.state()).thenReturn(state);
        return clusterService;
    }

    private static final float BASELINE_VISIT_PERCENTAGE = 100.0f;

    public void testRecallIsSetOverlapOverBaselineSize() {
        SearchHit[] baselineHits = searchHits("a", "b", "c", "d", "e");
        SearchHit[] candidateHits = searchHits("a", "b", "c", "x", "y");
        try {
            candidateHits[3].score(1);
            candidateHits[4].score(0);
            KnnEvalRecall.RecallResult detail = recall(candidateHits, baselineHits);
            assertEquals(0.6, detail.recall(), 0.0);
            assertEquals(0, detail.baselineMissedBetter());
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    public void testRecallOfIdenticalRunsIsOne() {
        SearchHit[] baselineHits = searchHits("a", "b", "c");
        SearchHit[] candidateHits = searchHits("a", "b", "c");
        try {
            KnnEvalRecall.RecallResult detail = recall(candidateHits, baselineHits);
            assertEquals(1.0, detail.recall(), 0.0);
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    public void testRecallIgnoresOrderWithinTheWindow() {
        SearchHit[] baselineHits = searchHits("a", "b", "c");
        SearchHit[] candidateHits = searchHits("c", "b", "a");
        try {
            KnnEvalRecall.RecallResult detail = recall(candidateHits, baselineHits);
            assertEquals(1.0, detail.recall(), 0.0);
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    public void testRecallOfDisjointRunsIsZero() {
        SearchHit[] baselineHits = searchHits("a", "b");
        SearchHit[] candidateHits = searchHits("x", "y");
        try {
            candidateHits[0].score(1);
            KnnEvalRecall.RecallResult detail = recall(candidateHits, baselineHits);
            assertEquals(0.0, detail.recall(), 0.0);
            assertEquals(0, detail.baselineMissedBetter());
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    /** A shard that can't return k documents isn't a recall failure. */
    public void testRecallIsRelativeToWhatTheBaselineCouldReturn() {
        SearchHit[] baselineHits = searchHits("a", "b");
        SearchHit[] candidateHits = searchHits("a", "b");
        try {
            KnnEvalRecall.RecallResult detail = recall(candidateHits, baselineHits);
            assertEquals(1.0, detail.recall(), 0.0);
            assertEquals(0, detail.baselineMissedBetter());
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    public void testCandidateHitAboveBaselineCutoffInvalidatesRecall() {
        SearchHit[] baselineHits = searchHits("a", "b", "c");
        SearchHit[] candidateHits = searchHits("a", "b", "x");
        candidateHits[2].score(2);
        try {
            KnnEvalRecall.RecallResult detail = recall(candidateHits, baselineHits);
            assertNull(detail.recall());
            assertEquals(1, detail.baselineMissedBetter());
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    public void testQuantizedCandidateScoresAreNotComparedWithTheBaselineCutoff() {
        SearchHit[] baselineHits = searchHits("a", "b", "c");
        SearchHit[] candidateHits = searchHits("a", "b", "x");
        candidateHits[2].score(2);
        try {
            // an estimate above the cutoff proves nothing; the query keeps its overlap recall
            KnnEvalRecall.RecallResult detail = KnnEvalRecall.recallOf(candidateHits, KnnEvalRecall.baselineOf(baselineHits), false, 0, 0);
            assertEquals(2.0 / 3.0, detail.recall(), 0.0);
            assertEquals(0, detail.baselineMissedBetter());
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    public void testCandidateHitTiedWithBaselineCutoffDoesNotInvalidateRecall() {
        SearchHit[] baselineHits = searchHits("a", "b", "c");
        SearchHit[] candidateHits = searchHits("a", "b", "x");
        try {
            KnnEvalRecall.RecallResult detail = recall(candidateHits, baselineHits);
            assertEquals(2.0 / 3.0, detail.recall(), 0.0);
            assertEquals(0, detail.baselineMissedBetter());
        } finally {
            releaseScratchHits(baselineHits);
            releaseScratchHits(candidateHits);
        }
    }

    public void testTopKExcludingDropsTheQueryDocumentAndTruncates() {
        SearchHit[] hits = searchHits("q", "a", "b", "c", "d", "e");
        try {
            // dropping the sampled document from k + 1 hits leaves a full k
            assertEquals(List.of("a", "b", "c", "d", "e"), hitIds(KnnEvalRecall.topKExcluding(hits, "index/q", 5)));
            // with nothing excluded the extra hit is truncated
            assertEquals(List.of("q", "a", "b", "c", "d"), hitIds(KnnEvalRecall.topKExcluding(hits, null, 5)));
            // exclusion can happen mid-list
            assertEquals(List.of("q", "a", "b", "d", "e"), hitIds(KnnEvalRecall.topKExcluding(hits, "index/c", 5)));
            // a list shorter than k is unchanged
            assertEquals(List.of("q", "a", "b", "c", "d", "e"), hitIds(KnnEvalRecall.topKExcluding(hits, null, 10)));
        } finally {
            releaseScratchHits(hits);
        }
    }

    public void testTopKExcludingUsesIndexQualifiedDocumentKey() {
        SearchHit[] hits = new SearchHit[] {
            searchHit(0, "index-a", "q", 3),
            searchHit(1, "index-b", "q", 2),
            searchHit(2, "index-a", "a", 1) };
        try {
            SearchHit[] kept = KnnEvalRecall.topKExcluding(hits, "index-a/q", 2);
            assertEquals(List.of("index-b/q", "index-a/a"), Arrays.stream(kept).map(KnnEvalRecall::key).toList());
        } finally {
            releaseScratchHits(hits);
        }
    }

    public void testSampledQueryIdsUseIndexQualifiedDocumentKeys() {
        SearchHit[] hits = new SearchHit[] { searchHit(0, "index-a", "q", 2), searchHit(1, "index-b", "q", 1) };
        for (SearchHit hit : hits) {
            hit.setDocumentField(new DocumentField("emb", List.of(1.0f, 2.0f)));
        }
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 2);
        SearchResponse searchResponse = SearchResponseUtils.successfulResponse(searchHits);
        searchHits.decRef();
        try {
            assertEquals(
                List.of("index-a/q", "index-b/q"),
                KnnEvalSearches.extractSampledQueries(searchResponse, "emb").stream().map(KnnEvalQuery::getId).toList()
            );
        } finally {
            searchResponse.decRef();
        }
    }

    public void testSampleRequestOnlyMatchesDocumentsWithTheVectorField() {
        KnnEvalSample sample = new KnnEvalSample(10, 42);
        KnnEvalSpec spec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(sample),
            new KnnEvalSettings(100.0f, null, null, false),
            List.of(new KnnEvalSettings(5.0f, null, null, false))
        );

        SearchRequest request = KnnEvalSearches.buildSampleRequest(spec, sample, new BytesArray("test-pit"));

        assertThat(request.source().query(), instanceOf(FunctionScoreQueryBuilder.class));
        assertEquals(QueryBuilders.existsQuery("emb"), ((FunctionScoreQueryBuilder) request.source().query()).query());
        assertEquals(sample.getSize(), request.source().size());
        assertEquals("emb", request.source().fetchFields().getFirst().field);
        assertEquals("array", request.source().fetchFields().getFirst().format);
    }

    public void testFilterAppliesToSamplingCountingAndBothSearchTypes() {
        var sample = new KnnEvalSample(10, 42);
        var approximate = new KnnEvalSettings(null, 50, null, false);
        var exact = new KnnEvalSettings(null, null, null, true);
        QueryBuilder filter = QueryBuilders.termQuery("tenant", "acme");
        var spec = new KnnEvalSpec("emb", K, new KnnEvalQuerySource.DocsSource(sample), null, List.of(approximate), true, filter);
        var pit = new BytesArray("test-pit");
        var documents = QueryBuilders.boolQuery().must(QueryBuilders.existsQuery("emb")).filter(filter);
        var sampling = KnnEvalSearches.buildSampleRequest(spec, sample, pit).source().query();
        assertEquals(documents, ((FunctionScoreQueryBuilder) sampling).query());
        assertEquals(documents, KnnEvalSearches.buildVectorCountRequest(spec, pit).source().query());

        var query = new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 1 }));
        var baseline = KnnEvalSearches.buildSearch(spec.withBaseline(exact), query, exact, K + 1, pit).source();
        var scoring = new ExactKnnQueryBuilder(query.getQueryVector(), "emb", null, 1.0f);
        assertEquals(QueryBuilders.boolQuery().must(scoring).filter(filter), baseline.query());

        var candidate = KnnEvalSearches.buildSearch(spec.withBaseline(approximate), query, approximate, K + 1, pit).source();
        assertEquals(List.of(filter), candidate.knnSearch().getFirst().getFilterQueries());
        assertNull(candidate.query());
    }

    /** A sampled query spends one hit and one candidate on its own document, so both grow by one. */
    public void testSampledQuerySearchesOneExtraCandidate() {
        KnnEvalSettings settings = new KnnEvalSettings(5.0f, 50, null, false);
        KnnEvalSpec spec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(new KnnEvalSample(10, null)),
            settings,
            List.of(settings)
        );
        KnnEvalQuery query = new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 }));
        BytesReference pit = new BytesArray("test-pit");

        KnnSearchBuilder supplied = KnnEvalSearches.buildSearch(spec, query, settings, K, pit).source().knnSearch().get(0);
        assertEquals(K, supplied.k());
        assertEquals(50, supplied.getNumCands());

        KnnSearchBuilder sampled = KnnEvalSearches.buildSearch(spec, query, settings, K + 1, pit).source().knnSearch().get(0);
        assertEquals(K + 1, sampled.k());
        assertEquals(51, sampled.getNumCands());
    }

    /** A dropped shard would change the corpus recall describes, so partial results are refused. */
    public void testEverySearchRefusesPartialResults() {
        KnnEvalSample sample = new KnnEvalSample(10, 42);
        KnnEvalSpec approximate = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(sample),
            new KnnEvalSettings(100.0f, null, null, false),
            List.of(new KnnEvalSettings(5.0f, null, null, false))
        );
        KnnEvalQuery query = new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 }));
        BytesReference pit = new BytesArray("test-pit");

        assertFalse(KnnEvalSearches.buildSampleRequest(approximate, sample, pit).allowPartialSearchResults());
        assertFalse(KnnEvalSearches.buildVectorCountRequest(approximate, pit).allowPartialSearchResults());
        assertFalse(KnnEvalSearches.buildSearch(approximate, query, approximate.getBaseline(), K, pit).allowPartialSearchResults());
        KnnEvalSpec exact = specWithBaseline(new KnnEvalSettings(null, null, null, true));
        assertFalse(KnnEvalSearches.buildSearch(exact, query, exact.getBaseline(), K, pit).allowPartialSearchResults());
    }

    public void testVectorCountRequestUsesThePointInTime() {
        KnnEvalSpec spec = specWithBaseline(new KnnEvalSettings(null, null, null, true));

        SearchRequest request = KnnEvalSearches.buildVectorCountRequest(spec, new BytesArray("test-pit"));

        assertEquals(QueryBuilders.existsQuery("emb"), request.source().query());
        assertEquals(0, request.source().size());
        assertEquals(Integer.MAX_VALUE, (int) request.source().trackTotalHitsUpTo());
        assertEquals(new PointInTimeBuilder(new BytesArray("test-pit")), request.source().pointInTimeBuilder());
    }

    public void testBaselinePassPrecedesOneHomogeneousPassPerCandidate() {
        RecordingClient client = new RecordingClient();
        run(client, 12, 5.0f, 20.0f);

        // all queries of one settings entry run before the next entry starts
        assertThat(client.passes(), contains(new Pass(BASELINE_VISIT_PERCENTAGE, 12), new Pass(5.0f, 12), new Pass(20.0f, 12)));
    }

    public void testCandidateMayUseTheSameSettingsAsTheBaseline() {
        RecordingClient client = new RecordingClient();
        KnnEvalResponse response = run(client, 10, BASELINE_VISIT_PERCENTAGE);

        assertEquals(1, response.getResults().size());
        assertEquals(10, client.candidateSearches);
    }

    public void testEveryQueryRunsOncePerPass() {
        RecordingClient client = new RecordingClient();
        run(client, 12, 5.0f, 20.0f);

        // one baseline pass plus one pass per settings entry
        assertEquals(12 * 3, client.searches.size());
    }

    /** The mean is over queries, not over passes. */
    public void testMeanRecallIsOverQueries() {
        // the stub's recall cycles 1.0, 0.8, 0.6: mean (40 * 2.4) / 120
        assertEquals(0.8, runAndGetScore(120), 1e-9);
    }

    public void testQueriesWithBetterCandidateHitsAreExcludedFromMean() {
        RecordingClient client = new RecordingClient();
        client.candidateMissesAreBetter = true;

        KnnEvalResponse.KnnSettingsResult result = safeGet(execute(client, 3, null, 5.0f)).getResults().get(0);

        assertEquals(1.0, result.recall(), 0.0);
        assertEquals(1, result.includedQueries());
        assertEquals(2, result.excludedQueries());
    }

    public void testRecallIsNullWhenEveryQueryIsExcluded() {
        RecordingClient client = new RecordingClient();
        client.candidateMissesAreBetter = true;
        client.forceCandidateMiss = true;

        KnnEvalResponse.KnnSettingsResult result = safeGet(execute(client, 10, null, 5.0f)).getResults().get(0);

        assertNull(result.recall());
        assertEquals(0, result.includedQueries());
        assertEquals(10, result.excludedQueries());
    }

    public void testBaselineShortfallFailsQueriesInsteadOfComputingRecall() {
        RecordingClient client = new RecordingClient();
        client.baselineShortfall = true;

        KnnEvalResponse response = safeGet(execute(client, 3, null, 5.0f));
        KnnEvalResponse.KnnSettingsResult result = response.getResults().get(0);

        assertNull(result.recall());
        assertEquals(0, result.includedQueries());
        assertEquals(0, result.excludedQueries());
        assertEquals(3, response.getFailures().size());
        assertThat(response.getFailures().get("q0").getMessage(), containsString("fewer than [k=5]"));
        // no query has a reference result, so no candidate pass runs
        assertEquals(0, client.candidateSearches);
    }

    public void testDisabledSettingRefusesEveryEvaluationBeforeAnySearch() {
        RecordingClient client = new RecordingClient();
        TransportKnnEvalAction disabled = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            clusterService(true, false),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        disabled.doExecute(
            null,
            new KnnEvalRequest(specWithBaseline(new KnnEvalSettings(100.0f, null, null, false)), new String[] { "index" }),
            future
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(e.getMessage(), containsString("[_knn_eval] is disabled by [search.knn_eval.enabled]"));
    }

    public void testIndexSettingDisablesTheEvaluation() {
        RecordingClient client = new RecordingClient();
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            clusterService(true, true, Map.of("index", false), Set.of()),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        action.doExecute(
            null,
            new KnnEvalRequest(specWithBaseline(new KnnEvalSettings(100.0f, null, null, false)), new String[] { "index" }),
            future
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(e.getMessage(), containsString("[_knn_eval] is disabled on index [index] by [index.knn_eval.enabled]"));
    }

    /** One disabled index refuses a multi-index evaluation, and the error names that index. */
    public void testIndexSettingNamesTheDisabledIndex() {
        assertThat(
            disabledIndicesFailure(List.of("other-index")),
            equalTo("[_knn_eval] is disabled on index [other-index] by [index.knn_eval.enabled]")
        );
    }

    public void testIndexSettingNamesEveryDisabledIndexUpToTheCap() {
        assertThat(
            disabledIndicesFailure(List.of("c", "a", "b")),
            equalTo("[_knn_eval] is disabled on 3 indices [a, b, c] by [index.knn_eval.enabled]")
        );
    }

    /** A pattern matching thousands of disabled indices must not produce a thousands-of-names error. */
    public void testIndexSettingCapsTheNamedDisabledIndices() {
        assertThat(
            disabledIndicesFailure(List.of("e", "d", "c", "b", "a")),
            equalTo("[_knn_eval] is disabled on 5 indices [a, b, c, ...] by [index.knn_eval.enabled]")
        );
    }

    /**
     * The mappings action drops an index whose lookup failed; searching it unvalidated could mix vector spaces. Here no shard copy
     * is active, so the lookup's own failure, and its 503, is passed through.
     */
    public void testUnreadMappingFailsTheWholeRequest() {
        RecordingClient client = new RecordingClient();
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            // the stub maps only "index"
            clusterService(true, true, Map.of("index", true, "other-index", true), Set.of()),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        action.doExecute(
            null,
            new KnnEvalRequest(specWithBaseline(new KnnEvalSettings(100.0f, null, null, false)), new String[] { "index", "other-index" }),
            future
        );
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, e.status());
        assertThat(e.getMessage(), equalTo("[_knn_eval] could not read the mapping of [emb] on index [other-index] to validate it"));
        assertThat(e.getCause(), instanceOf(NoShardAvailableActionException.class));
        assertEquals("other-index", ((NoShardAvailableActionException) e.getCause()).getShardId().getIndexName());
        assertTrue(client.fieldMappingsRequested);
        assertFalse(client.pointInTimeOpened);
    }

    /** A block on an unread index past the first few named is still found, and only the first few blocked are named. */
    public void testUnreadMappingCauseFindsBlocksPastTheNamedIndices() {
        Map<String, Boolean> enabled = new HashMap<>();
        for (String index : List.of("index", "a", "b", "c", "d", "e", "f", "g")) {
            enabled.put(index, true);
        }
        Exception e = evaluationFailure(
            new RecordingClient(),
            clusterService(true, true, enabled, Set.of("d", "e", "f", "g")),
            enabled.keySet().toArray(String[]::new)
        );
        ElasticsearchStatusException status = asInstanceOf(ElasticsearchStatusException.class, e);
        assertEquals(RestStatus.FORBIDDEN, status.status());
        assertThat(status.getMessage(), containsString("on 7 indices [a, b, c, ...]"));
        ClusterBlockException cause = asInstanceOf(ClusterBlockException.class, status.getCause());
        assertThat(cause.getMessage(), containsString("index [d]"));
        assertThat(cause.getMessage(), containsString("index [f]"));
        assertThat(cause.getMessage(), not(containsString("index [g]")));
    }

    public void testFieldMappedInNoIndexIsNamed() {
        RecordingClient client = new RecordingClient();
        client.mappingsOverride = Map.of("index", Map.of());
        Exception e = evaluationFailure(client, clusterService(true), "index");
        assertThat(e, instanceOf(IllegalArgumentException.class));
        assertThat(e.getMessage(), equalTo("field [emb] is not mapped in any of the target indices"));
    }

    public void testPatternMatchingNoIndexIsNamed() {
        RecordingClient client = new RecordingClient();
        Exception e = evaluationFailure(client, clusterService(true), "missing-*");
        assertThat(e, instanceOf(IllegalArgumentException.class));
        assertThat(e.getMessage(), equalTo("[_knn_eval] found no matching indices to evaluate"));
        assertFalse(client.fieldMappingsRequested);
    }

    /** Runs an evaluation that must fail before any search, and returns its failure. */
    private static Exception evaluationFailure(RecordingClient client, ClusterService clusterService, String... indices) {
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            clusterService,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        action.doExecute(null, new KnnEvalRequest(specWithBaseline(new KnnEvalSettings(100.0f, null, null, false)), indices), future);
        Exception e = expectThrows(Exception.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertFalse(client.pointInTimeOpened);
        return e;
    }

    /**
     * Evaluates "index" (enabled) plus {@code disabled}, and returns the refusal message. The stub maps only "index", as the
     * mappings action does when the other indices' lookups fail, so the check must not rely on that response.
     */
    private static String disabledIndicesFailure(List<String> disabled) {
        RecordingClient client = new RecordingClient();
        Map<String, Boolean> enabled = new HashMap<>();
        enabled.put("index", true);
        disabled.forEach(index -> enabled.put(index, false));
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            clusterService(true, true, enabled, Set.of()),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        action.doExecute(
            null,
            new KnnEvalRequest(specWithBaseline(new KnnEvalSettings(100.0f, null, null, false)), enabled.keySet().toArray(String[]::new)),
            future
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertFalse(client.fieldMappingsRequested);
        assertFalse(client.pointInTimeOpened);
        return e.getMessage();
    }

    /** Index admins, including serverless project users, must be able to flip it on a live index. */
    public void testIndexSettingIsDynamicIndexScopedAndServerlessPublic() {
        assertTrue(KnnEvalPlugin.INDEX_ENABLED.isDynamic());
        assertTrue(KnnEvalPlugin.INDEX_ENABLED.hasIndexScope());
        assertTrue(KnnEvalPlugin.INDEX_ENABLED.isServerlessPublic());
        assertFalse(KnnEvalPlugin.INDEX_ENABLED.isOperatorOnly());
        assertTrue(KnnEvalPlugin.INDEX_ENABLED.getDefault(Settings.EMPTY));
    }

    /** {@code search.allow_expensive_queries} doesn't gate exact baselines. */
    public void testExactBaselineIgnoresAllowExpensiveQueries() {
        KnnEvalSpec exactBaseline = specWithBaseline(new KnnEvalSettings(null, null, null, true));
        RecordingClient client = new RecordingClient();
        client.exactBaseline = true;
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            clusterService(false),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        action.doExecute(null, new KnnEvalRequest(exactBaseline, new String[] { "index" }), future);
        assertEquals(1, safeGet(future).getResults().size());
    }

    public void testExactBaselineWorkIsCappedByDocumentsTimesQueries() {
        KnnEvalSettings exact = new KnnEvalSettings(null, null, null, true);
        KnnEvalSettings candidate = new KnnEvalSettings(5.0f, null, null, false);
        KnnEvalSpec atLimit = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(new KnnEvalSample(10, null)),
            exact,
            List.of(candidate),
            true
        );
        TransportKnnEvalAction.validateExactWorkload(atLimit, 10_000_000);

        KnnEvalSpec aboveLimit = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.DocsSource(new KnnEvalSample(11, null)),
            exact,
            List.of(candidate),
            true
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportKnnEvalAction.validateExactWorkload(aboveLimit, 10_000_000)
        );
        assertThat(e.getMessage(), containsString("[110000000] full-precision vector comparisons"));
        assertThat(e.getMessage(), containsString("[100000000] limit"));
    }

    public void testNestedFieldsAreRejected() {
        RecordingClient client = new RecordingClient();
        client.nestedPath = "obj";
        TransportService transportService = MockUtils.setupTransportServiceWithThreadpoolExecutor();
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            transportService,
            clusterService(true),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        KnnEvalSettings settings = new KnnEvalSettings(100.0f, null, null, false);
        KnnEvalSpec spec = new KnnEvalSpec(
            "obj.emb",
            K,
            new KnnEvalQuerySource.DocsSource(new KnnEvalSample(10, null)),
            settings,
            List.of(settings)
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();

        action.doExecute(null, new KnnEvalRequest(spec, new String[] { "index" }), future);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(
            e.getMessage(),
            containsString("field [obj.emb] is inside the [nested] object [obj], which [_knn_eval] does not support yet")
        );
        assertFalse(client.pointInTimeOpened);
    }

    public void testQueryDimensionsMustMatchTheField() {
        List<KnnEvalQuery> queries = List.of(
            new KnnEvalQuery("ok", VectorData.fromFloats(new float[] { 1, 2, 3 })),
            new KnnEvalQuery("short", VectorData.fromFloats(new float[] { 1, 2 }))
        );
        assertEquals(
            "query vector [short] has [2] dimensions but field [emb] has [3]",
            expectThrows(IllegalArgumentException.class, () -> TransportKnnEvalAction.validateQueryDimensions("emb", 3, queries))
                .getMessage()
        );
        TransportKnnEvalAction.validateQueryDimensions("emb", 3, queries.subList(0, 1));
        // sampled queries come from the field; encoded vectors decode per search
        TransportKnnEvalAction.validateQueryDimensions("emb", 3, null);
        TransportKnnEvalAction.validateQueryDimensions("emb", 3, List.of(new KnnEvalQuery("enc", VectorData.fromStringVector("AAAA"))));
    }

    public void testNestedAncestorIsTheNearestNestedPrefix() {
        Map<String, FieldCapabilities> nested = Map.of("nested", RecordingClient.fieldCapabilities("x", "nested"));
        Map<String, FieldCapabilities> object = Map.of("object", RecordingClient.fieldCapabilities("x", "object"));
        assertNull(TransportKnnEvalAction.nestedAncestor("emb", Map.of()));
        assertNull(TransportKnnEvalAction.nestedAncestor("a.b.emb", Map.of("a", object, "a.b", object)));
        assertEquals("a", TransportKnnEvalAction.nestedAncestor("a.b.emb", Map.of("a", nested, "a.b", object)));
        assertEquals("a.b", TransportKnnEvalAction.nestedAncestor("a.b.emb", Map.of("a", nested, "a.b", nested)));
    }

    public void testCancelledTaskStopsBeforeStartingChildWork() {
        RecordingClient client = new RecordingClient();
        TransportService transportService = MockUtils.setupTransportServiceWithThreadpoolExecutor();
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            transportService,
            clusterService(true),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        KnnEvalRequest request = new KnnEvalRequest(
            specWithBaseline(new KnnEvalSettings(20.0f, null, 100.0f, false)),
            new String[] { "index" }
        );
        CancellableTask task = (CancellableTask) request.createTask(
            1L,
            "transport",
            KnnEvalPlugin.KNN_EVAL_ACTION.name(),
            TaskId.EMPTY_TASK_ID,
            Map.of()
        );
        TaskCancelHelper.cancel(task, "test");
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();

        action.doExecute(task, request, future);

        TaskCancelledException e = expectThrows(TaskCancelledException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(e.getMessage(), containsString("task cancelled [test]"));
        assertFalse(client.fieldMappingsRequested);
    }

    public void testSearchIsChildOfEvaluationTask() {
        RecordingClient client = new RecordingClient();
        TransportService transportService = MockUtils.setupTransportServiceWithThreadpoolExecutor();
        ClusterService clusterService = clusterService(true);
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            transportService,
            clusterService,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        KnnEvalRequest request = new KnnEvalRequest(
            specWithBaseline(new KnnEvalSettings(20.0f, null, null, false)),
            new String[] { "index" }
        );
        CancellableTask task = (CancellableTask) request.createTask(
            1L,
            "transport",
            KnnEvalPlugin.KNN_EVAL_ACTION.name(),
            TaskId.EMPTY_TASK_ID,
            Map.of()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();

        action.doExecute(task, request, future);

        assertNotNull(safeGet(future));
        assertEquals(new TaskId(clusterService.localNode().getId(), task.getId()), client.searchParentTask);
    }

    /** Cancelling the task fails its in-flight child search; the caller sees the cancellation, not a wrapped search failure. */
    public void testCancellationDuringASearchReportsTheCancellation() {
        RecordingClient client = new RecordingClient();
        TransportService transportService = MockUtils.setupTransportServiceWithThreadpoolExecutor();
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            transportService,
            clusterService(true),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        KnnEvalRequest request = new KnnEvalRequest(
            specWithBaseline(new KnnEvalSettings(20.0f, null, null, false)),
            new String[] { "index" }
        );
        CancellableTask task = (CancellableTask) request.createTask(
            1L,
            "transport",
            KnnEvalPlugin.KNN_EVAL_ACTION.name(),
            TaskId.EMPTY_TASK_ID,
            Map.of()
        );
        client.onEvaluationSearch = () -> TaskCancelHelper.cancel(task, "test");
        client.searchFailure = new SearchPhaseExecutionException(
            "fetch",
            "all shards failed",
            List.of(new ShardSearchFailure(new TaskCancelledException("cancelled")))
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();

        action.doExecute(task, request, future);

        TaskCancelledException e = expectThrows(TaskCancelledException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(e.getMessage(), containsString("task cancelled [test]"));
        assertEquals(1, client.evaluationSearchesAttempted);
        assertEquals(0, client.candidateSearches);
        assertTrue(client.pointInTimeClosed);
    }

    private static KnnEvalSpec specWithBaseline(KnnEvalSettings baseline) {
        return new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.VectorsSource(List.of(new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 })))),
            baseline,
            List.of(new KnnEvalSettings(5.0f, null, null, false)),
            baseline.isExact()
        );
    }

    /** An exact baseline brute-forces every document, so it uses exact_knn, not the knn section. */
    public void testExactBaselineUsesTheExactKnnQuery() {
        boolean allowExpensiveQueries = randomBoolean();
        RecordingClient client = new RecordingClient();
        client.exactBaseline = true;
        List<KnnEvalQuery> queries = List.of(new KnnEvalQuery("q0", VectorData.fromFloats(new float[] { 0 })));
        KnnEvalSpec spec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.VectorsSource(queries),
            new KnnEvalSettings(null, null, null, true),
            List.of(new KnnEvalSettings(5.0f, null, null, false)),
            true
        );
        TransportService transportService = MockUtils.setupTransportServiceWithThreadpoolExecutor();
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            transportService,
            clusterService(allowExpensiveQueries),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        action.doExecute(null, new KnnEvalRequest(spec, new String[] { "index" }), future);

        assertTrue(client.vectorCountRequested);
        assertThat(client.baselineQuery, instanceOf(ExactKnnQueryBuilder.class));
        assertTrue("the exact baseline sets no knn section", client.baselineKnnSearchEmpty);
        // exact_knn isn't profiled; the scan's hit count is the op count
        assertFalse(client.baselineProfiled);
        KnnEvalResponse response = safeGet(future);
        assertEquals(KnnEvalResponse.FULL_PRECISION_SCAN, response.getBaselineVectorOpsKind());
        assertEquals(TOTAL_HITS, response.getBaselineVectorOps());
        // settings entries are unaffected: they are what is measured
        assertNull(client.candidateQuery);
        assertFalse(client.candidateKnnSearchEmpty);
    }

    /** The setting overrides the mapping's rescoring for that run. */
    public void testOversampleSettingSetsARescoreVectorBuilder() {
        RecordingClient withoutOversample = new RecordingClient();
        safeGet(execute(withoutOversample, 4, null, 5.0f));
        assertNull(withoutOversample.baselineRescoreVectorBuilder);

        RecordingClient withOversample = new RecordingClient();
        safeGet(execute(withOversample, 4, 10.0f, 5.0f));
        assertEquals(new RescoreVectorBuilder(10.0f), withOversample.baselineRescoreVectorBuilder);
        // only the run that set it is affected
        assertNull(withOversample.candidateRescoreVectorBuilder);
    }

    public void testFieldMustResolveIdenticallyAcrossIndices() {
        RecordingClient client = new RecordingClient();
        client.mismatchedFieldMappings = true;
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> execute(client, 10, null, 5.0f).actionGet(TEST_REQUEST_TIMEOUT)
        );
        assertThat(e.getMessage(), containsString("[emb] resolves differently across indices; evaluate one vector space at a time"));
        assertFalse(client.pointInTimeOpened);
    }

    public void testPointInTimeIsOpenedAndClosed() {
        RecordingClient client = new RecordingClient();
        run(client, 10, 5.0f);
        assertTrue("the vector field's similarity has to be resolved before any search runs", client.fieldMappingsRequested);
        assertTrue(client.pointInTimeOpened);
        assertTrue(client.pointInTimeClosed);
    }

    public void testRescoreCapIsReportedForExplicitAutoCalibratedOverride() {
        KnnEvalSpec calibratedSpec = specWithBaseline(new KnnEvalSettings(100.0f, null, 100.0f, false));
        KnnEvalResponse calibratedResponse = new KnnEvalState(
            calibratedSpec,
            false,
            calibratedSpec.getQueries(),
            new KnnEvalFieldType(VectorIndexType.BBQ_DISK, 3.0f, true),
            Map.of()
        ).buildResponse();
        assertFalse(calibratedResponse.getBaseline().rescoreWindowCapped());
        assertFalse(calibratedResponse.getResults().get(0).knnSettings().rescoreWindowCapped());

        KnnEvalSettings explicitCandidate = new KnnEvalSettings(5.0f, null, 10_000.0f, false);
        KnnEvalSpec explicitSpec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.VectorsSource(calibratedSpec.getQueries()),
            calibratedSpec.getBaseline(),
            List.of(explicitCandidate)
        );
        KnnEvalResponse.ReportedSettings explicit = new KnnEvalState(
            explicitSpec,
            false,
            explicitSpec.getQueries(),
            new KnnEvalFieldType(VectorIndexType.BBQ_DISK, 3.0f, true),
            Map.of()
        ).buildResponse().getResults().get(0).knnSettings();
        assertTrue(explicit.rescoreWindowCapped());
    }

    public void testBaselineVectorOpsKindFollowsIndexType() {
        KnnEvalSpec spec = specWithBaseline(new KnnEvalSettings(null, 100, null, false));
        for (VectorIndexType type : KnnEvalFieldType.SUPPORTED) {
            String kind = new KnnEvalState(spec, false, spec.getQueries(), new KnnEvalFieldType(type, null, false), Map.of())
                .buildResponse()
                .getBaselineVectorOpsKind();
            assertEquals(
                type.name(),
                type == VectorIndexType.HNSW ? KnnEvalResponse.FULL_PRECISION_VISIT : KnnEvalResponse.QUANTIZED_VISIT_PLUS_RESCORE,
                kind
            );
        }
    }

    /** The caller never invoked the mapping action, so the refusal must name this endpoint and the privilege. */
    public void testMappingLookupAuthorizationFailureNamesThisEndpoint() {
        RecordingClient client = new RecordingClient();
        client.failFieldMappings = true;
        ElasticsearchSecurityException exception = expectThrows(
            ElasticsearchSecurityException.class,
            () -> execute(client, 10, null, 5.0f).actionGet(TEST_REQUEST_TIMEOUT)
        );
        assertThat(exception.getMessage(), containsString("[_knn_eval] reads the mapping of field [emb]"));
        assertThat(exception.getMessage(), containsString("[view_index_metadata]"));
        assertEquals(RestStatus.FORBIDDEN, exception.status());
        // the original refusal stays reachable for debugging the privilege
        assertEquals("no view_index_metadata", exception.getCause().getMessage());
        assertFalse(client.pointInTimeOpened);
    }

    /** A non-authorization mapping failure is passed through untouched. */
    public void testNonAuthorizationMappingFailureIsPreserved() {
        RecordingClient client = new RecordingClient();
        client.failFieldMappings = true;
        client.fieldMappingsFailure = new ElasticsearchException("mapping lookup blew up");
        ElasticsearchException exception = expectThrows(
            ElasticsearchException.class,
            () -> execute(client, 10, null, 5.0f).actionGet(TEST_REQUEST_TIMEOUT)
        );
        assertEquals("mapping lookup blew up", exception.getMessage());
        assertFalse(client.pointInTimeOpened);
    }

    /** A failed search is attributed to its query, and the PIT is still released. */
    public void testFailedSearchesAreReportedPerQueryAndReleaseThePointInTime() {
        RecordingClient client = new RecordingClient();
        client.failSearch = true;
        KnnEvalResponse response = safeGet(execute(client, 10, null, 5.0f));

        assertEquals(10, response.getFailures().size());
        assertEquals("search rejected", response.getFailures().get("q0").getMessage());
        // no query has a reference result, so no candidate pass runs
        assertEquals(0, client.candidateSearches);
        assertTrue(client.pointInTimeOpened);
        assertTrue(client.pointInTimeClosed);
    }

    /** The stub answers on the calling thread, so a full sweep must not nest callbacks deeply. */
    public void testFullSizeSweepDoesNotGrowTheStack() {
        float[] candidates = new float[KnnEvalSpec.MAX_KNN_SETTINGS];
        for (int i = 0; i < candidates.length; i++) {
            candidates[i] = i + 1;
        }
        KnnEvalResponse response = safeGet(execute(new RecordingClient(), KnnEvalSpec.MAX_QUERIES, null, candidates));
        assertEquals(KnnEvalSpec.MAX_KNN_SETTINGS, response.getResults().size());
        assertEquals(0, response.getFailures().size());
        assertEquals(KnnEvalSpec.MAX_QUERIES, response.getResults().getLast().includedQueries());
    }

    /** A failure repeating for every query stops the evaluation with its cause, not a 200 of failures. */
    public void testEvaluationLevelFailuresStopTheSweep() {
        Exception cause = randomFrom(
            new SearchContextMissingException(new ShardSearchContextId("session", 1)),
            new NoShardAvailableActionException(new ShardId("index", "uuid", 0)),
            new NodeClosedException(DiscoveryNodeUtils.create("node")),
            new ConnectTransportException(DiscoveryNodeUtils.create("node"), "gone"),
            new EsRejectedExecutionException("search queue full"),
            new CircuitBreakingException("too much memory", CircuitBreaker.Durability.TRANSIENT),
            new TaskCancelledException("cancelled"),
            new ElasticsearchSecurityException("forbidden", RestStatus.FORBIDDEN),
            new ShardRestoringException("index", randomUUID()),
            new IndexNotFoundException("no such index", "index"),
            new SearchPhaseExecutionException(
                "query",
                "all shards failed",
                List.of(new ShardSearchFailure(new SearchContextMissingException(new ShardSearchContextId("s", 2))))
            )
        );
        assertStopsTheSweep(cause);
    }

    /**
     * A shard being restored from a snapshot fails every query alike, whether the search reports it as its failure or as the failure
     * of a shard, so it stops the evaluation as a shard with no copy does.
     */
    public void testShardRestoringStopsTheSweep() {
        final var restoring = new ShardRestoringException("index", randomUUID());
        assertStopsTheSweep(restoring);
        assertStopsTheSweep(new SearchPhaseExecutionException("query", "all shards failed", List.of(new ShardSearchFailure(restoring))));
    }

    private void assertStopsTheSweep(Exception cause) {
        RecordingClient client = new RecordingClient();
        client.searchFailure = cause;

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> execute(client, 10, null, 5.0f).actionGet(TEST_REQUEST_TIMEOUT)
        );

        assertThat(e.getMessage(), containsString("[_knn_eval] stopped at query [q0]: the failure is not specific to it"));
        assertSame(cause, e.getCause());
        assertEquals(1, client.evaluationSearchesAttempted);
        assertEquals(0, client.candidateSearches);
        assertTrue(client.pointInTimeClosed);
    }

    public void testQuerySpecificFailuresAreReportedPerQuery() {
        RecordingClient client = new RecordingClient();
        client.searchFailure = randomFrom(
            new IllegalArgumentException("failed to parse query vector"),
            new SearchPhaseExecutionException(
                "query",
                "all shards failed",
                List.of(new ShardSearchFailure(new IllegalArgumentException("wrong dimensions")))
            )
        );
        KnnEvalResponse response = safeGet(execute(client, 10, null, 5.0f));

        assertEquals(10, response.getFailures().size());
        assertEquals(0, client.candidateSearches);
        assertTrue(client.pointInTimeClosed);
    }

    private double runAndGetScore(int numQueries) {
        KnnEvalResponse response = run(new RecordingClient(), numQueries, 5.0f);
        assertEquals(1, response.getResults().size());
        assertEquals(0, response.getFailures().size());
        KnnEvalResponse.KnnSettingsResult result = response.getResults().get(0);
        assertEquals(numQueries, result.includedQueries());
        return result.recall();
    }

    private KnnEvalResponse run(RecordingClient client, int numQueries, float... candidateVisitPercentages) {
        return safeGet(execute(client, numQueries, null, candidateVisitPercentages));
    }

    private PlainActionFuture<KnnEvalResponse> execute(
        RecordingClient client,
        int numQueries,
        @Nullable Float baselineOversample,
        float... candidateVisitPercentages
    ) {
        boolean allowExpensiveQueries = true;
        client.baselineSearchesRemaining = numQueries;
        List<KnnEvalQuery> queries = new ArrayList<>(numQueries);
        for (int q = 0; q < numQueries; q++) {
            // the stub reads the ordinal from the vector to identify a query in any pass
            queries.add(new KnnEvalQuery("q" + q, VectorData.fromFloats(new float[] { q })));
        }
        List<KnnEvalSettings> candidates = new ArrayList<>(candidateVisitPercentages.length);
        for (float visitPercentage : candidateVisitPercentages) {
            candidates.add(new KnnEvalSettings(visitPercentage, null, null, false));
        }
        KnnEvalSpec spec = new KnnEvalSpec(
            "emb",
            K,
            new KnnEvalQuerySource.VectorsSource(queries),
            new KnnEvalSettings(BASELINE_VISIT_PERCENTAGE, null, baselineOversample, false),
            candidates
        );
        TransportService transportService = MockUtils.setupTransportServiceWithThreadpoolExecutor();
        TransportKnnEvalAction action = new TransportKnnEvalAction(
            ActionFilters.EMPTY,
            client,
            transportService,
            clusterService(allowExpensiveQueries),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            TestIndexNameExpressionResolver.newInstance()
        );
        PlainActionFuture<KnnEvalResponse> future = new PlainActionFuture<>();
        action.doExecute(null, new KnnEvalRequest(spec, new String[] { "index" }), future);
        // the stub answers inline, so the chain has completed
        return future;
    }

    /** Consecutive searches sharing a settings entry: which entry, and how many queries. */
    private record Pass(Float visitPercentage, int queries) {}

    /** Records requests and answers inline; ordering is observable only at the client boundary. */
    private static class RecordingClient extends NodeClient {

        private static final BytesReference POINT_IN_TIME_ID = new BytesArray("knn-eval-test-pit");

        private final List<Float> searches = new ArrayList<>();
        private boolean exactBaseline = false;
        private QueryBuilder baselineQuery;
        private QueryBuilder candidateQuery;
        private boolean baselineKnnSearchEmpty;
        private boolean baselineProfiled;
        private boolean candidateKnnSearchEmpty;
        private RescoreVectorBuilder baselineRescoreVectorBuilder;
        private RescoreVectorBuilder candidateRescoreVectorBuilder;
        private boolean fieldMappingsRequested = false;
        @Nullable
        private String nestedPath;
        private boolean vectorCountRequested = false;
        private boolean failFieldMappings = false;
        private Exception fieldMappingsFailure;
        private boolean mismatchedFieldMappings = false;
        /** Replaces the field-mappings response's per-index map. */
        @Nullable
        private Map<String, Map<String, GetFieldMappingsResponse.FieldMappingMetadata>> mappingsOverride;
        private boolean pointInTimeOpened = false;
        private boolean pointInTimeClosed = false;
        private boolean failSearch = false;
        @Nullable
        private Exception searchFailure;
        private boolean candidateMissesAreBetter = false;
        private boolean forceCandidateMiss = false;
        private boolean baselineShortfall = false;
        private TaskId searchParentTask = TaskId.EMPTY_TASK_ID;
        private int baselineSearchesRemaining = 1;
        private int candidateSearches;
        private int evaluationSearchesAttempted;
        /** Runs as each evaluation search arrives, before it is answered. */
        private Runnable onEvaluationSearch = () -> {};

        /** Consecutive searches sharing a settings entry, collapsed to one per pass. */
        private List<Pass> passes() {
            List<Pass> passes = new ArrayList<>();
            for (Float visitPercentage : searches) {
                if (passes.isEmpty() == false && Objects.equals(passes.getLast().visitPercentage(), visitPercentage)) {
                    Pass last = passes.removeLast();
                    passes.add(new Pass(visitPercentage, last.queries() + 1));
                } else {
                    passes.add(new Pass(visitPercentage, 1));
                }
            }
            return passes;
        }

        RecordingClient() {
            super(
                Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build(),
                null,
                TestProjectResolvers.alwaysThrow()
            );
        }

        @Override
        @SuppressWarnings("unchecked") // the responses below are the declared response type of the action they are matched against
        public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (GetFieldMappingsAction.INSTANCE.equals(action)) {
                fieldMappingsRequested = true;
                String field = ((GetFieldMappingsRequest) request).fields()[0];
                if (failFieldMappings) {
                    listener.onFailure(
                        fieldMappingsFailure == null
                            ? new ElasticsearchSecurityException("no view_index_metadata", RestStatus.FORBIDDEN)
                            : fieldMappingsFailure
                    );
                    return;
                }
                BytesReference mapping = new BytesArray("""
                    {"emb":{"type":"dense_vector","similarity":"l2_norm","element_type":"float",
                    "index_options":{"type":"bbq_disk","rescore_vector":{"oversample":3.0}}}}""");
                // keyed by leaf name whatever the path, as the real action does
                Map<String, GetFieldMappingsResponse.FieldMappingMetadata> indexMapping = Map.of(
                    field,
                    new GetFieldMappingsResponse.FieldMappingMetadata(field, mapping)
                );
                Map<String, Map<String, GetFieldMappingsResponse.FieldMappingMetadata>> mappings;
                if (mismatchedFieldMappings) {
                    BytesReference otherMapping = new BytesArray("""
                        {"emb":{"type":"dense_vector","dims":2,"similarity":"l2_norm","element_type":"float",
                        "index_options":{"type":"bbq_disk","rescore_vector":{"oversample":3.0}}}}""");
                    mappings = Map.of(
                        "index",
                        indexMapping,
                        "other-index",
                        Map.of(field, new GetFieldMappingsResponse.FieldMappingMetadata(field, otherMapping))
                    );
                } else if (mappingsOverride != null) {
                    mappings = mappingsOverride;
                } else {
                    mappings = Map.of("index", indexMapping);
                }
                // the map constructor is package-private, so only this envelope is mocked
                GetFieldMappingsResponse response = mock(GetFieldMappingsResponse.class);
                when(response.mappings()).thenReturn(mappings);
                listener.onResponse((Response) response);
                return;
            }
            if (TransportFieldCapabilitiesAction.TYPE.equals(action)) {
                Map<String, Map<String, FieldCapabilities>> capabilities = new HashMap<>();
                String field = ((FieldCapabilitiesRequest) request).fields()[0];
                capabilities.put(field, Map.of("dense_vector", fieldCapabilities(field, "dense_vector")));
                if (nestedPath != null) {
                    capabilities.put(nestedPath, Map.of("nested", fieldCapabilities(nestedPath, "nested")));
                }
                listener.onResponse((Response) new FieldCapabilitiesResponse(new String[] { "index" }, capabilities));
                return;
            }
            if (TransportOpenPointInTimeAction.TYPE.equals(action)) {
                pointInTimeOpened = true;
                listener.onResponse((Response) new OpenPointInTimeResponse(POINT_IN_TIME_ID, 1, 1, 0, 0, SearchResponse.Clusters.EMPTY));
                return;
            }
            if (TransportClosePointInTimeAction.TYPE.equals(action)) {
                assertEquals(POINT_IN_TIME_ID, ((ClosePointInTimeRequest) request).getId());
                pointInTimeClosed = true;
                listener.onResponse((Response) new ClosePointInTimeResponse(true, 1));
                return;
            }
            if (TransportSearchAction.TYPE.equals(action)) {
                search((SearchRequest) request, (ActionListener<SearchResponse>) listener);
                return;
            }
            throw new AssertionError("unexpected action [" + action.name() + "]");
        }

        private static FieldCapabilities fieldCapabilities(String name, String type) {
            return new FieldCapabilities(name, type, false, true, true, false, null, null, null, null, Map.of());
        }

        /** Answers one search, recording its settings entry. */
        private void evaluationSearch(SearchRequest request, ActionListener<SearchResponse> listener) {
            evaluationSearchesAttempted++;
            searchParentTask = request.getParentTask();
            onEvaluationSearch.run();
            if (failSearch || searchFailure != null) {
                listener.onFailure(searchFailure == null ? new ElasticsearchException("search rejected") : searchFailure);
                return;
            }
            // SearchRequest#validate rejects indices with a PIT
            assertEquals(0, request.indices().length);
            SearchSourceBuilder source = request.source();
            assertEquals(new PointInTimeBuilder(POINT_IN_TIME_ID), source.pointInTimeBuilder());
            Float visitPercentage = null;
            int queryOrdinal = 0;
            if (source.knnSearch().isEmpty()) {
                // an exact run has no knn section
                assertTrue(exactBaseline);
            } else {
                // knn section, not the knn query: only the dfs path profiles vector_operations_count
                assertNull(source.query());
                assertEquals(1, source.knnSearch().size());
                assertEquals("emb", source.knnSearch().get(0).getField());
                assertTrue(source.profile());
                visitPercentage = source.knnSearch().get(0).getVisitPercentage();
                queryOrdinal = (int) source.knnSearch().get(0).getQueryVector().asFloatVector()[0];
            }

            boolean baseline = baselineSearchesRemaining-- > 0;
            searches.add(visitPercentage);
            if (baseline) {
                baselineQuery = source.query();
                baselineKnnSearchEmpty = source.knnSearch().isEmpty();
                baselineProfiled = source.profile();
                baselineRescoreVectorBuilder = knnRescoreVectorBuilder(source);
            } else {
                candidateSearches++;
                candidateQuery = source.query();
                candidateKnnSearchEmpty = source.knnSearch().isEmpty();
                candidateRescoreVectorBuilder = knnRescoreVectorBuilder(source);
            }

            // a baseline never has misses, exact or not
            int misses = baseline ? 0 : forceCandidateMiss ? 1 : queryOrdinal % 3;
            int hitCount = baseline && baselineShortfall ? K - 1 : K;
            ActionListener.respondAndRelease(listener, response(misses, baseline == false && candidateMissesAreBetter, hitCount));
        }

        private static RescoreVectorBuilder knnRescoreVectorBuilder(SearchSourceBuilder source) {
            return source.knnSearch().isEmpty() ? null : source.knnSearch().get(0).getRescoreVectorBuilder();
        }

        /** Renames the last {@code misses} hits so they fall outside the baseline's top-k. */
        private static SearchResponse response(int misses, boolean missesAreBetter, int hitCount) {
            SearchHit[] hits = new SearchHit[hitCount];
            for (int i = 0; i < hitCount; i++) {
                hits[i] = SearchHit.unpooled(i, i < hitCount - misses ? "doc" + i : "miss" + i);
                hits[i].shard(new SearchShardTarget("node", new ShardId("index", "uuid", 0), null));
                hits[i].score(i >= hitCount - misses ? (missesAreBetter ? K + 1 : 0) : K - i);
            }
            SearchHits searchHits = new SearchHits(hits, new TotalHits(TOTAL_HITS, TotalHits.Relation.EQUAL_TO), hitCount);
            SearchResponse searchResponse = SearchResponseUtils.successfulResponse(searchHits);
            searchHits.decRef(); // the response holds the only remaining reference
            return searchResponse;
        }

        @Override
        public void search(SearchRequest request, ActionListener<SearchResponse> listener) {
            if (request.source().size() == 0) {
                vectorCountRequested = true;
                assertEquals(new PointInTimeBuilder(POINT_IN_TIME_ID), request.source().pointInTimeBuilder());
                assertEquals(QueryBuilders.existsQuery("emb"), request.source().query());
                ActionListener.respondAndRelease(listener, response(0, false, 0));
                return;
            }
            if (request.source().query() instanceof FunctionScoreQueryBuilder) {
                throw new AssertionError("these tests supply queries explicitly, so no sampling search should be issued");
            }
            evaluationSearch(request, listener);
        }
    }

    private static KnnEvalRecall.RecallResult recall(SearchHit[] candidateHits, SearchHit[] baselineHits) {
        return KnnEvalRecall.recallOf(candidateHits, KnnEvalRecall.baselineOf(baselineHits), true, 0, 0);
    }

    private static SearchHit[] searchHits(String... ids) {
        SearchHit[] hits = new SearchHit[ids.length];
        for (int i = 0; i < ids.length; i++) {
            hits[i] = searchHit(i, "index", ids[i], ids.length - i);
        }
        return hits;
    }

    private static SearchHit searchHit(int docId, String index, String id, float score) {
        SearchHit hit = new SearchHit(docId, id);
        hit.shard(new SearchShardTarget("node", new ShardId(index, "uuid", 0), null));
        hit.score(score);
        return hit;
    }

    private static List<String> hitIds(SearchHit[] hits) {
        return Arrays.stream(hits).map(SearchHit::getId).toList();
    }

    private static void releaseScratchHits(SearchHit[] scratchHits) {
        for (SearchHit hit : scratchHits) {
            hit.decRef();
        }
    }

    public void testIndexInfoReportsEachGraphIndexEarlyTermination() {
        ProjectMetadata.Builder project = ProjectMetadata.builder(Metadata.DEFAULT_PROJECT_ID);
        Map<String, KnnEvalResponse.IndexInfo> expected = new HashMap<>();
        int indices = randomIntBetween(1, 5);
        for (int i = 0; i < indices; i++) {
            String name = "index-" + i;
            // an unset setting reads as its default, which can depend on the index version
            Settings.Builder settings = indexSettings(IndexVersion.current(), 1, 0);
            if (randomBoolean()) {
                settings.put(DenseVectorFieldMapper.HNSW_EARLY_TERMINATION.getKey(), randomBoolean());
            }
            Settings indexSettings = settings.build();
            project.put(IndexMetadata.builder(name).settings(indexSettings).build(), false);
            expected.put(name, new KnnEvalResponse.IndexInfo(DenseVectorFieldMapper.HNSW_EARLY_TERMINATION.get(indexSettings)));
        }
        ProjectMetadata built = project.build();
        Set<String> requested = new HashSet<>(expected.keySet());
        requested.add("not-in-project");
        KnnEvalFieldType graph = new KnnEvalFieldType(
            randomFrom(VectorIndexType.HNSW, VectorIndexType.INT8_HNSW, VectorIndexType.INT4_HNSW, VectorIndexType.BBQ_HNSW),
            null,
            false
        );
        assertEquals(expected, TransportKnnEvalAction.indexInfo(graph, built, requested));

        KnnEvalFieldType disk = new KnnEvalFieldType(VectorIndexType.BBQ_DISK, null, false);
        assertEquals(Map.of(), TransportKnnEvalAction.indexInfo(disk, built, requested));
    }
}
