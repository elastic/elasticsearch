/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.MultiSearchRequest;
import org.elasticsearch.action.search.MultiSearchResponse;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.IdsQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.SearchSortValues;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.ShardDocSortField;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.eql.EqlIllegalArgumentException;
import org.elasticsearch.xpack.eql.action.EqlSearchAction;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Event;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse.Sequence;
import org.elasticsearch.xpack.eql.action.EqlSearchTask;
import org.elasticsearch.xpack.eql.action.EventDocReference;
import org.elasticsearch.xpack.eql.action.ExternalPointInTime;
import org.elasticsearch.xpack.eql.analysis.PostAnalyzer;
import org.elasticsearch.xpack.eql.analysis.PreAnalyzer;
import org.elasticsearch.xpack.eql.analysis.Verifier;
import org.elasticsearch.xpack.eql.execution.assembler.BoxedQueryRequest;
import org.elasticsearch.xpack.eql.execution.assembler.SequenceCriterion;
import org.elasticsearch.xpack.eql.execution.search.extractor.ImplicitTiebreakerHitExtractor;
import org.elasticsearch.xpack.eql.execution.sequence.SequenceMatcher;
import org.elasticsearch.xpack.eql.execution.sequence.TumblingWindow;
import org.elasticsearch.xpack.eql.expression.function.EqlFunctionRegistry;
import org.elasticsearch.xpack.eql.optimizer.Optimizer;
import org.elasticsearch.xpack.eql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.eql.planner.Planner;
import org.elasticsearch.xpack.eql.querydsl.container.QueryContainer;
import org.elasticsearch.xpack.eql.session.EqlConfiguration;
import org.elasticsearch.xpack.eql.session.EqlSession;
import org.elasticsearch.xpack.eql.session.Payload;
import org.elasticsearch.xpack.eql.stats.Metrics;
import org.elasticsearch.xpack.ql.execution.search.extractor.HitExtractor;
import org.elasticsearch.xpack.ql.expression.FieldAttribute;
import org.elasticsearch.xpack.ql.index.IndexResolver;
import org.elasticsearch.xpack.ql.querydsl.container.AttributeSort;
import org.elasticsearch.xpack.ql.querydsl.container.Sort;
import org.elasticsearch.xpack.ql.tree.Source;
import org.elasticsearch.xpack.ql.type.DataTypes;
import org.elasticsearch.xpack.ql.type.DefaultDataTypeRegistry;
import org.elasticsearch.xpack.ql.type.EsField;
import org.elasticsearch.xpack.ql.util.DateUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.emptySet;
import static org.elasticsearch.action.ActionListener.wrap;
import static org.elasticsearch.common.bytes.BytesReferenceTestUtils.equalBytes;
import static org.elasticsearch.index.query.QueryBuilders.idsQuery;
import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.index.query.QueryBuilders.rangeQuery;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.index.query.QueryBuilders.termsQuery;
import static org.elasticsearch.xpack.eql.EqlTestUtils.booleanArrayOf;
import static org.elasticsearch.xpack.eql.EqlTestUtils.pitId;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

public class PITAwareQueryClientTests extends ESTestCase {

    private final List<HitExtractor> keyExtractors = emptyList();
    private static final QueryBuilder[] FILTERS = new QueryBuilder[] {
        rangeQuery("some_timestamp_field").gte("2023-12-07"),
        termQuery("tier", "hot"),
        idsQuery().addIds("1", "2", "3") };
    private static final String[] INDICES = new String[] { "test1", "test2", "test3" };
    private static final SearchResponse.Cluster.Status SUCCESSFUL = SearchResponse.Cluster.Status.SUCCESSFUL;

    public void testQueryFilterUsedInPitAndSearches() {
        runSequence(frequently() ? randomFrom(FILTERS) : null, SearchResponse.Clusters.EMPTY, SearchResponse.Clusters.EMPTY);
    }

    public void testAHitMissingAfterMatchingDropsTheSequence() {
        List<Payload> missed = new ArrayList<>();
        runSequence(null, SearchResponse.Clusters.EMPTY, SearchResponse.Clusters.EMPTY, true, missed::add);
        assertEquals(0, missed.get(0).values().size());
        assertEquals(1, missed.get(0).shardFailures().size());
        assertEquals("test1", missed.get(0).shardFailures().get(0).index());
        List<Payload> complete = new ArrayList<>();
        runSequence(null, SearchResponse.Clusters.EMPTY, SearchResponse.Clusters.EMPTY, false, complete::add);
        assertEquals(1, complete.get(0).values().size());
        assertEquals(0, complete.get(0).shardFailures().size());
    }

    public void testInnerSearchFollowsTheRequestRoundTripsFlag() {
        assertFalse(innerSearchMinimizesRoundTrips(false));
        assertTrue(innerSearchMinimizesRoundTrips(true));
    }

    private boolean innerSearchMinimizesRoundTrips(boolean ccsMinimizeRoundtrips) {
        try (var threadPool = createThreadPool()) {
            SearchRequest[] captured = new SearchRequest[1];
            NoOpClient esClient = new NoOpClient(threadPool) {
                @Override
                @SuppressWarnings("unchecked")
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (request instanceof MultiSearchRequest multi) {
                        captured[0] = multi.requests().get(0);
                        listener.onFailure(new IllegalStateException("stop"));
                        return;
                    }
                    captured[0] = (SearchRequest) request;
                    SearchResponse response = SearchResponse.emptyResponseBuilder().build();
                    try {
                        listener.onResponse((Response) response);
                    } finally {
                        response.decRef();
                    }
                }
            };
            BasicQueryClient queryClient = new BasicQueryClient(basicSession(esClient, ccsMinimizeRoundtrips, true, false));
            queryClient.query(() -> SearchSourceBuilder.searchSource().query(matchAllQuery()), ActionListener.noop());
            boolean single = captured[0].isCcsMinimizeRoundtrips();
            SearchRequest inner = new SearchRequest("remote1:logs");
            inner.source(SearchSourceBuilder.searchSource().query(matchAllQuery()));
            queryClient.multiQuery(List.of(inner), ActionListener.noop());
            assertThat(captured[0].isCcsMinimizeRoundtrips(), equalTo(ccsMinimizeRoundtrips));
            return single;
        }
    }

    public void testFetchHitsLoadsTheSourceOnlyWhenAsked() {
        Consumer<EqlSession> fetchHits = session -> new BasicQueryClient(session).fetchHits(
            List.of(List.of(new HitReference("test1", "1"))),
            ActionListener.noop()
        );
        assertTrue(searchLoadsSource(true, fetchHits));
        assertFalse(searchLoadsSource(false, fetchHits));
    }

    public void testFetchHitsHandsOverTheChargeOfTheHitsOfEveryIndex() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
        AtomicLong charged = new AtomicLong();
        try (var threadPool = createThreadPool()) {
            BasicQueryClient queryClient = new BasicQueryClient(
                basicSession(chargingClient(threadPool, breaker, charged), false, true, true)
            );
            fetchChargedHits(queryClient, List.of(List.of(new HitReference("test1", "1"), new HitReference("test2", "2"))));
            assertThat(charged.get(), greaterThan(0L));
            assertThat(breaker.getUsed(), equalTo(charged.get()));
            Releasable charge = queryClient.takeFetchCharge();
            assertNull(queryClient.takeFetchCharge());
            charge.close();
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    public void testFetchHitsLeavesTheChargeWithTheSearchResponsesUnlessAskedToKeepIt() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
        AtomicLong charged = new AtomicLong();
        try (var threadPool = createThreadPool()) {
            BasicQueryClient queryClient = new BasicQueryClient(
                basicSession(chargingClient(threadPool, breaker, charged), false, true, false)
            );
            fetchChargedHits(queryClient, List.of(List.of(new HitReference("test1", "1"), new HitReference("test2", "2"))));
            assertThat(charged.get(), greaterThan(0L));
            assertNull(queryClient.takeFetchCharge());
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    public void testClosingTheClientReleasesAnUntakenFetchCharge() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
        try (var threadPool = createThreadPool()) {
            BasicQueryClient queryClient = new BasicQueryClient(
                basicSession(chargingClient(threadPool, breaker, new AtomicLong()), false, true, true)
            );
            fetchChargedHits(queryClient, List.of(List.of(new HitReference("test1", "1"))));
            assertThat(breaker.getUsed(), greaterThan(0L));
            PlainActionFuture<Boolean> closed = new PlainActionFuture<>();
            queryClient.close(closed);
            assertFalse(safeGet(closed));
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    public void testClosingThePointInTimeClientReleasesAnUntakenFetchCharge() {
        AtomicInteger released = new AtomicInteger();
        try (var threadPool = createThreadPool()) {
            PITAwareQueryClient queryClient = new PITAwareQueryClient(session(new PitClient(threadPool), false, null)) {
                @Override
                public Releasable takeFetchCharge() {
                    return released::incrementAndGet;
                }
            };
            queryClient.close(ActionListener.noop());
            assertThat(released.get(), equalTo(1));
        }
    }

    private static void fetchChargedHits(BasicQueryClient queryClient, List<List<HitReference>> refs) {
        List<List<SearchHit>> rows = new ArrayList<>();
        queryClient.fetchHits(refs, ActionListener.wrap(rows::addAll, e -> fail("the fetch failed: " + e)));
        assertThat(rows, hasSize(refs.size()));
        FetchedHits.releaseRows(rows);
    }

    private static NoOpClient chargingClient(ThreadPool threadPool, CircuitBreaker breaker, AtomicLong charged) {
        return new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                List<SearchRequest> searches = ((MultiSearchRequest) request).requests();
                MultiSearchResponse.Item[] items = new MultiSearchResponse.Item[searches.size()];
                for (int i = 0; i < items.length; i++) {
                    SearchRequest search = searches.get(i);
                    String id = ((IdsQueryBuilder) search.source().query()).ids().iterator().next();
                    long before = breaker.getUsed();
                    items[i] = new MultiSearchResponse.Item(chargedResponse(breaker, search.indices()[0], id), null);
                    charged.addAndGet(breaker.getUsed() - before);
                }
                ActionListener.respondAndRelease(listener, (Response) new MultiSearchResponse(items, 0));
            }
        };
    }

    private static SearchResponse chargedResponse(CircuitBreaker breaker, String index, String id) {
        SearchHit hit = new SearchHit(1, id);
        hit.shard(new SearchShardTarget("n1", new ShardId(index, "_na_", 0), null));
        SearchHits searchHits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0f);
        SearchResponse response;
        try {
            response = SearchResponseUtils.successfulResponse(searchHits);
        } finally {
            searchHits.decRef();
        }
        response.chargeReadResponse(breaker, 0, "fetch");
        return response;
    }

    public void testAnEventQueryHandsTheChargeOfItsHitsToThePayload() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
        Payload payload = eventQueryPayload(breaker, true);
        assertThat(breaker.getUsed(), greaterThan(0L));
        payload.takeFetchCharge().close();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testAnEventQueryLeavesTheChargeWithTheSearchResponseUnlessAskedToKeepIt() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
        Payload payload = eventQueryPayload(breaker, false);
        assertNull(payload.takeFetchCharge());
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private Payload eventQueryPayload(CircuitBreaker breaker, boolean keepFetchCharge) {
        try (var threadPool = createThreadPool()) {
            NoOpClient esClient = new NoOpClient(threadPool) {
                @Override
                @SuppressWarnings("unchecked")
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    ActionListener.respondAndRelease(listener, (Response) chargedResponse(breaker, "test1", "1"));
                }
            };
            EsField field = new EsField("@timestamp", DataTypes.DATETIME, emptyMap(), true);
            FieldAttribute timestamp = new FieldAttribute(Source.EMPTY, field.getName(), field);
            QueryContainer sorted = new QueryContainer().addSort(
                timestamp.name(),
                new AttributeSort(timestamp, Sort.Direction.ASC, Sort.Missing.LAST)
            );
            List<Payload> payloads = new ArrayList<>();
            new EsQueryExec(Source.EMPTY, emptyList(), sorted).execute(
                basicSession(esClient, false, true, keepFetchCharge),
                wrap(payloads::add, e -> fail("the event query failed: " + e))
            );
            assertThat(payloads, hasSize(1));
            return payloads.getFirst();
        }
    }

    public void testEventQueryLoadsTheSourceOnlyWhenAsked() {
        EsField field = new EsField("@timestamp", DataTypes.DATETIME, emptyMap(), true);
        FieldAttribute timestamp = new FieldAttribute(Source.EMPTY, field.getName(), field);
        AttributeSort ascending = new AttributeSort(timestamp, Sort.Direction.ASC, Sort.Missing.LAST);
        QueryContainer sorted = new QueryContainer().addSort(timestamp.name(), ascending);
        Consumer<EqlSession> eventQuery = session -> new EsQueryExec(Source.EMPTY, List.of(), sorted).execute(
            session,
            ActionListener.noop()
        );
        assertTrue(searchLoadsSource(true, eventQuery));
        assertFalse(searchLoadsSource(false, eventQuery));
    }

    private boolean searchLoadsSource(boolean fetchSource, Consumer<EqlSession> search) {
        try (var threadPool = createThreadPool()) {
            List<SearchRequest> captured = new ArrayList<>();
            NoOpClient esClient = new NoOpClient(threadPool) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (request instanceof MultiSearchRequest multi) {
                        captured.addAll(multi.requests());
                    } else if (request instanceof SearchRequest single) {
                        captured.add(single);
                    }
                    listener.onFailure(new IllegalStateException("stop"));
                }
            };
            search.accept(basicSession(esClient, false, fetchSource, false));
            assertThat(captured, hasSize(1));
            return captured.get(0).source().fetchSource().fetchSource();
        }
    }

    private static EqlSession basicSession(Client client, boolean ccsMinimizeRoundtrips, boolean fetchSource, boolean keepFetchCharge) {
        EqlConfiguration eqlConfiguration = new EqlConfiguration(
            INDICES,
            INDICES,
            org.elasticsearch.xpack.ql.util.DateUtils.UTC,
            "nobody",
            "cluster",
            null,
            emptyMap(),
            null,
            TimeValue.timeValueSeconds(30),
            null,
            123,
            1,
            true,
            true,
            null,
            "",
            new TaskId("test", 123),
            new EqlSearchTask(
                randomLong(),
                "transport",
                EqlSearchAction.NAME,
                "",
                null,
                emptyMap(),
                emptyMap(),
                new AsyncExecutionId("", new TaskId(randomAlphaOfLength(10), 1)),
                TimeValue.timeValueDays(5)
            ),
            false,
            null,
            null,
            ccsMinimizeRoundtrips,
            fetchSource,
            keepFetchCharge,
            null
        );
        return new EqlSession(
            client,
            eqlConfiguration,
            new IndexResolver(client, "cluster", DefaultDataTypeRegistry.INSTANCE, () -> emptySet()),
            new PreAnalyzer(),
            new PostAnalyzer(),
            new EqlFunctionRegistry(),
            new Verifier(new Metrics()),
            new Optimizer(),
            new Planner(),
            NoopCircuitBreaker.INSTANCE
        );
    }

    public void testRemoteClustersSkippedByThePitOrASearchAreRecorded() {
        ShardSearchFailure openFailure = new ShardSearchFailure(new IllegalStateException("remote1 lost"));
        ShardSearchFailure searchFailure = new ShardSearchFailure(new IllegalStateException("remote2 lost"));
        ShardSearchFailure shardFailure = new ShardSearchFailure(new IllegalStateException("remote3 shard lost"));
        ShardSearchFailure everyShardLost = new ShardSearchFailure(
            new IllegalStateException("remote4 shard lost"),
            new SearchShardTarget("n1", new ShardId("test1", "_na_", 0), "remote4")
        );
        EqlSession eqlSession = runSequence(
            null,
            clusters(cluster("remote1", SearchResponse.Cluster.Status.SKIPPED, openFailure), cluster("remote2", SUCCESSFUL)),
            clusters(
                cluster("remote2", SearchResponse.Cluster.Status.SKIPPED, searchFailure),
                cluster("remote3", SearchResponse.Cluster.Status.PARTIAL, shardFailure),
                cluster("remote4", SearchResponse.Cluster.Status.SKIPPED, everyShardLost)
            )
        );
        assertThat(eqlSession.skippedClusters(), equalTo(Map.of("remote1", List.of(openFailure), "remote2", List.of(searchFailure))));
    }

    public void testAnExternalPointInTimeIsOnlySearchedAndSequencesReferenceTheMatchedDocuments() {
        try (var threadPool = createThreadPool()) {
            int stages = randomIntBetween(2, 5);
            PitClient esClient = new PitClient(threadPool);
            BytesReference initialId = esClient.latestPitId;
            List<BytesReference> ids = new ArrayList<>();
            ExternalPointInTime external = new ExternalPointInTime(initialId, ids::add);
            PITAwareQueryClient eqlClient = new PITAwareQueryClient(session(esClient, false, external));
            assertTrue(eqlClient.usesExternalPointInTime());

            List<Payload> payloads = new ArrayList<>();
            executeSequence(eqlClient, stages, NoopCircuitBreaker.INSTANCE, wrap(payloads::add, e -> fail("Shouldn't have failed")));

            assertThat(esClient.multiSearches, equalTo(0));
            assertThat(payloads.getFirst().clusterShards(), equalTo(List.of()));
            assertThat(ids, equalTo(esClient.handedOutIds));
            List<BytesReference> expectedSent = new ArrayList<>();
            expectedSent.add(initialId);
            expectedSent.addAll(esClient.handedOutIds.subList(0, esClient.handedOutIds.size() - 1));
            assertThat(esClient.sentIds, equalTo(expectedSent));
            Sequence sequence = (Sequence) payloads.getFirst().values().getFirst();
            assertThat(sequence.events().size(), equalTo(stages));
            for (int i = 0; i < stages; i++) {
                Event event = sequence.events().get(i);
                assertThat(event.id(), equalTo(String.valueOf(i)));
                assertThat(event.docReference(), equalTo(new EventDocReference(PitClient.matchedShard(i), PitClient.matchedDoc(i))));
            }

            List<Boolean> closed = new ArrayList<>();
            eqlClient.close(wrap(closed::add, e -> fail("Shouldn't have failed")));
            assertThat(closed, equalTo(List.of(false)));
        }
    }

    public void testAnEventQueryOnAnExternalPointInTimeIsSortedByShardDocAndCarriesDocReferences() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool);
            List<BytesReference> ids = new ArrayList<>();
            EqlSession eqlSession = session(esClient, false, new ExternalPointInTime(esClient.latestPitId, ids::add));
            List<Payload> payloads = new ArrayList<>();
            new EsQueryExec(Source.EMPTY, emptyList(), new QueryContainer()).execute(
                eqlSession,
                wrap(payloads::add, e -> fail("Shouldn't have failed"))
            );

            assertThat(esClient.lastSearch.source().sorts().getLast(), equalTo(SortBuilders.pitTiebreaker()));
            assertFalse(esClient.lastSearch.source().fetchSource().fetchSource());
            assertNull(esClient.lastSearch.source().fetchFields());
            assertThat(ids, equalTo(esClient.handedOutIds));
            assertThat(payloads.getFirst().clusterShards(), equalTo(List.of()));
            Event event = (Event) payloads.getFirst().values().getFirst();
            assertThat(event.docReference(), equalTo(new EventDocReference(PitClient.matchedShard(0), PitClient.matchedDoc(0))));
        }
    }

    public void testAnExternalPointInTimeOnMoreIndicesIsSearchedOnlyOnTheResolvedOnes() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool, "test1", "test2", "test3", "other");
            ExternalPointInTime external = new ExternalPointInTime(esClient.latestPitId, id -> {});
            EqlSession eqlSession = session(esClient, false, external, Set.of("test1", "test3"));
            new EsQueryExec(Source.EMPTY, emptyList(), new QueryContainer()).execute(
                eqlSession,
                wrap(p -> {}, e -> fail("Shouldn't have failed"))
            );

            assertFilteredBy(esClient.lastSearch.source().query(), termsQuery("_index", List.of("test1", "test3")));
        }
    }

    public void testTheIndexFilterOfAnExternalPointInTimeKeepsToTheResolvedIndices() {
        BytesReference id = pitId("logs-1", "logs-2", "logs-old", "other");
        assertNull(PITAwareQueryClient.indexFilter(new ExternalPointInTime(id, i -> {}, Set.of("logs-1", "logs-2", "logs-old", "other"))));
        assertNull(
            PITAwareQueryClient.indexFilter(new ExternalPointInTime(id, i -> {}, Set.of("logs-1", "logs-2", "logs-old", "other", "x")))
        );
        assertThat(
            PITAwareQueryClient.indexFilter(new ExternalPointInTime(id, i -> {}, Set.of("logs-1"))),
            equalTo(termQuery("_index", "logs-1"))
        );
        assertThat(
            PITAwareQueryClient.indexFilter(new ExternalPointInTime(id, i -> {}, Set.of("logs-1", "logs-2", "logs-3"))),
            equalTo(termsQuery("_index", List.of("logs-1", "logs-2")))
        );
        assertThat(
            PITAwareQueryClient.indexFilter(new ExternalPointInTime(id, i -> {}, Set.of("logs-3"))),
            equalTo(termsQuery("_index", List.of()))
        );
        expectThrows(EqlIllegalArgumentException.class, () -> PITAwareQueryClient.indexFilter(new ExternalPointInTime(id, i -> {})));
    }

    public void testShardFailuresOfIndicesOutsideThePatternAreNotEqls() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool, "test1", "other");
            ExternalPointInTime external = new ExternalPointInTime(esClient.latestPitId, id -> {});
            PITAwareQueryClient eqlClient = new PITAwareQueryClient(session(esClient, false, external, Set.of("test1")));
            ShardSearchFailure searched = shardFailure("test1");
            ShardSearchFailure noShard = new ShardSearchFailure(new IllegalStateException("lost"));
            SearchResponse response = PitClient.response(esClient.latestPitId, List.of(searched, shardFailure("other"), noShard), false);
            try {
                assertThat(eqlClient.searchFailures(response), equalTo(List.of(searched, noShard)));
            } finally {
                response.decRef();
            }
        }
    }

    public void testWithoutPartialResultsOnlyAShardFailureOfThePatternFailsTheSearch() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool, "test1", "other");
            ExternalPointInTime external = new ExternalPointInTime(esClient.latestPitId, id -> {});
            EsQueryExec query = new EsQueryExec(Source.EMPTY, emptyList(), new QueryContainer());

            esClient.searchShardFailures = List.of(shardFailure("other"));
            List<Payload> payloads = new ArrayList<>();
            query.execute(session(esClient, false, external, Set.of("test1"), false), wrap(payloads::add, e -> fail(e.getMessage())));
            assertThat(payloads.size(), equalTo(1));
            assertTrue(esClient.lastSearch.allowPartialSearchResults());

            esClient.searchShardFailures = List.of(shardFailure("test1"));
            List<Exception> failures = new ArrayList<>();
            query.execute(
                session(esClient, false, external, Set.of("test1"), false),
                wrap(p -> fail("Shouldn't have succeeded"), failures::add)
            );
            assertThat(failures.size(), equalTo(1));
            assertThat(failures.getFirst(), instanceOf(EqlIllegalArgumentException.class));
            assertThat(failures.getFirst().getMessage(), containsString("test1 lost"));
        }
    }

    public void testWithoutPartialResultsATimedOutSearchOnMoreIndicesThanThePatternFails() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool, "test1", "other");
            esClient.timedOut = true;
            ExternalPointInTime external = new ExternalPointInTime(esClient.latestPitId, id -> {});
            EsQueryExec query = new EsQueryExec(Source.EMPTY, emptyList(), new QueryContainer());

            List<Exception> failures = new ArrayList<>();
            query.execute(
                session(esClient, false, external, Set.of("test1"), false),
                wrap(p -> fail("Shouldn't have succeeded"), failures::add)
            );
            assertThat(failures.size(), equalTo(1));
            assertThat(failures.getFirst().getMessage(), containsString("Time exceeded"));

            List<Payload> payloads = new ArrayList<>();
            query.execute(session(esClient, false, external, Set.of("test1"), true), wrap(payloads::add, e -> fail(e.getMessage())));
            assertThat(payloads.size(), equalTo(1));
        }
    }

    public void testAPointInTimeOnThePatternsIndicesOnlyLeavesPartialResultsToCore() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool, "test1");
            ExternalPointInTime external = new ExternalPointInTime(esClient.latestPitId, id -> {});
            new EsQueryExec(Source.EMPTY, emptyList(), new QueryContainer()).execute(
                session(esClient, false, external, Set.of("test1"), false),
                wrap(p -> {}, e -> fail(e.getMessage()))
            );
            assertFalse(esClient.lastSearch.allowPartialSearchResults());
        }
    }

    private static ShardSearchFailure shardFailure(String index) {
        return new ShardSearchFailure(
            new IllegalStateException(index + " lost"),
            new SearchShardTarget("n1", new ShardId(index, "_na_", 0), null)
        );
    }

    public void testAFailedSearchDoesNotCloseAnExternalPointInTime() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool);
            esClient.failingSearch = 1;
            List<BytesReference> ids = new ArrayList<>();
            EqlSession eqlSession = session(esClient, false, new ExternalPointInTime(esClient.latestPitId, ids::add));
            List<Exception> failures = new ArrayList<>();
            new EsQueryExec(Source.EMPTY, emptyList(), new QueryContainer()).execute(
                eqlSession,
                wrap(p -> fail("Shouldn't have succeeded"), failures::add)
            );

            assertThat(failures, equalTo(List.of(esClient.searchFailure)));
            assertThat(ids, equalTo(List.of()));
        }
    }

    public void testIdsHandedOutBeforeALaterSearchFailsReachTheCaller() {
        try (var threadPool = createThreadPool()) {
            int stages = randomIntBetween(2, 5);
            PitClient esClient = new PitClient(threadPool);
            esClient.failingSearch = randomIntBetween(2, stages);
            List<BytesReference> ids = new ArrayList<>();
            PITAwareQueryClient eqlClient = new PITAwareQueryClient(
                session(esClient, false, new ExternalPointInTime(esClient.latestPitId, ids::add))
            );
            List<Exception> failures = new ArrayList<>();
            executeSequence(eqlClient, stages, NoopCircuitBreaker.INSTANCE, wrap(p -> fail("Shouldn't have succeeded"), failures::add));

            assertThat(failures, equalTo(List.of(esClient.searchFailure)));
            assertThat(ids.size(), equalTo(esClient.failingSearch - 1));
            assertThat(ids, equalTo(esClient.handedOutIds));
        }
    }

    public void testTheIdOfASuccessfulItemReachesTheOwnerWhenASiblingFails() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool);
            List<BytesReference> ids = new ArrayList<>();
            PITAwareQueryClient eqlClient = new PITAwareQueryClient(
                session(esClient, false, new ExternalPointInTime(esClient.latestPitId, ids::add))
            );
            BytesReference relocated = esClient.relocated();
            esClient.itemIds = Arrays.asList(null, relocated);
            List<Exception> failures = new ArrayList<>();
            eqlClient.multiQuery(List.of(search(), search()), wrap(r -> fail("Shouldn't have succeeded"), failures::add));

            assertThat(failures, equalTo(List.of(esClient.itemFailure)));
            assertThat(ids, equalTo(List.of(relocated)));
            eqlClient.query(() -> SearchSourceBuilder.searchSource().query(matchAllQuery()), ActionListener.noop());
            assertThat(esClient.sentIds.getLast(), equalBytes(relocated));
        }
    }

    public void testTheIdsOfEveryItemThatMovedAShardReachTheOwner() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool);
            BytesReference sent = esClient.latestPitId;
            List<BytesReference> ids = new ArrayList<>();
            PITAwareQueryClient eqlClient = new PITAwareQueryClient(session(esClient, false, new ExternalPointInTime(sent, ids::add)));
            BytesReference first = esClient.relocated();
            BytesReference second = esClient.relocated();
            esClient.itemIds = List.of(sent, first, sent, second, second);
            List<MultiSearchResponse> responses = new ArrayList<>();
            eqlClient.multiQuery(
                List.of(search(), search(), search(), search(), search()),
                wrap(responses::add, e -> fail("Shouldn't have failed"))
            );

            assertThat(responses.size(), equalTo(1));
            assertThat(ids, equalTo(List.of(first, second)));
            eqlClient.query(() -> SearchSourceBuilder.searchSource().query(matchAllQuery()), ActionListener.noop());
            assertThat(esClient.sentIds.getLast(), equalBytes(second));
        }
    }

    private static SearchRequest search() {
        return new SearchRequest().source(SearchSourceBuilder.searchSource().query(matchAllQuery()));
    }

    private static void assertFilteredBy(QueryBuilder query, QueryBuilder filter) {
        if (query.equals(filter)) {
            return;
        }
        assertThat(query, instanceOf(BoolQueryBuilder.class));
        assertThat(((BoolQueryBuilder) query).filter(), hasItem(filter));
    }

    public void testAPointInTimeOfEqlsOwnGoesOnWithTheIdOfTheLastItemThatMovedAShard() {
        try (var threadPool = createThreadPool()) {
            PitClient esClient = new PitClient(threadPool);
            esClient.opensPointInTime = true;
            BytesReference opened = esClient.latestPitId;
            PITAwareQueryClient eqlClient = new PITAwareQueryClient(session(esClient, false, null));
            BytesReference first = esClient.relocated();
            BytesReference second = esClient.relocated();
            esClient.itemIds = List.of(opened, first, second, opened);
            List<MultiSearchResponse> responses = new ArrayList<>();
            eqlClient.multiQuery(List.of(search(), search(), search(), search()), wrap(responses::add, e -> fail("Shouldn't have failed")));

            assertThat(responses.size(), equalTo(1));
            assertThat(esClient.sentIds, equalTo(List.of(opened, opened, opened, opened)));
            eqlClient.query(() -> SearchSourceBuilder.searchSource().query(matchAllQuery()), ActionListener.noop());
            assertThat(esClient.sentIds.getLast(), equalBytes(second));
        }
    }

    private EqlSession session(NoOpClient esClient, boolean ccsMinimizeRoundtrips, ExternalPointInTime external) {
        return session(esClient, ccsMinimizeRoundtrips, external, Set.of(INDICES));
    }

    private EqlSession session(NoOpClient esClient, boolean ccsMinimizeRoundtrips, ExternalPointInTime external, Set<String> resolved) {
        return session(esClient, ccsMinimizeRoundtrips, external, resolved, true);
    }

    private EqlSession session(
        NoOpClient esClient,
        boolean ccsMinimizeRoundtrips,
        ExternalPointInTime external,
        Set<String> resolvedIndices,
        boolean allowPartialSearchResults
    ) {
        EqlConfiguration eqlConfiguration = new EqlConfiguration(
            INDICES,
            INDICES,
            DateUtils.UTC,
            "nobody",
            "cluster",
            null,
            emptyMap(),
            null,
            TimeValue.timeValueSeconds(30),
            null,
            123,
            1,
            allowPartialSearchResults,
            true,
            null,
            "",
            new TaskId("test", 123),
            new EqlSearchTask(
                randomLong(),
                "transport",
                EqlSearchAction.NAME,
                "",
                null,
                emptyMap(),
                emptyMap(),
                new AsyncExecutionId("", new TaskId(randomAlphaOfLength(10), 1)),
                TimeValue.timeValueDays(5)
            ),
            false,
            null,
            null,
            ccsMinimizeRoundtrips,
            true,
            false,
            external == null ? null : external.withIndices(resolvedIndices)
        );
        return new EqlSession(
            esClient,
            eqlConfiguration,
            new IndexResolver(esClient, "cluster", DefaultDataTypeRegistry.INSTANCE, () -> emptySet()),
            new PreAnalyzer(),
            new PostAnalyzer(),
            new EqlFunctionRegistry(),
            new Verifier(new Metrics()),
            new Optimizer(),
            new Planner(),
            NoopCircuitBreaker.INSTANCE
        );
    }

    // stands in for the search actions, so a test sets the id each search and each multi-search item hands back
    private static class PitClient extends NoOpClient {
        private final String[] pitIndices;
        private int relocations;
        private BytesReference latestPitId;
        private final List<BytesReference> handedOutIds = new ArrayList<>();
        private final List<BytesReference> sentIds = new ArrayList<>();
        private int searches;
        private int multiSearches;
        private SearchRequest lastSearch;
        private int failingSearch = -1;
        private boolean opensPointInTime;
        private List<ShardSearchFailure> searchShardFailures = List.of();
        private boolean timedOut;
        private List<BytesReference> itemIds = List.of();
        private final Exception searchFailure = new IllegalStateException("search failed");
        private final Exception itemFailure = new IllegalStateException("item failed");

        PitClient(ThreadPool threadPool, String... pitIndices) {
            super(threadPool);
            this.pitIndices = pitIndices.length == 0 ? INDICES : pitIndices;
            this.latestPitId = relocated();
        }

        BytesReference relocated() {
            String node = "node_" + relocations++;
            Map<ShardId, String> nodeByShard = new LinkedHashMap<>();
            for (String index : pitIndices) {
                nodeByShard.put(new ShardId(index, "_na_", 0), node);
            }
            return pitId(nodeByShard);
        }

        static String index(int ordinal) {
            return INDICES[ordinal % INDICES.length];
        }

        static ShardId matchedShard(int ordinal) {
            return new ShardId(index(ordinal), "_na_", ordinal % 3);
        }

        static int matchedDoc(int ordinal) {
            return 100 + ordinal;
        }

        @SuppressWarnings("unchecked")
        @Override
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (request instanceof OpenPointInTimeRequest && opensPointInTime) {
                listener.onResponse((Response) new OpenPointInTimeResponse(latestPitId, 1, 1, 0, 0, SearchResponse.Clusters.EMPTY));
            } else if (request instanceof ClosePointInTimeRequest && opensPointInTime) {
                listener.onResponse((Response) new ClosePointInTimeResponse(true, 1));
            } else if (request instanceof OpenPointInTimeRequest || request instanceof ClosePointInTimeRequest) {
                fail("an external point in time must not be opened or closed, but got [" + request + "]");
            } else if (request instanceof MultiSearchRequest multi) {
                multiSearches++;
                MultiSearchResponse.Item[] items = new MultiSearchResponse.Item[multi.requests().size()];
                for (int i = 0; i < items.length; i++) {
                    sentIds.add(multi.requests().get(i).source().pointInTimeBuilder().getEncodedId());
                    BytesReference id = itemIds.get(i);
                    items[i] = id == null
                        ? new MultiSearchResponse.Item(null, itemFailure)
                        : new MultiSearchResponse.Item(response(id), null);
                }
                ActionListener.respondAndRelease(listener, (Response) new MultiSearchResponse(items, 0));
            } else if (request instanceof SearchRequest search) {
                lastSearch = search;
                sentIds.add(search.source().pointInTimeBuilder().getEncodedId());
                if (++searches == failingSearch) {
                    listener.onFailure(searchFailure);
                    return;
                }
                int ordinal = search.source().terminateAfter();
                SearchHit hit = new SearchHit(ordinal, String.valueOf(ordinal));
                hit.shard(new SearchShardTarget("n1", matchedShard(ordinal), null));
                long shardDoc = ShardDocSortField.encodeShardAndDoc(randomIntBetween(0, 10), matchedDoc(ordinal));
                hit.sortValues(
                    new SearchSortValues(
                        new Long[] { (long) ordinal, shardDoc },
                        new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW }
                    )
                );
                latestPitId = relocated();
                handedOutIds.add(latestPitId);
                ActionListener.respondAndRelease(listener, (Response) response(latestPitId, searchShardFailures, timedOut, hit));
            } else {
                super.doExecute(action, request, listener);
            }
        }

        private static SearchResponse response(BytesReference pitId, SearchHit... hits) {
            return response(pitId, List.of(), false, hits);
        }

        private static SearchResponse response(
            BytesReference pitId,
            List<ShardSearchFailure> failures,
            boolean timedOut,
            SearchHit... hits
        ) {
            SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 0.0f);
            try {
                return new SearchResponse(
                    searchHits,
                    null,
                    null,
                    timedOut,
                    false,
                    null,
                    0,
                    null,
                    1,
                    1,
                    0,
                    0,
                    failures,
                    List.of(),
                    SearchResponse.Clusters.EMPTY,
                    pitId,
                    null,
                    null
                );
            } finally {
                searchHits.decRef();
            }
        }
    }

    private static SearchResponse.Clusters clusters(SearchResponse.Cluster... clusters) {
        Map<String, SearchResponse.Cluster> byAlias = new HashMap<>();
        for (SearchResponse.Cluster cluster : clusters) {
            byAlias.put(cluster.getClusterAlias(), cluster);
        }
        return new SearchResponse.Clusters(byAlias);
    }

    private static SearchResponse.Cluster cluster(String alias, SearchResponse.Cluster.Status status, ShardSearchFailure... failures) {
        return new SearchResponse.Cluster(alias, "test1", true, status, 1, 0, 0, 0, List.of(failures), null, false, null);
    }

    private EqlSession runSequence(QueryBuilder filter, SearchResponse.Clusters pitClusters, SearchResponse.Clusters searchClusters) {
        return runSequence(filter, pitClusters, searchClusters, false, payload -> {});
    }

    private EqlSession runSequence(
        QueryBuilder filter,
        SearchResponse.Clusters pitClusters,
        SearchResponse.Clusters searchClusters,
        boolean missFetchedHit,
        Consumer<Payload> payloadConsumer
    ) {
        try (var threadPool = createThreadPool()) {
            int stages = randomIntBetween(2, 5);
            final var esClient = new ESMockClient(threadPool, filter, stages, pitClusters, searchClusters);

            EqlConfiguration eqlConfiguration = new EqlConfiguration(
                INDICES,
                DateUtils.UTC,
                "nobody",
                "cluster",
                filter,
                emptyMap(),
                null,
                TimeValue.timeValueSeconds(30),
                null,
                123,
                1,
                randomBoolean(),
                randomBoolean(),
                null,
                "",
                new TaskId("test", 123),
                new EqlSearchTask(
                    randomLong(),
                    "transport",
                    EqlSearchAction.NAME,
                    "",
                    null,
                    emptyMap(),
                    emptyMap(),
                    new AsyncExecutionId("", new TaskId(randomAlphaOfLength(10), 1)),
                    TimeValue.timeValueDays(5)
                )
            );
            IndexResolver indexResolver = new IndexResolver(esClient, "cluster", DefaultDataTypeRegistry.INSTANCE, () -> emptySet());
            CircuitBreaker cb = NoopCircuitBreaker.INSTANCE;
            EqlSession eqlSession = new EqlSession(
                esClient,
                eqlConfiguration,
                indexResolver,
                new PreAnalyzer(),
                new PostAnalyzer(),
                new EqlFunctionRegistry(),
                new Verifier(new Metrics()),
                new Optimizer(),
                new Planner(),
                cb
            );
            QueryClient eqlClient = new PITAwareQueryClient(eqlSession) {
                @Override
                public void fetchHits(Iterable<List<HitReference>> refs, ActionListener<List<List<SearchHit>>> listener) {
                    List<List<SearchHit>> searchHits = new ArrayList<>();
                    boolean first = true;
                    for (List<HitReference> ref : refs) {
                        List<SearchHit> hits = new ArrayList<>(ref.size());
                        int index = 0;
                        for (HitReference hitRef : ref) {
                            if (missFetchedHit && first && index == ref.size() - 1) {
                                hits.add(null);
                            } else {
                                hits.add(new SearchHit(-1, hitRef.id()));
                            }
                            index++;
                        }
                        first = false;
                        searchHits.add(hits);
                    }
                    listener.onResponse(searchHits);
                }
            };
            executeSequence(eqlClient, stages, cb, wrap(payloadConsumer::accept, e -> fail("Shouldn't have failed")));
            return eqlSession;
        }
    }

    private void executeSequence(QueryClient eqlClient, int stages, CircuitBreaker cb, ActionListener<Payload> listener) {
        List<SequenceCriterion> criteria = new ArrayList<>(stages);
        for (int i = 0; i < stages; i++) {
            final int j = i;
            criteria.add(
                new SequenceCriterion(
                    i,
                    new BoxedQueryRequest(
                        () -> SearchSourceBuilder.searchSource().size(10).query(matchAllQuery()).terminateAfter(j),
                        "@timestamp",
                        emptyList(),
                        emptySet()
                    ),
                    keyExtractors,
                    TimestampExtractor.INSTANCE,
                    null,
                    ImplicitTiebreakerHitExtractor.INSTANCE,
                    false,
                    false
                )
            );
        }

        SequenceMatcher matcher = new SequenceMatcher(stages, false, TimeValue.MINUS_ONE, null, booleanArrayOf(stages, false), cb);
        TumblingWindow window = new TumblingWindow(
            eqlClient,
            criteria,
            null,
            matcher,
            Collections.emptyList(),
            randomBoolean(),
            randomBoolean()
        );
        window.execute(listener);
    }

    /**
     *  This class is used by {@code PITFailureTests.testPitCloseOnFailure} method
     *  to test that PIT close is never (wrongly) invoked if PIT open failed.
     */
    private class ESMockClient extends NoOpClient {
        private final QueryBuilder filter;
        private final BytesReference pitId = SearchContextId.encode(List.of(), Map.of(), TransportVersion.current(), List.of());
        private final SearchResponse.Clusters pitClusters;
        private final SearchResponse.Clusters searchClusters;
        private boolean openedPIT = false;
        private int searchRequestsRemainingCount;

        ESMockClient(
            ThreadPool threadPool,
            QueryBuilder filter,
            int stages,
            SearchResponse.Clusters pitClusters,
            SearchResponse.Clusters searchClusters
        ) {
            super(threadPool);
            this.filter = filter;
            this.searchRequestsRemainingCount = stages;
            this.pitClusters = pitClusters;
            this.searchClusters = searchClusters;
        }

        @SuppressWarnings("unchecked")
        @Override
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (request instanceof OpenPointInTimeRequest openPIT) {
                assertFalse(openedPIT);
                assertEquals(filter, openPIT.indexFilter()); // check that the filter passed on to the eql query is used in opening the pit
                assertArrayEquals(INDICES, openPIT.indices()); // indices for opening pit should be the same as for the eql query itself

                openedPIT = true;
                OpenPointInTimeResponse response = new OpenPointInTimeResponse(pitId, 1, 1, 0, 0, pitClusters);
                listener.onResponse((Response) response);
            } else if (request instanceof ClosePointInTimeRequest closePIT) {
                assertTrue(openedPIT);
                assertThat(closePIT.getId(), equalBytes(pitId));

                openedPIT = false;
                ClosePointInTimeResponse response = new ClosePointInTimeResponse(true, 1);
                listener.onResponse((Response) response);
            } else if (request instanceof SearchRequest searchRequest) {
                assertTrue(openedPIT);
                searchRequestsRemainingCount--;
                assertTrue(searchRequestsRemainingCount >= 0);

                assertThat(searchRequest.source().pointInTimeBuilder().getEncodedId(), equalBytes(pitId));
                assertEquals(0, searchRequest.indices().length); // no indices set in the search request
                assertEquals(1, searchRequest.source().subSearches().size());

                BoolQueryBuilder actualQuery = (BoolQueryBuilder) searchRequest.source().subSearches().get(0).getQueryBuilder();
                assertEquals(3, actualQuery.filter().size());
                assertTrue(actualQuery.filter().get(0) instanceof MatchAllQueryBuilder); // the match_all we used when building the criteria
                assertTrue(actualQuery.filter().get(1) instanceof RangeQueryBuilder);
                QueryBuilder expectedQuery = termsQuery("_index", INDICES); // indices should be used as a filter further on
                assertEquals(expectedQuery, actualQuery.filter().get(2));

                handleSearchRequest(listener, searchRequest);
            } else {
                super.doExecute(action, request, listener);
            }
        }

        @SuppressWarnings("unchecked")
        <Response extends ActionResponse> void handleSearchRequest(ActionListener<Response> listener, SearchRequest searchRequest) {
            int ordinal = searchRequest.source().terminateAfter();
            SearchHit searchHit = new SearchHit(ordinal, String.valueOf(ordinal));
            searchHit.shard(new SearchShardTarget("n1", new ShardId(INDICES[0], "_na_", 0), null));
            searchHit.sortValues(
                new SearchSortValues(new Long[] { (long) ordinal, 1L }, new DocValueFormat[] { DocValueFormat.RAW, DocValueFormat.RAW })
            );

            SearchHits searchHits = new SearchHits(new SearchHit[] { searchHit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 0.0f);
            SearchResponse response = new SearchResponse(
                searchHits,
                null,
                null,
                false,
                false,
                null,
                0,
                null,
                2,
                0,
                0,
                0,
                List.of(),
                List.of(),
                searchClusters,
                searchRequest.pointInTimeBuilder().getEncodedId(),
                null,
                null
            );

            try {
                ActionListener.respondAndRelease(listener, (Response) response);
            } finally {
                searchHits.decRef();
            }
        }
    }

    private static class TimestampExtractor implements HitExtractor {

        static final TimestampExtractor INSTANCE = new TimestampExtractor();

        @Override
        public String getWriteableName() {
            return null;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {}

        @Override
        public String hitName() {
            return null;
        }

        @Override
        public Timestamp extract(SearchHit hit) {
            return Timestamp.of(String.valueOf(hit.docId()));
        }
    }
}
