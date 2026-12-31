/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.apache.logging.log4j.Level;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.shard.IllegalIndexShardStateException;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.aggregations.AggregationBuilder;
import org.elasticsearch.search.aggregations.BucketOrder;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.bucket.terms.StringTerms;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.Min;
import org.elasticsearch.search.aggregations.metrics.MinAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.Sum;
import org.elasticsearch.search.aggregations.metrics.SumAggregationBuilder;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;
import org.hamcrest.Matcher;
import org.junit.After;
import org.junit.Before;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.elasticsearch.test.LambdaMatchers.transformedItemsMatch;
import static org.elasticsearch.test.LambdaMatchers.transformedMatch;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class IndexUsageRecordStoreTests extends ESTestCase {

    private static final String CLUSTER_UUID = "test-cluster-uuid";

    private ThreadPool threadPool;
    private ClusterService clusterService;

    @Before
    public void createClusterService() {
        threadPool = new TestThreadPool(getTestName());
        clusterService = ClusterServiceUtils.createClusterService(threadPool);
    }

    @After
    public void stopClusterService() {
        clusterService.close();
        terminate(threadPool);
    }

    /** Nothing is written or read until the cluster UUID is committed: every record is stamped with it. */
    public void testNotReadyUntilTheClusterUuidIsCommitted() {
        BulkStubClient client = new BulkStubClient(threadPool, IndexUsageRecordStoreTests::allStored);
        IndexUsageRecordStore store = new IndexUsageRecordStore(client, clusterService);
        assertThat(store.ready(), is(false));

        ElasticsearchStatusException writeFailure = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(1)));
        assertThat(writeFailure, hasStatus(RestStatus.SERVICE_UNAVAILABLE));
        assertThat(client.bulkRequest, nullValue());

        ElasticsearchStatusException readFailure = expectThrows(ElasticsearchStatusException.class, () -> read(store, null, null));
        assertThat(readFailure, hasStatus(RestStatus.SERVICE_UNAVAILABLE));

        // a state with an uncommitted UUID, as while the first master election is still running, keeps the gate closed
        publishClusterUuid(false);
        assertThat(store.ready(), is(false));

        publishClusterUuid(true);
        assertThat(store.ready(), is(true));
        write(store, records(1));
        assertThat(client.bulkRequest, notNullValue());
    }

    /** An empty batch is success without a bulk: TransportStoreUsageAction can pass one after dropping all violations. */
    public void testAnEmptyBatchIsSuccessWithoutABulk() {
        BulkStubClient client = new BulkStubClient(threadPool, IndexUsageRecordStoreTests::allStored);
        write(readyStore(client), List.of());
        assertThat(client.bulkRequest, nullValue());
    }

    /** One bulk of creates per batch: dedupe by {@code _id}, explicit timeout, the committed cluster UUID on every record. */
    public void testWritesOneBulkOfCreates() {
        BulkStubClient client = new BulkStubClient(threadPool, IndexUsageRecordStoreTests::allStored);
        IndexUsageRecordStore store = readyStore(client);

        Instant timestamp = Instant.parse("2026-12-21T10:15:30.123Z");
        write(
            store,
            List.of(
                new StoreUsageAction.UsageRecord("wf-1", timestamp, "workflows", "managed", 3),
                new StoreUsageAction.UsageRecord("ab-1", timestamp, "agent_builder", null, 7)
            )
        );

        BulkRequest bulk = client.bulkRequest;
        assertThat(bulk.timeout(), equalTo(IndexUsageRecordStore.WRITE_TIMEOUT));
        assertThat(bulk.numberOfActions(), equalTo(2));
        for (DocWriteRequest<?> request : bulk.requests()) {
            assertThat(request.index(), equalTo(StoreUsageAction.USAGE_INDEX));
            assertThat(request.opType(), equalTo(DocWriteRequest.OpType.CREATE));
        }
        IndexRequest first = (IndexRequest) bulk.requests().get(0);
        assertThat(first.id(), equalTo("wf-1"));
        assertThat(
            first.sourceAsMap(),
            equalTo(
                Map.of(
                    UsageStoreIndex.USAGE_TYPE_FIELD,
                    "workflows",
                    UsageStoreIndex.SUB_TYPE_FIELD,
                    "managed",
                    UsageStoreIndex.USAGE_TIMESTAMP_FIELD,
                    timestamp.toEpochMilli(),
                    UsageStoreIndex.QUANTITY_FIELD,
                    3,
                    UsageStoreIndex.INSTANCE_GROUP_ID_FIELD,
                    CLUSTER_UUID
                )
            )
        );
        // a record without a sub-type is stored without the field: not "", not null
        IndexRequest second = (IndexRequest) bulk.requests().get(1);
        assertThat(second.id(), equalTo("ab-1"));
        assertThat(
            second.sourceAsMap(),
            equalTo(
                Map.of(
                    UsageStoreIndex.USAGE_TYPE_FIELD,
                    "agent_builder",
                    UsageStoreIndex.USAGE_TIMESTAMP_FIELD,
                    timestamp.toEpochMilli(),
                    UsageStoreIndex.QUANTITY_FIELD,
                    7,
                    UsageStoreIndex.INSTANCE_GROUP_ID_FIELD,
                    CLUSTER_UUID
                )
            )
        );
    }

    /** A resent record that is already stored fails its create with 409, which is success: writes are idempotent. */
    public void testADuplicateIsSuccess() {
        BulkStubClient client = new BulkStubClient(
            threadPool,
            bulk -> response(
                stored(0, "id-0"),
                failed(1, "id-1", new VersionConflictEngineException(shardId(), "id-1", "document already exists"))
            )
        );
        write(readyStore(client), records(2));
    }

    /** Any retryable item failure fails the whole batch as retryable, whatever the other items did. */
    public void testARetryableItemFailureFailsTheBatch() {
        List<Exception> retryableCauses = List.of(
            new EsRejectedExecutionException("write queue is full"), // 429
            new ElasticsearchException("internal failure"), // 500
            new ClusterBlockException(Set.of(Metadata.CLUSTER_READ_ONLY_BLOCK)), // the global read-only block is 403
            new ClusterBlockException(Set.of(IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK)), // the flood-stage disk block is 429
            new IndexNotFoundException(StoreUsageAction.USAGE_INDEX), // a feature reset racing the bulk (404)
            // shard recovering/relocating: also 404, only retryable via isShardNotAvailableException
            new IllegalIndexShardStateException(shardId(), IndexShardState.RECOVERING, "shard not ready")
        );
        for (Exception cause : retryableCauses) {
            BulkStubClient client = new BulkStubClient(threadPool, bulk -> response(stored(0, "id-0"), failed(1, "id-1", cause)));
            IndexUsageRecordStore store = readyStore(client);
            ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(2)));
            assertThat(e, hasStatus(RestStatus.TOO_MANY_REQUESTS));
            assertThat(e.getCause(), sameInstance(cause));
        }
    }

    public void testAFailedBulkFailsTheBatch() {
        RuntimeException failure = new RuntimeException("simulated");
        BulkStubClient client = new BulkStubClient(threadPool, failure);
        IndexUsageRecordStore store = readyStore(client);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(1)));
        assertThat(e, hasStatus(RestStatus.TOO_MANY_REQUESTS));
        assertThat(e.getCause(), sameInstance(failure));
    }

    /** A permanent item failure (mapping, security) is a store bug: dropped and counted into one WARN per batch, and still success. */
    public void testAPermanentItemFailureIsDroppedWithOneWarnPerBatch() {
        BulkStubClient client = new BulkStubClient(
            threadPool,
            bulk -> response(
                failed(0, "wf-0", new DocumentParsingException(XContentLocation.UNKNOWN, "failed to parse field [quantity]")),
                stored(1, "wf-1"),
                failed(2, "wf-2", new DocumentParsingException(XContentLocation.UNKNOWN, "failed to parse field [quantity]")),
                failed(3, "ab-3", new ElasticsearchStatusException("unauthorized", RestStatus.FORBIDDEN))
            )
        );
        IndexUsageRecordStore store = readyStore(client);
        List<StoreUsageAction.UsageRecord> records = List.of(
            new StoreUsageAction.UsageRecord("wf-0", Instant.now(), "workflows", null, 1),
            new StoreUsageAction.UsageRecord("wf-1", Instant.now(), "workflows", null, 1),
            new StoreUsageAction.UsageRecord("wf-2", Instant.now(), "workflows", "managed", 1),
            new StoreUsageAction.UsageRecord("ab-3", Instant.now(), "agent_builder", null, 1)
        );
        try (MockLog mockLog = MockLog.capture(IndexUsageRecordStore.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "one WARN per batch with the count per usage type and reason",
                    IndexUsageRecordStore.class.getCanonicalName(),
                    Level.WARN,
                    "dropped [3] of [4] usage records that the usage store rejected: "
                        + "{agent_builder={ElasticsearchStatusException=1}, workflows={DocumentParsingException=2}}; "
                        + "first failure: [*failed to parse field [quantity]*]"
                )
            );
            write(store, records);
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** A retryable failure still fails a batch that also had drops; the resend logs the dropped records again. */
    public void testARetryableFailureWinsOverADrop() {
        BulkStubClient client = new BulkStubClient(
            threadPool,
            bulk -> response(
                failed(0, "id-0", new DocumentParsingException(XContentLocation.UNKNOWN, "failed to parse")),
                failed(1, "id-1", new EsRejectedExecutionException("write queue is full"))
            )
        );
        IndexUsageRecordStore store = readyStore(client);
        try (MockLog mockLog = MockLog.capture(IndexUsageRecordStore.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the drop is logged even though the batch fails",
                    IndexUsageRecordStore.class.getCanonicalName(),
                    Level.WARN,
                    "dropped [1] of [2] usage records*"
                )
            );
            ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> write(store, records(2)));
            assertThat(e, hasStatus(RestStatus.TOO_MANY_REQUESTS));
            mockLog.assertAllExpectationsMatched();
        }
    }

    /**
     * The totals search has size 0, no partial results, and terms→terms→sum/min; a range filter only when since/until is set,
     * with since inclusive and until exclusive at UTC midnight. Sub-types are not aggregated (OPMS-8).
     */
    public void testTotalsSearchRequest() {
        assertThat(IndexUsageRecordStore.totalsSearch(null, null), aTotalsSearch(null, null));
        LocalDate since = LocalDate.of(2027, 1, 1);
        LocalDate until = LocalDate.of(2027, 1, 2);
        assertThat(IndexUsageRecordStore.totalsSearch(since, until), aTotalsSearch(since, until));
        assertThat(IndexUsageRecordStore.totalsSearch(since, null), aTotalsSearch(since, null));
        assertThat(IndexUsageRecordStore.totalsSearch(null, until), aTotalsSearch(null, until));
    }

    /** Two instance groups, including the own cluster UUID; totals and first usage per type. */
    public void testTotalsPerInstanceGroupAndType() {
        SearchStubClient client = new SearchStubClient(
            threadPool,
            request -> totalsResponse(
                instanceGroup(
                    CLUSTER_UUID,
                    usageType("workflows", 10, Instant.parse("2027-01-04T15:00:00Z")),
                    usageType("agent_builder", 3, Instant.parse("2027-01-05T08:00:00Z"))
                ),
                instanceGroup("restored-other-cluster", usageType("workflows", 7, Instant.parse("2026-06-01T12:00:00Z")))
            )
        );
        assertThat(
            read(readyStore(client), null, null),
            equalTo(
                Map.of(
                    CLUSTER_UUID,
                    Map.of("workflows", usage(10, "2027-01-04"), "agent_builder", usage(3, "2027-01-05")),
                    "restored-other-cluster",
                    Map.of("workflows", usage(7, "2026-06-01"))
                )
            )
        );
        assertThat(client.searchRequest, notNullValue());
    }

    /**
     * {@code first_usage} is the UTC day of the earliest timestamp: a record just before / after UTC midnight, including with
     * a non-UTC offset, and the earliest within {@code [since, until)}, not of all time.
     */
    public void testFirstUsageIsTheUtcDayOfTheEarliestTimestamp() {
        // 2027-01-01T00:30+02:00 is still 2026-12-31 in UTC; 2026-12-31T23:30-02:00 is already 2027-01-01 in UTC
        Instant justBeforeUtcMidnight = Instant.parse("2027-01-01T00:30:00+02:00");
        Instant justAfterUtcMidnight = Instant.parse("2026-12-31T23:30:00-02:00");
        assertThat(justBeforeUtcMidnight, hasUtcDay("2026-12-31"));
        assertThat(justAfterUtcMidnight, hasUtcDay("2027-01-01"));

        SearchStubClient client = new SearchStubClient(
            threadPool,
            request -> totalsResponse(
                instanceGroup(CLUSTER_UUID, usageType("before", 1, justBeforeUtcMidnight), usageType("after", 1, justAfterUtcMidnight))
            )
        );
        Map<String, Map<String, GetUsageTotalsAction.UsageTotal>> totals = read(readyStore(client), null, null);
        assertThat(totals.get(CLUSTER_UUID).get("before"), isUsage(1, "2026-12-31"));
        assertThat(totals.get(CLUSTER_UUID).get("after"), isUsage(1, "2027-01-01"));

        // with a range, first_usage is the earliest in range (the stub returns what the query would), not of all time
        LocalDate since = LocalDate.of(2027, 1, 1);
        LocalDate until = LocalDate.of(2027, 1, 2);
        SearchStubClient ranged = new SearchStubClient(threadPool, request -> {
            assertThat(request.source().query(), aUtcDayRange(since, until));
            return totalsResponse(instanceGroup(CLUSTER_UUID, usageType("workflows", 1, justAfterUtcMidnight)));
        });
        assertThat(read(readyStore(ranged), since, until).get(CLUSTER_UUID).get("workflows"), isUsage(1, "2027-01-01"));
    }

    public void testTooManyInstanceGroupsIsAnError() {
        SearchStubClient client = new SearchStubClient(
            threadPool,
            request -> totalsResponse(terms(IndexUsageRecordStore.INSTANCE_GROUPS_AGG, 1, List.of()))
        );
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> read(readyStore(client), null, null));
        assertThat(e, hasStatus(RestStatus.BAD_REQUEST));
        assertThat(
            e,
            hasMessage(
                "too many distinct instance groups; the usage store can report at most [10] " + "instance groups and [50] usage types"
            )
        );
    }

    public void testTooManyUsageTypesIsAnError() {
        SearchStubClient client = new SearchStubClient(
            threadPool,
            request -> totalsResponse(instanceGroup(CLUSTER_UUID, terms(IndexUsageRecordStore.USAGE_TYPES_AGG, 1, List.of())))
        );
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> read(readyStore(client), null, null));
        assertThat(e, hasStatus(RestStatus.BAD_REQUEST));
        assertThat(
            e,
            hasMessage("too many distinct usage types; the usage store can report at most [10] " + "instance groups and [50] usage types")
        );
    }

    public void testAnEmptyIndexIsNoUsage() {
        SearchStubClient client = new SearchStubClient(threadPool, request -> totalsResponse());
        assertThat(read(readyStore(client), null, null), anEmptyMap());
    }

    public void testAMissingIndexIsNoUsage() {
        SearchStubClient client = new SearchStubClient(threadPool, new IndexNotFoundException(StoreUsageAction.USAGE_INDEX));
        assertThat(read(readyStore(client), null, null), anEmptyMap());
    }

    /** A red index (or any other search failure) is 503: incomplete totals must not be returned. */
    public void testARedIndexIsServiceUnavailable() {
        ClusterBlockException cause = new ClusterBlockException(Set.of(IndexMetadata.INDEX_READ_ONLY_ALLOW_DELETE_BLOCK));
        SearchStubClient client = new SearchStubClient(threadPool, cause);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> read(readyStore(client), null, null));
        assertThat(e, hasStatus(RestStatus.SERVICE_UNAVAILABLE));
        assertThat(e.getCause(), sameInstance(cause));
    }

    /** Creates a store whose readiness gate is open: the listener only sees states published after it registers. */
    private IndexUsageRecordStore readyStore(NoOpClient client) {
        IndexUsageRecordStore store = new IndexUsageRecordStore(client, clusterService);
        publishClusterUuid(true);
        assertThat(store.ready(), is(true));
        return store;
    }

    private void publishClusterUuid(boolean committed) {
        ClusterState state = clusterService.state();
        ClusterServiceUtils.setState(
            clusterService,
            ClusterState.builder(state)
                .version(state.version() + 1)
                .metadata(Metadata.builder(state.metadata()).clusterUUID(CLUSTER_UUID).clusterUUIDCommitted(committed))
                .build()
        );
    }

    private static void write(IndexUsageRecordStore store, List<StoreUsageAction.UsageRecord> records) {
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        store.write(records, future);
        future.actionGet(SAFE_AWAIT_TIMEOUT);
    }

    private static Map<String, Map<String, GetUsageTotalsAction.UsageTotal>> read(
        IndexUsageRecordStore store,
        LocalDate since,
        LocalDate until
    ) {
        PlainActionFuture<Map<String, Map<String, GetUsageTotalsAction.UsageTotal>>> future = new PlainActionFuture<>();
        store.read(since, until, future);
        return future.actionGet(SAFE_AWAIT_TIMEOUT);
    }

    private static GetUsageTotalsAction.UsageTotal usage(long total, String firstUsage) {
        return new GetUsageTotalsAction.UsageTotal(total, LocalDate.parse(firstUsage));
    }

    private static Matcher<GetUsageTotalsAction.UsageTotal> isUsage(long total, String firstUsage) {
        return equalTo(usage(total, firstUsage));
    }

    private static Matcher<Instant> hasUtcDay(String day) {
        return transformedMatch("UTC day", instant -> instant.atZone(ZoneOffset.UTC).toLocalDate(), equalTo(LocalDate.parse(day)));
    }

    private static Matcher<ElasticsearchStatusException> hasStatus(RestStatus status) {
        return transformedMatch(ElasticsearchStatusException::status, equalTo(status));
    }

    private static Matcher<Throwable> hasMessage(String message) {
        return transformedMatch(Throwable::getMessage, equalTo(message));
    }

    /**
     * The store's totals search: {@code .metering-usage}, no hits, no partial results, optional half-open UTC-day range,
     * and {@code terms(instance_group_id) → terms(usage_type) → sum(quantity) + min(usage_timestamp)}.
     */
    private static Matcher<SearchRequest> aTotalsSearch(@Nullable LocalDate since, @Nullable LocalDate until) {
        Matcher<QueryBuilder> query = since == null && until == null ? nullValue(QueryBuilder.class) : aUtcDayRange(since, until);
        return allOf(
            transformedMatch(SearchRequest::indices, equalTo(new String[] { StoreUsageAction.USAGE_INDEX })),
            transformedMatch(SearchRequest::allowPartialSearchResults, equalTo(false)),
            transformedMatch("size", request -> request.source().size(), equalTo(0)),
            transformedMatch("timeout", request -> request.source().timeout(), equalTo(IndexUsageRecordStore.READ_TIMEOUT)),
            transformedMatch("query", request -> request.source().query(), query),
            transformedMatch(
                "aggregations",
                request -> request.source().aggregations().getAggregatorFactories(),
                contains(aInstanceGroupsAgg())
            )
        );
    }

    private static Matcher<AggregationBuilder> aInstanceGroupsAgg() {
        return allOf(
            aTermsAgg(UsageStoreIndex.INSTANCE_GROUP_ID_FIELD, IndexUsageRecordStore.MAX_INSTANCE_GROUPS),
            transformedMatch(AggregationBuilder::getSubAggregations, contains(aUsageTypesAgg()))
        );
    }

    private static Matcher<AggregationBuilder> aUsageTypesAgg() {
        return allOf(
            aTermsAgg(UsageStoreIndex.USAGE_TYPE_FIELD, IndexUsageRecordStore.MAX_USAGE_TYPES),
            transformedMatch(
                AggregationBuilder::getSubAggregations,
                allOf(
                    contains(instanceOf(SumAggregationBuilder.class), instanceOf(MinAggregationBuilder.class)),
                    transformedItemsMatch(
                        AggregationBuilder::getName,
                        contains(IndexUsageRecordStore.TOTAL_AGG, IndexUsageRecordStore.FIRST_USAGE_AGG)
                    )
                )
            )
        );
    }

    /** Half-open UTC-day range {@code [since, until)} on {@code usage_timestamp}. */
    private static Matcher<QueryBuilder> aUtcDayRange(@Nullable LocalDate since, @Nullable LocalDate until) {
        List<Matcher<? super QueryBuilder>> matchers = new ArrayList<>();
        matchers.add(instanceOf(RangeQueryBuilder.class));
        matchers.add(transformedMatch(query -> ((RangeQueryBuilder) query).fieldName(), equalTo(UsageStoreIndex.USAGE_TIMESTAMP_FIELD)));
        matchers.add(
            transformedMatch("from", query -> ((RangeQueryBuilder) query).from(), since == null ? nullValue() : equalTo(utcMillis(since)))
        );
        if (since != null) {
            matchers.add(transformedMatch(query -> ((RangeQueryBuilder) query).includeLower(), is(true)));
        }
        matchers.add(
            transformedMatch("to", query -> ((RangeQueryBuilder) query).to(), until == null ? nullValue() : equalTo(utcMillis(until)))
        );
        if (until != null) {
            matchers.add(transformedMatch(query -> ((RangeQueryBuilder) query).includeUpper(), is(false)));
        }
        return allOf(matchers);
    }

    private static Matcher<AggregationBuilder> aTermsAgg(String field, int size) {
        return allOf(
            instanceOf(TermsAggregationBuilder.class),
            transformedMatch(aggregation -> ((TermsAggregationBuilder) aggregation).field(), equalTo(field)),
            transformedMatch(aggregation -> ((TermsAggregationBuilder) aggregation).size(), equalTo(size))
        );
    }

    private static long utcMillis(LocalDate day) {
        return day.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
    }

    private static SearchResponse totalsResponse(StringTerms.Bucket... instanceGroups) {
        return totalsResponse(terms(IndexUsageRecordStore.INSTANCE_GROUPS_AGG, 0, List.of(instanceGroups)));
    }

    private static SearchResponse totalsResponse(StringTerms instanceGroups) {
        return SearchResponseUtils.response(SearchHits.EMPTY_WITH_TOTAL_HITS)
            .aggregations(InternalAggregations.from(instanceGroups))
            .build();
    }

    private static StringTerms.Bucket instanceGroup(String id, StringTerms.Bucket... usageTypes) {
        return instanceGroup(id, terms(IndexUsageRecordStore.USAGE_TYPES_AGG, 0, List.of(usageTypes)));
    }

    private static StringTerms.Bucket instanceGroup(String id, StringTerms usageTypes) {
        return bucket(id, InternalAggregations.from(usageTypes));
    }

    private static StringTerms.Bucket usageType(String type, long total, Instant firstUsage) {
        return bucket(
            type,
            InternalAggregations.from(
                List.of(
                    new Sum(IndexUsageRecordStore.TOTAL_AGG, total, DocValueFormat.RAW, null),
                    new Min(IndexUsageRecordStore.FIRST_USAGE_AGG, firstUsage.toEpochMilli(), DocValueFormat.RAW, null)
                )
            )
        );
    }

    private static StringTerms.Bucket bucket(String key, InternalAggregations aggregations) {
        return new StringTerms.Bucket(new BytesRef(key), 1, aggregations, false, 0, DocValueFormat.RAW);
    }

    private static StringTerms terms(String name, long otherDocCount, List<StringTerms.Bucket> buckets) {
        return new StringTerms(
            name,
            BucketOrder.key(true),
            BucketOrder.count(false),
            buckets.isEmpty() ? 1 : buckets.size(),
            1,
            null,
            DocValueFormat.RAW,
            buckets.isEmpty() ? 1 : buckets.size(),
            false,
            otherDocCount,
            buckets,
            0L
        );
    }

    private static List<StoreUsageAction.UsageRecord> records(int count) {
        return IntStream.range(0, count)
            .mapToObj(i -> new StoreUsageAction.UsageRecord("id-" + i, Instant.now(), "workflows", null, i))
            .toList();
    }

    private static BulkResponse allStored(BulkRequest bulk) {
        BulkItemResponse[] items = new BulkItemResponse[bulk.numberOfActions()];
        for (int i = 0; i < items.length; i++) {
            items[i] = stored(i, bulk.requests().get(i).id());
        }
        return new BulkResponse(items, 1);
    }

    private static BulkResponse response(BulkItemResponse... items) {
        return new BulkResponse(items, 1);
    }

    private static BulkItemResponse stored(int slot, String id) {
        return BulkItemResponse.success(slot, DocWriteRequest.OpType.CREATE, new IndexResponse(shardId(), id, 1, 1, 1, true));
    }

    private static BulkItemResponse failed(int slot, String id, Exception cause) {
        return BulkItemResponse.failure(
            slot,
            DocWriteRequest.OpType.CREATE,
            new BulkItemResponse.Failure(StoreUsageAction.USAGE_INDEX, id, cause)
        );
    }

    private static ShardId shardId() {
        return new ShardId(StoreUsageAction.USAGE_INDEX, "_na_", 0);
    }

    /**
     * Captures the store's bulk request and answers it with a canned response or failure. A stub as a real node or a mocked
     * {@code TransportBulkAction} would obscure what is under test: the store's request building and outcome mapping.
     */
    private static class BulkStubClient extends NoOpClient {
        private final Function<BulkRequest, BulkResponse> responder;
        private final Exception failure;
        private BulkRequest bulkRequest;

        BulkStubClient(ThreadPool threadPool, Function<BulkRequest, BulkResponse> responder) {
            super(threadPool);
            this.responder = responder;
            this.failure = null;
        }

        BulkStubClient(ThreadPool threadPool, Exception failure) {
            super(threadPool);
            this.responder = null;
            this.failure = failure;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            assertThat("the store writes with the metering origin", currentOrigin(), equalTo(StoreUsageAction.METERING_ORIGIN));
            assertThat(request, instanceOf(BulkRequest.class));
            bulkRequest = (BulkRequest) request;
            if (failure != null) {
                listener.onFailure(failure);
            } else {
                listener.onResponse((Response) responder.apply(bulkRequest));
            }
        }

        private String currentOrigin() {
            return threadPool().getThreadContext().getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME);
        }
    }

    /**
     * Captures the store's search request and answers it with a canned response or failure. Same rationale as
     * {@link BulkStubClient}: the store's request building and response mapping are under test, not search itself.
     */
    private static class SearchStubClient extends NoOpClient {
        private final Function<SearchRequest, SearchResponse> responder;
        private final Exception failure;
        private SearchRequest searchRequest;

        SearchStubClient(ThreadPool threadPool, Function<SearchRequest, SearchResponse> responder) {
            super(threadPool);
            this.responder = responder;
            this.failure = null;
        }

        SearchStubClient(ThreadPool threadPool, Exception failure) {
            super(threadPool);
            this.responder = null;
            this.failure = failure;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            assertThat("the store reads with the metering origin", currentOrigin(), equalTo(StoreUsageAction.METERING_ORIGIN));
            assertThat(request, instanceOf(SearchRequest.class));
            searchRequest = (SearchRequest) request;
            if (failure != null) {
                listener.onFailure(failure);
            } else {
                // as TransportSearchAction (respondAndRelease): notify then release, so the store must not decRef
                SearchResponse response = responder.apply(searchRequest);
                try {
                    listener.onResponse((Response) response);
                } finally {
                    response.decRef();
                }
            }
        }

        private String currentOrigin() {
            return threadPool().getThreadContext().getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME);
        }
    }
}
