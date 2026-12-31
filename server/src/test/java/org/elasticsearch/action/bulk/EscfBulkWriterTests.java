/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.escf.EscfRowBuffer;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.BytesRefRecycler;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.action.bulk.EscfBulkWriter.ResponseHandler.FAIL_ON_FAILED_ITEM;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;

public class EscfBulkWriterTests extends ESTestCase {
    private static final String INDEX = "dst";
    private static final ShardId SHARD = new ShardId(INDEX, "uuid", 0);
    private static final long UNBOUNDED = ByteSizeValue.ofGb(100).getBytes();
    private static final long MAX_TARGET = EscfBulkWriter.Policy.MAX_TARGET_BULK_BYTES;
    private static final long ONE_MB = ByteSizeValue.ofMb(1).getBytes();
    private static final String USER = "user";

    private DeterministicTaskQueue taskQueue;
    private ThreadPool threadPool;
    private Recycler<BytesRef> recycler;
    private CapturingClient client;
    private CircuitBreaker breaker;
    private final List<CircuitBreaker> breakers = new ArrayList<>();
    private final List<IndexingPressure> pressures = new ArrayList<>();
    private final AtomicInteger capacitySignals = new AtomicInteger();

    @Before
    public void setUpClient() {
        taskQueue = new DeterministicTaskQueue();
        threadPool = taskQueue.getThreadPool();
        // a test that leaves a page unreleased fails
        recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        client = new CapturingClient(threadPool);
        breaker = breaker(ByteSizeValue.ofMb(100));
    }

    @After
    public void checkEverythingIsReleased() {
        while (client.listeners.isEmpty() == false) {
            client.fail(new IllegalStateException("test cleanup"));
        }
        taskQueue.runAllRunnableTasks();
        for (CircuitBreaker b : breakers) {
            assertThat(b.getUsed(), equalTo(0L));
        }
        for (IndexingPressure pressure : pressures) {
            assertThat(pressure.stats().getCurrentCoordinatingBytes(), equalTo(0L));
            assertThat(pressure.stats().getCurrentCoordinatingOps(), equalTo(0L));
        }
    }

    /**
     * Holds the bulks until the test answers them, and records the thread context they are sent under. Like a bulk action that
     * rejects a bulk before taking its batches, it leaves releasing them to the writer.
     */
    private static class CapturingClient extends NoOpClient {
        final List<BulkRequest> bulks = Collections.synchronizedList(new ArrayList<>());
        final List<String> users = Collections.synchronizedList(new ArrayList<>());
        final List<ActionListener<BulkResponse>> listeners = Collections.synchronizedList(new ArrayList<>());

        CapturingClient(ThreadPool threadPool) {
            super(threadPool);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            assertThat(action, equalTo(TransportBulkAction.TYPE));
            bulks.add((BulkRequest) request);
            users.add(threadPool().getThreadContext().getHeader(USER));
            listeners.add((ActionListener<BulkResponse>) listener);
        }

        /** Acknowledges the oldest bulk, failing the item at {@code failedItem} unless it is negative. */
        void answer(int failedItem) {
            BulkRequest bulk = bulks.removeFirst();
            users.removeFirst();
            listeners.removeFirst().onResponse(response(bulk, failedItem));
        }

        void answer() {
            answer(-1);
        }

        /** Acknowledges the oldest bulk, rejecting the items at {@code rejected} with 429. */
        void answerRejecting(Set<Integer> rejected) {
            BulkRequest bulk = bulks.removeFirst();
            users.removeFirst();
            BulkItemResponse[] items = new BulkItemResponse[bulk.numberOfActions()];
            for (int i = 0; i < items.length; i++) {
                DocWriteRequest<?> item = bulk.requests().get(i);
                items[i] = rejected.contains(i)
                    ? BulkItemResponse.failure(
                        i,
                        item.opType(),
                        new BulkItemResponse.Failure(INDEX, item.id(), new EsRejectedExecutionException("overloaded"))
                    )
                    : BulkItemResponse.success(i, item.opType(), new IndexResponse(SHARD, item.id(), 0, 1, 1, true));
            }
            listeners.removeFirst().onResponse(new BulkResponse(items, 1));
        }

        void fail(Exception e) {
            bulks.removeFirst();
            users.removeFirst();
            listeners.removeFirst().onFailure(e);
        }
    }

    private static BulkResponse response(BulkRequest bulk, int failedItem) {
        BulkItemResponse[] items = new BulkItemResponse[bulk.numberOfActions()];
        for (int i = 0; i < items.length; i++) {
            DocWriteRequest<?> item = bulk.requests().get(i);
            items[i] = i == failedItem
                ? BulkItemResponse.failure(
                    i,
                    item.opType(),
                    new BulkItemResponse.Failure(INDEX, item.id(), new IllegalArgumentException("boom"))
                )
                : BulkItemResponse.success(i, item.opType(), new IndexResponse(SHARD, item.id(), 0, 1, 1, true));
        }
        return new BulkResponse(items, 1);
    }

    private CircuitBreaker breaker(ByteSizeValue limit) {
        CircuitBreaker b = newLimitedBreaker(limit);
        breakers.add(b);
        return b;
    }

    private EscfBulkService service(long coordinatingLimit) {
        return service(threadPool.generic(), coordinatingLimit);
    }

    private EscfBulkService service(Executor executor, long coordinatingLimit) {
        IndexingPressure pressure = new IndexingPressure(
            Settings.builder().put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), coordinatingLimit + "b").build()
        );
        pressures.add(pressure);
        return new EscfBulkService(pressure, executor, recycler);
    }

    private static long coordinatingBytes(EscfBulkService service) {
        return service.indexingPressure().stats().getCurrentCoordinatingBytes();
    }

    private EscfBulkWriter writer(EscfBulkService service, EscfBulkWriter.Policy policy) {
        return service.newWriter(client, breaker, INDEX, true, policy, FAIL_ON_FAILED_ITEM, capacitySignals::incrementAndGet);
    }

    private EscfBulkWriter writer(EscfBulkWriter.Policy policy) {
        return writer(service(UNBOUNDED), policy);
    }

    /** Answers the oldest bulk and runs what the writers do next. */
    private void answer() {
        client.answer();
        taskQueue.runAllRunnableTasks();
    }

    /** The result of {@code done}, which must have completed. */
    private static <T> T completed(PlainActionFuture<T> done) {
        assertTrue("not completed", done.isDone());
        return done.actionGet();
    }

    /** {@code count} rows, each holding its position from {@code first}. */
    static EscfBulkWriter.Rows page(int first, int count) {
        return page(first, count, false);
    }

    static EscfBulkWriter.Rows page(int first, int count, boolean refresh) {
        return new EscfBulkWriter.Rows() {
            @Override
            public boolean refresh() {
                return refresh;
            }

            @Override
            public int count() {
                return count;
            }

            @Override
            public void append(EscfBulkWriter.Batch batch) {
                EscfBatchBuilder builder = batch.byRow();
                for (int i = 0; i < count; i++) {
                    EscfRowBuffer row = builder.beginRow();
                    row.longField("value", first + i);
                    row.finishRow();
                    builder.commit(0);
                }
            }

            @Override
            public IndexRequest request(int row) {
                return new IndexRequest(INDEX).id("id-" + (first + row)).opType(DocWriteRequest.OpType.CREATE);
            }
        };
    }

    /** The rows of {@code rows}, but the request of row {@code row} has no {@code _id}. */
    static EscfBulkWriter.Rows withoutIdAt(EscfBulkWriter.Rows rows, int row) {
        return new EscfBulkWriter.Rows() {
            @Override
            public int count() {
                return rows.count();
            }

            @Override
            public void append(EscfBulkWriter.Batch batch) throws IOException {
                rows.append(batch);
            }

            @Override
            public IndexRequest request(int i) {
                return i == row ? new IndexRequest(INDEX).opType(DocWriteRequest.OpType.CREATE) : rows.request(i);
            }
        };
    }

    /** One row holding an array of two values, under the same field as {@link #page}. */
    static EscfBulkWriter.Rows arrayRow(int id) {
        return new EscfBulkWriter.Rows() {
            @Override
            public int count() {
                return 1;
            }

            @Override
            public void append(EscfBulkWriter.Batch batch) {
                EscfBatchBuilder builder = batch.byRow();
                long[] values = new long[] { id, id + 1 };
                byte[] packed = SourceBatchEncodeHelper.packFixedArray(SourceValueType.LONG, values, new Object[2], 2);
                EscfRowBuffer row = builder.beginRow();
                row.arrayField("value", SourceValueType.FIXED_ARRAY, packed);
                row.finishRow();
                builder.commit(0);
            }

            @Override
            public IndexRequest request(int row) {
                return new IndexRequest(INDEX).id("id-" + id).opType(DocWriteRequest.OpType.CREATE);
            }
        };
    }

    private static List<String> ids(BulkRequest bulk) {
        return bulk.requests().stream().map(DocWriteRequest::id).toList();
    }

    public void testPolicy() {
        expectThrows(IllegalArgumentException.class, () -> new EscfBulkWriter.Policy(0, ONE_MB));
        expectThrows(IllegalArgumentException.class, () -> new EscfBulkWriter.Policy(1, 0));
        expectThrows(IllegalArgumentException.class, () -> new EscfBulkWriter.Policy(1, MAX_TARGET + 1));
    }

    public void testBatchIsWrittenByRowOrByColumn() {
        try (EscfBulkWriter.Batch batch = new EscfBulkWriter.Batch(recycler)) {
            batch.byColumn().column("value").addLong(1L);
            batch.byColumn().commitRows(1);
            IllegalStateException e = expectThrows(IllegalStateException.class, batch::byRow);
            assertThat(e.getMessage(), equalTo("rows written by row to a batch written by column"));
            try (EscfBatch built = batch.build()) {
                assertThat(built.docCount(), equalTo(1));
            }
        }
        try (EscfBulkWriter.Batch batch = new EscfBulkWriter.Batch(recycler)) {
            batch.byRow();
            IllegalStateException e = expectThrows(IllegalStateException.class, batch::byColumn);
            assertThat(e.getMessage(), equalTo("rows written by column to a batch written by row"));
        }
    }

    public void testDefaultPolicyFollowsIndexingPressure() {
        // the target is an even share of the budget for the bulks in flight and as many open batches
        assertThat(defaultPolicy(ONE_MB * 20, ONE_MB * 1024, 8), equalTo(new EscfBulkWriter.Policy(8, ONE_MB * 20 / 16, ONE_MB * 20)));
        assertThat(defaultPolicy(ONE_MB, ONE_MB * 1024, 8), equalTo(new EscfBulkWriter.Policy(8, ONE_MB / 16, ONE_MB)));
        assertThat(
            defaultPolicy(ONE_MB * 2048, ONE_MB * 8192, 48),
            equalTo(new EscfBulkWriter.Policy(48, ONE_MB * 2048 / 96, ONE_MB * 2048))
        );
        // half the coordinating limit when it is below the watermark
        assertThat(defaultPolicy(ONE_MB * 64, ONE_MB * 8, 8), equalTo(new EscfBulkWriter.Policy(8, ONE_MB / 4, ONE_MB * 4)));
        assertThat(defaultPolicy(ONE_MB * 2048, ONE_MB * 8192, 0), equalTo(new EscfBulkWriter.Policy(1, MAX_TARGET, ONE_MB * 2048)));
        // batches stay within what a writer may build
        assertThat(defaultPolicy(ONE_MB * 2048, ONE_MB * 8192, 8), equalTo(new EscfBulkWriter.Policy(8, MAX_TARGET, ONE_MB * 2048)));
    }

    public void testDefaultPolicyTargetsAnEvenShareOfTheBudget() {
        long lowWatermark = between(1, 4096) * ONE_MB / between(1, 64);
        int slots = between(1, 64);
        EscfBulkWriter.Policy policy = defaultPolicy(lowWatermark, lowWatermark * between(2, 8), slots);
        assertThat(policy.maxNodeBytes(), equalTo(lowWatermark));
        assertThat(policy.maxBulksInFlight(), equalTo(slots));
        assertThat(policy.targetBulkBytes() * 2 * slots, lessThanOrEqualTo(lowWatermark));
        // the largest share, unless the cap is lower
        assertTrue(policy.targetBulkBytes() == MAX_TARGET || (policy.targetBulkBytes() + 1) * 2 * slots > lowWatermark);
    }

    private static EscfBulkWriter.Policy defaultPolicy(long lowWatermark, long coordinatingLimit, int maxBulksInFlight) {
        IndexingPressure pressure = new IndexingPressure(
            Settings.builder()
                .put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), lowWatermark + "b")
                .put(IndexingPressure.MAX_COORDINATING_BYTES.getKey(), coordinatingLimit + "b")
                .build()
        );
        return new EscfBulkService(pressure, Runnable::run, BytesRefRecycler.NON_RECYCLING_INSTANCE, maxBulksInFlight).defaultPolicy();
    }

    public void testPolicyAlignedToPages() {
        int slots = between(1, 16);
        long maxNodeBytes = between(1, 1_000_000_000);
        long target = between(1, (int) ONE_MB * 64);
        long pageBytes = between(1, (int) ONE_MB * 4);
        EscfBulkWriter.Policy aligned = new EscfBulkWriter.Policy(slots, target, maxNodeBytes).alignedToPages(pageBytes);
        long pages = aligned.targetBulkBytes() / pageBytes;
        assertThat(aligned.targetBulkBytes() % pageBytes, equalTo(0L));
        assertThat(pages, greaterThanOrEqualTo(1L));
        assertThat(pages, lessThanOrEqualTo((long) EscfBulkWriter.Policy.TARGET_BULK_PAGES));
        assertThat(aligned.targetBulkBytes(), lessThanOrEqualTo(MAX_TARGET));
        // never above the target, unless that is below one page
        if (target >= pageBytes) {
            assertThat(aligned.targetBulkBytes(), lessThanOrEqualTo(target));
        }
        // the page count, when the target has room for it
        if (target >= EscfBulkWriter.Policy.TARGET_BULK_PAGES * pageBytes) {
            assertThat(pages, equalTo((long) EscfBulkWriter.Policy.TARGET_BULK_PAGES));
        }
        assertThat(aligned.maxBulksInFlight(), equalTo(slots));
        assertThat(aligned.maxNodeBytes(), equalTo(maxNodeBytes));
        assertThat(aligned.alignedToPages(pageBytes), equalTo(aligned));
    }

    public void testWriterBatchesFitTheBudgetWhenItAllowsOnePagePerSlot() {
        long pageBytes = between(1, 4096) * 1024L;
        int slots = between(1, 32);
        long lowWatermark = between(1, 4096) * ONE_MB / between(1, 16);
        EscfBulkWriter.Policy policy = defaultPolicy(lowWatermark, lowWatermark * between(2, 8), slots).alignedToPages(pageBytes);
        assertThat(policy.targetBulkBytes() % pageBytes, equalTo(0L));
        if (lowWatermark / (2L * slots) >= pageBytes) {
            // the bulks in flight, and at most as many producers with an open batch
            int producers = between(0, policy.maxBulksInFlight());
            assertThat((policy.maxBulksInFlight() + producers) * policy.targetBulkBytes(), lessThanOrEqualTo(lowWatermark));
        }
    }

    public void testPolicyAlignedToPagesKeepsTheCap() {
        long pageBytes = MAX_TARGET + between(1, 1000);
        assertThat(new EscfBulkWriter.Policy(1, MAX_TARGET).alignedToPages(pageBytes).targetBulkBytes(), equalTo(MAX_TARGET));
        expectThrows(IllegalArgumentException.class, () -> new EscfBulkWriter.Policy(1, MAX_TARGET).alignedToPages(0));
    }

    public void testOwnBytesDoNotCountTowardsTheNodeLimit() {
        long oneRow;
        EscfBulkService measure = service(UNBOUNDED);
        try (EscfBulkWriter.Producer producer = writer(measure, new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1), false);
            oneRow = coordinatingBytes(measure);
        }
        answer();
        EscfBulkService service = service(UNBOUNDED);
        // a limit below one row: only the bytes of others could hold the producers
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(8, 1, oneRow / 2));
        List<EscfBulkWriter.Producer> producers = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            producers.add(writer.newProducer());
            assertTrue(producers.get(i).hasCapacity());
            producers.get(i).add(page(i, 1), false);
        }
        // every row went out in its own bulk, whatever the writer itself holds
        assertThat(client.bulks, hasSize(8));
        assertThat(coordinatingBytes(service), equalTo(8 * oneRow));
        for (EscfBulkWriter.Producer producer : producers) {
            assertTrue(producer.hasCapacity());
        }
        for (int i = 0; i < 8; i++) {
            answer();
        }
        Releasables.close(producers);
    }

    public void testNodeUsageLeavesOneBulkInFlight() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(8, MAX_TARGET, ONE_MB));
        // primary and replica bulks of the node take the writer's share together, neither alone
        IndexingPressure pressure = service.indexingPressure();
        Releasable primary = pressure.validateAndMarkPrimaryOperationStarted(1, ONE_MB / 2, 0, true, false);
        Releasable replica = pressure.markReplicaOperationStarted(1, ONE_MB / 2, true);
        EscfBulkWriter.Producer first = writer.newProducer();
        EscfBulkWriter.Producer second = writer.newProducer();
        // both pass while the writer is idle, but only one bulk goes
        assertTrue(first.hasCapacity());
        assertTrue(second.hasCapacity());
        first.add(page(0, 1), false);
        second.add(page(1, 1), false);
        assertThat(client.bulks, hasSize(1));
        assertFalse(first.hasCapacity());
        answer();
        assertThat(client.bulks, hasSize(1));
        answer();
        assertTrue(first.hasCapacity());
        Releasables.close(first, second, primary, replica);
    }

    /** Every row goes out in its own bulk, so that the bulks in flight are the writer's demand. */
    private static EscfBulkWriter.Policy bulkPerPage(int maxBulksInFlight) {
        return new EscfBulkWriter.Policy(maxBulksInFlight, 1);
    }

    private List<String> sentIds() {
        return client.bulks.stream().flatMap(bulk -> ids(bulk).stream()).toList();
    }

    public void testOneDemandingWriterGetsTheFullCap() {
        int slots = between(1, 8);
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, bulkPerPage(slots));
        // writers that have nothing to send do not share
        EscfBulkWriter idle = writer(service, bulkPerPage(slots));
        assertThat(service.demandingWriters(), equalTo(0));
        try (EscfBulkWriter.Producer producer = writer.newProducer(); EscfBulkWriter.Producer idleProducer = idle.newProducer()) {
            for (int i = 0; i < slots + 2; i++) {
                producer.add(page(i, 1), false);
            }
            assertThat(service.demandingWriters(), equalTo(1));
            assertThat(writer.allowedBulksInFlight(), equalTo(slots));
            assertThat(idle.allowedBulksInFlight(), equalTo(slots));
            assertThat(client.bulks, hasSize(slots));
        }
        while (client.bulks.isEmpty() == false) {
            answer();
        }
        assertThat(service.demandingWriters(), equalTo(0));
    }

    public void testASecondDemandingWriterLowersTheShareButNotTheBulksInFlight() {
        int half = between(2, 4);
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter first = writer(service, bulkPerPage(2 * half));
        EscfBulkWriter second = writer(service, bulkPerPage(2 * half));
        try (EscfBulkWriter.Producer firstProducer = first.newProducer(); EscfBulkWriter.Producer secondProducer = second.newProducer()) {
            for (int i = 0; i < 2 * half; i++) {
                firstProducer.add(page(i, 1), false);
            }
            assertThat(client.bulks, hasSize(2 * half));
            // the second takes a share while it has a bulk in flight
            secondProducer.add(page(200, 1), false);
            assertThat(service.demandingWriters(), equalTo(2));
            assertThat(first.allowedBulksInFlight(), equalTo(half));
            assertThat(second.allowedBulksInFlight(), equalTo(half));
            // the bulks of the first stay in flight, and it sends no more
            firstProducer.add(page(100, 1), false);
            assertThat(client.bulks, hasSize(2 * half + 1));
            assertFalse(sentIds().contains("id-100"));
            // the second gets the slots instead
            secondProducer.add(page(201, 1), false);
            assertThat(sentIds().getLast(), equalTo("id-201"));
            // the first sends again once its bulks in flight are below its share
            for (int i = 0; i < half; i++) {
                answer();
            }
            assertFalse(sentIds().contains("id-100"));
            answer();
            assertTrue(sentIds().contains("id-100"));
            // the second leaves, so the first has all the slots
            while (sentIds().contains("id-200") || sentIds().contains("id-201")) {
                answer();
            }
            assertThat(service.demandingWriters(), equalTo(1));
            assertThat(first.allowedBulksInFlight(), equalTo(2 * half));
        }
        while (client.bulks.isEmpty() == false) {
            answer();
        }
        assertThat(service.demandingWriters(), equalTo(0));
    }

    public void testAWriterThatStopsDemandingGivesItsShareBack() {
        int slots = between(2, 8);
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter first = writer(service, bulkPerPage(slots));
        EscfBulkWriter second = writer(service, bulkPerPage(slots));
        try (EscfBulkWriter.Producer firstProducer = first.newProducer(); EscfBulkWriter.Producer secondProducer = second.newProducer()) {
            for (int i = 0; i < slots + 1; i++) {
                firstProducer.add(page(i, 1), false);
            }
            secondProducer.add(page(200, 1), false);
            assertThat(first.allowedBulksInFlight(), equalTo(Math.ceilDiv(slots, 2)));
            // the bulk of the second is the one after the bulks of the first
            BulkRequest bulk = client.bulks.get(slots);
            assertThat(ids(bulk), equalTo(List.of("id-200")));
            client.bulks.remove(slots);
            ActionListener<BulkResponse> listener = client.listeners.remove(slots);
            switch (between(0, 2)) {
                case 0 -> listener.onResponse(response(bulk, -1));
                case 1 -> listener.onResponse(response(bulk, 0));
                case 2 -> listener.onFailure(new IllegalStateException("boom"));
                default -> throw new AssertionError();
            }
            taskQueue.runAllRunnableTasks();
            assertThat(service.demandingWriters(), equalTo(1));
            assertThat(first.allowedBulksInFlight(), equalTo(slots));
            // the writer that was waiting for its share goes on, woken by the other
            assertThat(client.bulks, hasSize(slots));
        }
        while (client.bulks.isEmpty() == false) {
            answer();
        }
        assertThat(service.demandingWriters(), equalTo(0));
    }

    public void testEveryWriterMayAlwaysSendOneBulk() {
        EscfBulkService service = service(UNBOUNDED);
        // other bulks of the node hold more than the limit
        Releasable others = service.indexingPressure().markCoordinatingOperationStarted(1, ONE_MB, true);
        int writers = between(2, 20);
        List<EscfBulkWriter.Producer> producers = new ArrayList<>();
        for (int i = 0; i < writers; i++) {
            EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(between(1, 4), 1, 1));
            EscfBulkWriter.Producer producer = writer.newProducer();
            producers.add(producer);
            producer.add(page(i, 1), false);
            assertThat(client.bulks, hasSize(i + 1));
            assertThat(writer.allowedBulksInFlight(), greaterThanOrEqualTo(1));
        }
        Releasables.close(producers);
        while (client.bulks.isEmpty() == false) {
            answer();
        }
        others.close();
    }

    public void testTheNodeLimitLeavesOutTheBytesOfEveryWriter() {
        EscfBulkService service = service(UNBOUNDED);
        long othersBytes = between(1, 10_000);
        Releasable others = service.indexingPressure().markCoordinatingOperationStarted(1, othersBytes, true);
        long contextBytes;
        EscfBulkWriter first;
        EscfBulkWriter second;
        // the node's usage of others is the same as the context of two bulks and their own rows
        try (var ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(USER, "user");
            contextBytes = threadPool.getThreadContext().estimatedRequestContextBytes();
            EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(8, 1, othersBytes + 2 * contextBytes + 1);
            first = writer(service, policy);
            second = writer(service, policy);
        }
        try (EscfBulkWriter.Producer firstProducer = first.newProducer(); EscfBulkWriter.Producer secondProducer = second.newProducer()) {
            firstProducer.add(page(0, 1), false);
            secondProducer.add(page(1, 1), false);
            assertThat(service.writerBytes(), equalTo(breaker.getUsed()));
            assertThat(service.indexingPressure().currentUsageInBytes() - service.writerBytes(), equalTo(othersBytes + 2 * contextBytes));
            // below the limit, whatever the other writer holds
            assertTrue(firstProducer.hasCapacity());
            assertTrue(secondProducer.hasCapacity());
        }
        answer();
        answer();
        assertThat(service.writerBytes(), equalTo(0L));
        others.close();
    }

    public void testWritersThatJoinAndLeaveLeaveNoDemand() {
        EscfBulkService service = service(UNBOUNDED);
        int writerCount = between(2, 5);
        List<EscfBulkWriter> writers = new ArrayList<>();
        List<EscfBulkWriter.Producer> producers = new ArrayList<>();
        for (int i = 0; i < writerCount; i++) {
            EscfBulkWriter writer = writer(service, bulkPerPage(between(1, 6)));
            writers.add(writer);
            producers.add(writer.newProducer());
        }
        int page = 0;
        for (int step = between(20, 60); step > 0; step--) {
            switch (between(0, 4)) {
                case 0, 1 -> producers.get(between(0, writerCount - 1)).add(page(page++, 1), randomBoolean());
                case 2 -> {
                    if (client.bulks.isEmpty() == false) {
                        client.answer();
                    }
                }
                case 3 -> {
                    if (client.bulks.isEmpty() == false) {
                        client.fail(new IllegalStateException("boom"));
                    }
                }
                case 4 -> writers.get(between(0, writerCount - 1)).close();
                default -> throw new AssertionError();
            }
            taskQueue.runAllRunnableTasks();
            assertThat(service.demandingWriters(), lessThanOrEqualTo(writerCount));
        }
        Releasables.close(producers);
        Releasables.close(writers);
        while (client.bulks.isEmpty() == false) {
            client.answer();
            taskQueue.runAllRunnableTasks();
        }
        taskQueue.runAllRunnableTasks();
        assertThat(service.demandingWriters(), equalTo(0));
        assertThat(service.writerBytes(), equalTo(0L));
    }

    /** Records the item ids of each response the handler reads, and fails on a failed item. */
    private static final class RecordingHandler implements EscfBulkWriter.ResponseHandler {
        final List<List<String>> responses = new ArrayList<>();

        @Override
        public Exception onResponse(BulkResponse response) {
            responses.add(Arrays.stream(response.getItems()).map(BulkItemResponse::getId).toList());
            return FAIL_ON_FAILED_ITEM.onResponse(response);
        }
    }

    private EscfBulkWriter writer(EscfBulkService service, EscfBulkWriter.Policy policy, EscfBulkWriter.ResponseHandler handler) {
        return service.newWriter(client, breaker, INDEX, true, policy, handler, capacitySignals::incrementAndGet);
    }

    private EscfBulkWriter writer(EscfBulkWriter.Policy policy, EscfBulkWriter.ResponseHandler handler) {
        return service(UNBOUNDED).newWriter(client, breaker, INDEX, true, policy, handler, capacitySignals::incrementAndGet);
    }

    /** Only the rejected rows are sent again, and the handler reads each row once. */
    public void testRejectedItemsAreSentAgain() {
        RecordingHandler handler = new RecordingHandler();
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), handler);
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 4), false);
        }
        writer.finish(done);
        client.bulks.getFirst().takePreBuiltBatches().get(INDEX).close();
        client.answerRejecting(Set.of(1, 3));
        taskQueue.runAllRunnableTasks();
        assertThat("the retry waits", client.bulks, empty());
        assertThat(handler.responses, equalTo(List.of(List.of("id-0", "id-2"))));
        assertFalse(done.isDone());

        taskQueue.runAllTasks();
        BulkRequest retry = client.bulks.getFirst();
        assertThat(ids(retry), equalTo(List.of("id-1", "id-3")));
        for (int i = 0; i < 2; i++) {
            assertThat(((IndexRequest) retry.requests().get(i)).indexSource().rowIndex(), equalTo(i));
        }
        SourceBatch batch = retry.takePreBuiltBatches().get(INDEX);
        assertThat(batch.docCount(), equalTo(2));
        batch.close();
        answer();
        assertThat(handler.responses, equalTo(List.of(List.of("id-0", "id-2"), List.of("id-1", "id-3"))));
        assertNull(completed(done));
        assertNull(writer.failure());
    }

    /** A bulk that is all rejected is sent again whole. */
    public void testABulkThatIsAllRejectedIsSentAgainWhole() {
        RecordingHandler handler = new RecordingHandler();
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), handler);
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 3), false);
        }
        writer.finish(done);
        client.answerRejecting(Set.of(0, 1, 2));
        taskQueue.runAllTasks();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-0", "id-1", "id-2")));
        assertThat(handler.responses, empty());
        answer();
        assertThat(handler.responses, equalTo(List.of(List.of("id-0", "id-1", "id-2"))));
        assertNull(completed(done));
    }

    /** A bulk that waits for a retry keeps its slot. */
    public void testABulkThatWaitsToBeSentAgainKeepsItsSlot() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), new RecordingHandler());
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 2), false);
            client.answerRejecting(Set.of(0));
            taskQueue.runAllRunnableTasks();
            producer.add(page(2, 2), false);
            assertThat("a slot is held by the bulk that waits", client.bulks, empty());
            taskQueue.runAllTasks();
            assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-0")));
            answer();
            taskQueue.runAllRunnableTasks();
            assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-2", "id-3")));
            answer();
        }
    }

    /** The waits double up to the largest and are jittered, until the budget is used up and the rejection fails the writer. */
    public void testRowsThatStayRejectedFailTheWriterOnceTheBudgetIsUsed() {
        RecordingHandler handler = new RecordingHandler();
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), handler);
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
        }
        writer.finish(done);
        long firstRejectedAt = taskQueue.getCurrentTimeMillis();
        int retries = 0;
        while (true) {
            client.answerRejecting(Set.of(0));
            taskQueue.runAllRunnableTasks();
            if (done.isDone()) {
                break;
            }
            assertThat(client.bulks, empty());
            long before = taskQueue.getCurrentTimeMillis();
            taskQueue.advanceTime();
            long ceiling = Math.min(EscfBulkWriter.RETRY_MAX_DELAY_MILLIS, EscfBulkWriter.RETRY_INITIAL_DELAY_MILLIS << retries++);
            long waited = taskQueue.getCurrentTimeMillis() - before;
            assertThat(waited, greaterThanOrEqualTo(ceiling / 2));
            assertThat(waited, lessThanOrEqualTo(ceiling));
            taskQueue.runAllRunnableTasks();
            assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-0")));
        }
        assertThat(taskQueue.getCurrentTimeMillis() - firstRejectedAt, greaterThanOrEqualTo(EscfBulkWriter.RETRY_BUDGET_MILLIS));
        Exception failure = expectThrows(Exception.class, () -> done.actionGet());
        assertThat(ExceptionsHelper.unwrapCause(failure), instanceOf(EsRejectedExecutionException.class));
        assertThat(writer.failure(), instanceOf(EsRejectedExecutionException.class));
        assertThat(handler.responses.getLast(), equalTo(List.of("id-0")));
    }

    /** A bulk that fails as a whole with 429 is sent again whole. */
    public void testABulkRejectedAsAWholeIsSentAgain() {
        RecordingHandler handler = new RecordingHandler();
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), handler);
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 3), false);
        }
        writer.finish(done);
        client.fail(new EsRejectedExecutionException("write queue is full"));
        taskQueue.runAllRunnableTasks();
        assertThat(client.bulks, empty());
        assertFalse(done.isDone());
        taskQueue.runAllTasks();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-0", "id-1", "id-2")));
        answer();
        assertThat(handler.responses, equalTo(List.of(List.of("id-0", "id-1", "id-2"))));
        assertNull(completed(done));
    }

    /** The requests of the rows sent again are as they were before the first attempt, whatever routing set on them. */
    public void testRowsSentAgainStartFromWhatTheyWereBeforeTheFirstAttempt() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), new RecordingHandler());
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(withoutIdAt(page(0, 3), 1), false);
        }
        BulkRequest first = client.bulks.getFirst();
        for (DocWriteRequest<?> request : first.requests()) {
            IndexRequest item = (IndexRequest) request;
            if (item.id() == null) {
                item.autoGenerateTimeBasedId();
            }
            item.routing("hash").tsid(new BytesRef("tsid"));
        }
        client.answerRejecting(Set.of(0, 1));
        taskQueue.runAllTasks();
        BulkRequest retry = client.bulks.getFirst();
        assertThat(retry.numberOfActions(), equalTo(2));
        for (DocWriteRequest<?> request : retry.requests()) {
            IndexRequest item = (IndexRequest) request;
            assertNull(item.routing());
            assertNull(item.tsid());
            assertThat(item.getAutoGeneratedTimestamp(), equalTo(IndexRequest.UNSET_AUTO_GENERATED_TIMESTAMP));
        }
        assertThat(((IndexRequest) retry.requests().get(0)).id(), equalTo("id-0"));
        assertNull(((IndexRequest) retry.requests().get(1)).id());
    }

    /** A writer abandoned as the retry timer fires settles the bulk once. */
    public void testAbandoningWhileTheTimerFiresSettlesTheBulkOnce() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 2), false);
        }
        writer.finish(done);
        client.answerRejecting(Set.of(0));
        taskQueue.runAllRunnableTasks();
        taskQueue.advanceTime();
        // the timer fires and hands the retry to the executor
        taskQueue.runRandomTask();
        writer.close();
        taskQueue.runAllTasks();
        assertThat(client.bulks, empty());
        assertThat(coordinatingBytes(service), equalTo(0L));
        assertThat(breaker.getUsed(), equalTo(0L));
        expectThrows(IllegalStateException.class, () -> done.actionGet());
    }

    /** A stop drops the rows that wait for a retry and completes without a failure. */
    public void testStopDropsTheRowsThatWaitToBeSentAgain() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET), new RecordingHandler());
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 2), false);
        }
        writer.finish(done);
        client.answerRejecting(Set.of(0));
        taskQueue.runAllRunnableTasks();
        writer.stop();
        taskQueue.runAllRunnableTasks();
        assertThat(client.bulks, empty());
        assertThat(coordinatingBytes(service), equalTo(0L));
        assertNull(completed(done));
        assertNull(writer.failure());
    }

    /** Rows rejected after a stop are dropped and do not fail the writer. */
    public void testRowsRejectedAfterAStopAreDropped() {
        RecordingHandler handler = new RecordingHandler();
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), handler);
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 2), false);
        }
        writer.finish(done);
        writer.stop();
        client.answerRejecting(Set.of(0));
        taskQueue.runAllTasks();
        assertThat(client.bulks, empty());
        assertThat(handler.responses, equalTo(List.of(List.of("id-1"))));
        assertNull(completed(done));
        assertNull(writer.failure());
    }

    /** A bulk that stays rejected as a whole fails the writer with a message that says it was retried. */
    public void testABulkThatStaysRejectedAsAWholeFailsTheWriterOnceTheBudgetIsUsed() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), new RecordingHandler());
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
        }
        writer.finish(done);
        while (done.isDone() == false) {
            client.fail(new EsRejectedExecutionException("write queue is full"));
            taskQueue.runAllRunnableTasks();
            if (done.isDone() == false) {
                taskQueue.advanceTime();
                taskQueue.runAllRunnableTasks();
            }
        }
        ElasticsearchStatusException failure = expectThrows(ElasticsearchStatusException.class, () -> done.actionGet());
        assertThat(failure.status(), equalTo(RestStatus.TOO_MANY_REQUESTS));
        assertThat(failure.getMessage(), containsString("through the retries"));
        assertThat(failure.getCause(), instanceOf(EsRejectedExecutionException.class));
    }

    /** Only 429 is retried. */
    public void testOtherFailuresAreNotSentAgain() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET), new RecordingHandler());
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 2), false);
        }
        writer.finish(done);
        client.answer(1);
        taskQueue.runAllTasks();
        assertThat(client.bulks, empty());
        expectThrows(IllegalArgumentException.class, () -> done.actionGet());
    }

    /** Closing the writer while a bulk waits for a retry releases it at once. */
    public void testClosingWhileABulkWaitsReleasesIt() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 2), false);
        }
        writer.finish(done);
        client.answerRejecting(Set.of(0));
        taskQueue.runAllRunnableTasks();
        assertThat(coordinatingBytes(service), greaterThan(0L));
        writer.close();
        // right away, not once the wait is over
        taskQueue.runAllRunnableTasks();
        assertThat(client.bulks, empty());
        assertThat(coordinatingBytes(service), equalTo(0L));
        assertThat(breaker.getUsed(), equalTo(0L));
        expectThrows(IllegalStateException.class, () -> done.actionGet());
    }

    public void testRowsGoToTheBatchInOrder() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 3), false);
        }
        BulkRequest bulk = client.bulks.getFirst();
        assertThat(ids(bulk), equalTo(List.of("id-0", "id-1", "id-2")));
        for (int i = 0; i < 3; i++) {
            assertThat(((IndexRequest) bulk.requests().get(i)).indexSource().rowIndex(), equalTo(i));
        }
        SourceBatch batch = bulk.takePreBuiltBatches().get(INDEX);
        assertThat(batch, instanceOf(EscfBatch.class));
        assertThat(batch.docCount(), equalTo(3));
        batch.close();
    }

    /**
     * A field can hold an array in one row and a scalar in the next. The rows go out in one bulk, and what the writer charges
     * covers the batch that bulk holds until it is acknowledged.
     */
    public void testFieldChangingKindAcrossRows() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1), false);
            // while that bulk is in flight, the next rows share a batch
            producer.add(arrayRow(1), false);
            producer.add(page(2, 1), false);
        }
        answer();
        BulkRequest bulk = client.bulks.getFirst();
        assertThat(ids(bulk), equalTo(List.of("id-1", "id-2")));
        SourceBatch batch = bulk.takePreBuiltBatches().get(INDEX);
        try {
            assertThat(batch.docCount(), equalTo(2));
            assertThat(breaker.getUsed(), greaterThanOrEqualTo(((EscfBatch) batch).ramBytesUsed()));
        } finally {
            batch.close();
        }
        answer();
    }

    public void testChargesTheBuilderAndTheRequests() throws IOException {
        EscfBulkService service = service(UNBOUNDED);
        // indexing pressure also counts the context the bulk carries, as the bulk action does
        long contextBytes;
        EscfBulkWriter writer;
        try (var ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(USER, "user");
            contextBytes = threadPool.getThreadContext().estimatedRequestContextBytes();
            writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        }
        assertThat(contextBytes, greaterThan(0L));
        EscfBulkWriter.Rows rows = page(0, between(1, 100));
        long expected;
        try (EscfBulkWriter.Batch reference = new EscfBulkWriter.Batch(recycler)) {
            rows.append(reference);
            expected = reference.ramBytesUsed();
        }
        for (int i = 0; i < rows.count(); i++) {
            expected += rows.request(i).ramBytesUsed();
        }
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(rows, false);
            assertThat(breaker.getUsed(), equalTo(expected));
            assertThat(coordinatingBytes(service), equalTo(expected + contextBytes));
            assertThat(service.indexingPressure().stats().getCurrentCoordinatingOps(), equalTo((long) rows.count()));
        }
        // so that the bulk action does not count the rows again
        assertTrue(client.bulks.getFirst().incrementalState().indexingPressureAccounted());
        answer();
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(coordinatingBytes(service), equalTo(0L));
    }

    /**
     * Does what the bulk action does with the batch of a bulk: closes the original batch and counts the batch of the shard as
     * coordinating bytes. Returns what to close when the bulk is answered.
     */
    private static Releasable scatter(EscfBulkService service, BulkRequest bulk, long shardBytes) {
        Releasables.close(bulk.takePreBuiltBatches().values());
        return service.indexingPressure().markCoordinatingOperationStarted(1, shardBytes, true);
    }

    private long builderBytes(EscfBulkWriter.Rows rows) throws IOException {
        try (EscfBulkWriter.Batch reference = new EscfBulkWriter.Batch(recycler)) {
            rows.append(reference);
            return reference.ramBytesUsed();
        }
    }

    private static long requestBytes(EscfBulkWriter.Rows rows) {
        long bytes = 0;
        for (int i = 0; i < rows.count(); i++) {
            bytes += rows.request(i).ramBytesUsed();
        }
        return bytes;
    }

    public void testIndexingPressureCountsTheBatchOnceAfterTheBulkScattersIt() throws IOException {
        EscfBulkService service = service(UNBOUNDED);
        long contextBytes;
        EscfBulkWriter writer;
        try (var ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(USER, "user");
            contextBytes = threadPool.getThreadContext().estimatedRequestContextBytes();
            writer = writer(service, new EscfBulkWriter.Policy(randomIntBetween(1, 4), MAX_TARGET));
        }
        EscfBulkWriter.Rows rows = page(0, between(1, 100));
        long builderBytes = builderBytes(rows);
        long requestBytes = requestBytes(rows);
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(rows, false);
        }
        assertThat(coordinatingBytes(service), equalTo(builderBytes + requestBytes + contextBytes));
        long shardBytes = between(1, 10_000);
        Releasable shard = scatter(service, client.bulks.getFirst(), shardBytes);
        // the writer's estimate still holds the batch, which node checks subtract
        assertThat(breaker.getUsed(), equalTo(builderBytes + requestBytes));
        assertThat(coordinatingBytes(service), equalTo(shardBytes + requestBytes + contextBytes));
        shard.close();
        answer();
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(coordinatingBytes(service), equalTo(0L));
        assertNull(writer.failure());
    }

    public void testScatteredBulkThatFailsReleasesItsIndexingPressureExactlyOnce() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, between(1, 100)), false);
        }
        Releasable shard = scatter(service, client.bulks.getFirst(), between(1, 10_000));
        shard.close();
        client.fail(new IllegalStateException("boom"));
        taskQueue.runAllRunnableTasks();
        assertThat(writer.failure(), instanceOf(IllegalStateException.class));
        assertThat(coordinatingBytes(service), equalTo(0L));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testBulkRejectedBeforeTakingItsBatchReleasesItsIndexingPressureExactlyOnce() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, between(1, 100)), false);
        }
        assertThat(coordinatingBytes(service), greaterThan(0L));
        client.fail(new IllegalStateException("rejected"));
        taskQueue.runAllRunnableTasks();
        assertThat(writer.failure(), instanceOf(IllegalStateException.class));
        assertThat(coordinatingBytes(service), equalTo(0L));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testRowsCountedAfterATripAreCountedOnceAfterTheBulkScattersThem() throws IOException {
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(3, MAX_TARGET);
        EscfBulkWriter.Rows rows = page(0, 1);
        long builderBytes = builderBytes(rows);
        long oneBatch;
        EscfBulkService unbounded = service(UNBOUNDED);
        try (EscfBulkWriter.Producer producer = writer(unbounded, policy).newProducer()) {
            producer.add(rows, false);
            oneBatch = coordinatingBytes(unbounded);
        }
        answer();
        // fits two batches, not three
        EscfBulkService service = service(2 * oneBatch + oneBatch / 2);
        EscfBulkWriter writer = writer(service, policy);
        EscfBulkWriter.Producer first = writer.newProducer();
        EscfBulkWriter.Producer second = writer.newProducer();
        first.add(page(0, 1), false);
        second.add(page(1, 1), false);
        first.add(page(2, 1), false);
        assertThat(service.indexingPressure().stats().getCoordinatingRejections(), equalTo(1L));
        assertThat(client.bulks, hasSize(3));
        assertThat(coordinatingBytes(service), equalTo(3 * oneBatch));

        List<Releasable> shards = new ArrayList<>();
        long shardBytes = between(1, 1000);
        for (BulkRequest bulk : List.copyOf(client.bulks)) {
            shards.add(scatter(service, bulk, shardBytes));
        }
        assertThat(coordinatingBytes(service), equalTo(3 * (oneBatch - builderBytes + shardBytes)));
        Releasables.close(shards);
        first.close();
        second.close();
        answer();
        answer();
        answer();
        assertThat(coordinatingBytes(service), equalTo(0L));
        assertNull(writer.failure());
    }

    public void testIndexingPressureCountsTheContextOncePerBulk() {
        EscfBulkService service = service(UNBOUNDED);
        long contextBytes;
        EscfBulkWriter writer;
        try (var ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(USER, "user");
            contextBytes = threadPool.getThreadContext().estimatedRequestContextBytes();
            writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        }
        assertThat(contextBytes, greaterThan(0L));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
            // two pages for the next bulk
            producer.add(page(1, 1), false);
            producer.add(page(2, 1), false);
            assertThat(coordinatingBytes(service), equalTo(breaker.getUsed() + 2 * contextBytes));
        }
        answer();
        answer();
    }

    public void testPagesCoalesceWhileABulkIsInFlight() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 2), false);
            producer.add(page(3, 2), false);
            assertThat(client.bulks, hasSize(1));

            answer();
            assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-1", "id-2", "id-3", "id-4")));
        }
    }

    public void testEachProducerCoalescesItsOwnPages() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Producer first = writer.newProducer();
        EscfBulkWriter.Producer second = writer.newProducer();
        first.add(page(0, 1), false);
        for (int i = 0; i < 3; i++) {
            first.add(page(10 + i, 1), false);
            second.add(page(20 + i, 1), false);
        }
        answer();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-10", "id-11", "id-12")));
        answer();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-20", "id-21", "id-22")));
        first.close();
        second.close();
    }

    public void testTheBatchOfAnIdleProducerIsSentWhenBulksSettle() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Producer busy = writer.newProducer();
        EscfBulkWriter.Producer idle = writer.newProducer();
        busy.add(page(0, 1), false);
        // the producer keeps its batch while a bulk is in flight, then adds nothing more
        idle.add(page(1, 1), false);
        answer();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-1")));
        busy.close();
        idle.close();
    }

    public void testFullBatchWaitsForAFreeSlot() {
        // every page fills a batch
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(2, 1)).newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            assertThat(client.bulks, hasSize(2));

            producer.add(page(2, 1), false);
            assertThat(client.bulks, hasSize(2));

            answer();
            assertThat(capacitySignals.get(), greaterThan(0));
            assertThat(ids(client.bulks.get(1)), equalTo(List.of("id-2")));
            assertTrue(producer.hasCapacity());
        }
    }

    public void testOneBulkInFlightKeepsOrder() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, 1)).newProducer()) {
            for (int i = 0; i < 3; i++) {
                producer.add(page(i, 1), false);
            }
        }
        List<String> sent = new ArrayList<>();
        while (client.bulks.isEmpty() == false) {
            assertThat(client.bulks, hasSize(1));
            sent.addAll(ids(client.bulks.getFirst()));
            answer();
        }
        assertThat(sent, equalTo(List.of("id-0", "id-1", "id-2")));
    }

    public void testNewBulk() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            producer.add(page(1, 1), true);
        }
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-0")));
        answer();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-1")));
        answer();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-1")));
    }

    public void testRefreshRowsRefreshTheirBulk() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1, true), false);
        }
        assertThat(client.bulks, hasSize(1));
        assertThat(client.bulks.getFirst().getRefreshPolicy(), equalTo(WriteRequest.RefreshPolicy.IMMEDIATE));
    }

    public void testRowsWithoutRefreshDoNotRefresh() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1), false);
        }
        assertThat(client.bulks, hasSize(1));
        assertThat(client.bulks.getFirst().getRefreshPolicy(), equalTo(WriteRequest.RefreshPolicy.NONE));
    }

    public void testRefreshAppliesToTheWholeBatch() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            producer.add(page(2, 1, true), false);
            producer.add(page(3, 1), false);
        }
        assertThat(client.bulks, hasSize(1));
        BulkRequest first = client.bulks.getFirst();
        assertThat(first.getRefreshPolicy(), equalTo(WriteRequest.RefreshPolicy.NONE));
        answer();
        assertThat(client.bulks, hasSize(1));
        BulkRequest second = client.bulks.getFirst();
        assertThat(ids(second), equalTo(List.of("id-1", "id-2", "id-3")));
        assertThat(second.getRefreshPolicy(), equalTo(WriteRequest.RefreshPolicy.IMMEDIATE));
    }

    public void testRefreshDoesNotLeakIntoTheNextBulk() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).newProducer()) {
            producer.add(page(0, 1, true), false);
            producer.add(page(1, 1), true);
        }
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-0")));
        assertThat(client.bulks.getFirst().getRefreshPolicy(), equalTo(WriteRequest.RefreshPolicy.IMMEDIATE));
        answer();
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-1")));
        assertThat(client.bulks.getFirst().getRefreshPolicy(), equalTo(WriteRequest.RefreshPolicy.NONE));
    }

    public void testEmptyRows() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 0), false);
        }
        assertNull(writer.failure());
        assertThat(client.bulks, empty());
    }

    public void testFinishWithNothingToSend() {
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer(new EscfBulkWriter.Policy(1, MAX_TARGET)).finish(done);
        assertNull(safeGet(done));
    }

    public void testFinishOnlyOnce() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Producer producer = writer.newProducer();
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        expectThrows(IllegalStateException.class, () -> writer.finish(new PlainActionFuture<>()));
        // the first listener still completes
        producer.close();
        assertNull(safeGet(done));
        expectThrows(IllegalStateException.class, () -> writer.finish(new PlainActionFuture<>()));
    }

    public void testFinishWaitsForTheProducersAndTheBulks() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Producer producer = writer.newProducer();
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        producer.add(page(0, 1), false);
        assertFalse(done.isDone());
        producer.close();
        assertFalse(done.isDone());
        answer();
        assertNull(safeGet(done));
    }

    public void testBulksSettleOffTheThreadThatCompletesThem() {
        try (EscfBulkWriter.Producer producer = writer(new EscfBulkWriter.Policy(1, 1)).newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            long charged = breaker.getUsed();
            client.answer();
            // nothing happened on the completing thread
            assertThat(breaker.getUsed(), equalTo(charged));
            assertThat(client.bulks, empty());
            taskQueue.runAllRunnableTasks();
            assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-1")));
        }
    }

    public void testBulksAndCallbacksRunInTheContextOfTheirWriter() {
        ThreadContext threadContext = threadPool.getThreadContext();
        EscfBulkService service = service(UNBOUNDED);
        List<String> callbackUsers = Collections.synchronizedList(new ArrayList<>());
        Runnable recordUser = () -> callbackUsers.add(threadContext.getHeader(USER));
        List<String> handlerUsers = Collections.synchronizedList(new ArrayList<>());
        EscfBulkWriter.ResponseHandler handler = response -> {
            handlerUsers.add(threadContext.getHeader(USER));
            return FAIL_ON_FAILED_ITEM.onResponse(response);
        };
        // every page fills a batch
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(1, 1);
        EscfBulkWriter first;
        EscfBulkWriter second;
        try (var ignored = threadContext.stashContext()) {
            threadContext.putHeader(USER, "first");
            first = service.newWriter(client, breaker, INDEX, true, policy, handler, recordUser);
        }
        try (var ignored = threadContext.stashContext()) {
            threadContext.putHeader(USER, "second");
            second = service.newWriter(client, breaker, INDEX, true, policy, handler, recordUser);
        }
        EscfBulkWriter.Producer firstProducer = first.newProducer();
        EscfBulkWriter.Producer secondProducer = second.newProducer();
        firstProducer.add(page(0, 1), false);
        secondProducer.add(page(1, 1), false);
        // each writer has a batch waiting for its slot
        firstProducer.add(page(2, 1), false);
        secondProducer.add(page(3, 1), false);
        assertThat(client.users, equalTo(List.of("first", "second")));

        // the bulks settle from another context
        try (var ignored = threadContext.stashContext()) {
            threadContext.putHeader(USER, "other");
            client.answer();
            taskQueue.runAllRunnableTasks();
            client.answer();
            taskQueue.runAllRunnableTasks();
        }
        assertThat(callbackUsers, equalTo(List.of("first", "second")));
        assertThat(handlerUsers, equalTo(List.of("first", "second")));
        assertThat(client.users, equalTo(List.of("first", "second")));
        assertThat(ids(client.bulks.get(0)), equalTo(List.of("id-2")));
        assertThat(ids(client.bulks.get(1)), equalTo(List.of("id-3")));
        firstProducer.close();
        secondProducer.close();
    }

    public void testIndexingPressureRejectionSendsEveryBatchAndHoldsProducers() {
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(3, MAX_TARGET);
        long oneBatch;
        EscfBulkService unbounded = service(UNBOUNDED);
        try (EscfBulkWriter.Producer producer = writer(unbounded, policy).newProducer()) {
            producer.add(page(0, 1), false);
            oneBatch = coordinatingBytes(unbounded);
        }
        answer();
        // fits two batches, not three
        EscfBulkService service = service(2 * oneBatch + oneBatch / 2);

        EscfBulkWriter writer = writer(service, policy);
        EscfBulkWriter.Producer first = writer.newProducer();
        EscfBulkWriter.Producer second = writer.newProducer();
        first.add(page(0, 1), false);
        // both keep their batch while a bulk is in flight
        second.add(page(1, 1), false);
        first.add(page(2, 1), false);

        // rejected: the rows are counted anyway, and the batches of both producers go
        assertNull(writer.failure());
        assertThat(service.indexingPressure().stats().getCoordinatingRejections(), equalTo(1L));
        assertThat(coordinatingBytes(service), equalTo(3 * oneBatch));
        assertThat(client.bulks, hasSize(3));
        assertThat(ids(client.bulks.get(1)), equalTo(List.of("id-2")));
        assertThat(ids(client.bulks.get(2)), equalTo(List.of("id-1")));
        assertFalse(first.hasCapacity());
        assertFalse(second.hasCapacity());

        // the producers go on once the rows that were rejected are acknowledged
        answer();
        assertFalse(first.hasCapacity());
        answer();
        assertTrue(first.hasCapacity());
        assertTrue(second.hasCapacity());
        first.close();
        second.close();
        answer();
    }

    public void testIndexingPressureRejectionWhileHoldingNoRowsFailsTheWriter() {
        long limit = ONE_MB;
        EscfBulkService service = service(limit);
        // other bulks of the node take the room
        Releasable others = service.indexingPressure().markCoordinatingOperationStarted(1, limit, true);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
        }
        assertThat(writer.failure(), instanceOf(EsRejectedExecutionException.class));
        assertThat(client.bulks, empty());
        // nothing stays charged to the breaker either
        assertThat(breaker.getUsed(), equalTo(0L));
        others.close();
    }

    public void testFailedItemFailsTheWriter() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, 1));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            client.answer(0);
            taskQueue.runAllRunnableTasks();

            // the rows not sent are dropped, and the producers go on with their rows dropped too
            assertThat(client.bulks, empty());
            assertThat(writer.failure().getMessage(), equalTo("boom"));
            assertThat(coordinatingBytes(service), equalTo(0L));
            assertTrue(producer.hasCapacity());
            producer.add(page(2, 1), false);
            assertThat(client.bulks, empty());
        }
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        assertThat(expectThrows(IllegalArgumentException.class, () -> completed(done)).getMessage(), equalTo("boom"));
    }

    public void testResponseHandlerChoosesWhichFailedItemsFailTheWriter() {
        List<Integer> failedItems = Collections.synchronizedList(new ArrayList<>());
        EscfBulkWriter.ResponseHandler handler = response -> {
            for (BulkItemResponse item : response) {
                if (item.isFailed()) {
                    failedItems.add(item.getItemId());
                }
            }
            return failedItems.size() > 1 ? new IllegalStateException("too many failures") : null;
        };
        EscfBulkWriter writer = service(UNBOUNDED).newWriter(
            client,
            breaker,
            INDEX,
            true,
            new EscfBulkWriter.Policy(1, 1),
            handler,
            capacitySignals::incrementAndGet
        );
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 2), false);
            producer.add(page(2, 2), false);

            // the first failed item does not fail the writer, which sends the next bulk
            client.answer(1);
            taskQueue.runAllRunnableTasks();
            assertThat(writer.failure(), nullValue());
            assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-2", "id-3")));

            // the second one does, and the rows not sent are dropped
            client.answer(0);
            taskQueue.runAllRunnableTasks();
            producer.add(page(4, 1), false);
            assertThat(client.bulks, empty());
        }
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        assertThat(expectThrows(IllegalStateException.class, () -> completed(done)).getMessage(), equalTo("too many failures"));
        assertThat(failedItems, equalTo(List.of(1, 0)));
    }

    public void testThrowingResponseHandlerFailsTheWriter() {
        EscfBulkWriter writer = service(UNBOUNDED).newWriter(client, breaker, INDEX, true, new EscfBulkWriter.Policy(1, 1), response -> {
            throw new IllegalStateException("handler");
        }, capacitySignals::incrementAndGet);
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            answer();
        }
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        assertThat(client.bulks, empty());
        assertThat(expectThrows(IllegalStateException.class, () -> completed(done)).getMessage(), equalTo("handler"));
    }

    public void testBulkFailingRightAwayFailsTheWriter() {
        // as a client that fails a bulk on the calling thread, before sending it
        NoOpClient failing = new NoOpClient(threadPool) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                listener.onFailure(new IllegalStateException("cannot send"));
            }
        };
        EscfBulkWriter writer = service(UNBOUNDED).newWriter(
            failing,
            breaker,
            INDEX,
            true,
            new EscfBulkWriter.Policy(1, MAX_TARGET),
            FAIL_ON_FAILED_ITEM,
            capacitySignals::incrementAndGet
        );
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
        }
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        taskQueue.runAllRunnableTasks();
        assertThat(expectThrows(IllegalStateException.class, () -> completed(done)).getMessage(), equalTo("cannot send"));
    }

    public void testRejectedBulkFailsTheWriter() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, 1));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
        }
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);

        // rejected before the bulk action took the batch, which the writer releases
        client.fail(new ElasticsearchStatusException("rejected", RestStatus.SERVICE_UNAVAILABLE));
        taskQueue.runAllRunnableTasks();
        assertThat(client.bulks, empty());
        assertThat(expectThrows(ElasticsearchStatusException.class, () -> completed(done)).getMessage(), equalTo("rejected"));
    }

    public void testClose() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Producer producer = writer.newProducer();
        producer.add(page(0, 1), false);
        long inFlight = coordinatingBytes(service);
        producer.add(page(1, 1), false);
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);

        // drops the producer's batch and calls the producers back
        writer.close();
        taskQueue.runAllRunnableTasks();
        assertThat(coordinatingBytes(service), equalTo(inFlight));
        assertThat(capacitySignals.get(), greaterThan(0));
        assertTrue(producer.hasCapacity());

        answer();
        assertThat(client.bulks, empty());
        assertFalse(done.isDone());
        producer.close();
        expectThrows(IllegalStateException.class, () -> completed(done));
    }

    public void testStopDropsTheRowsNotSentAndFinishesWithoutAFailure() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Producer producer = writer.newProducer();
        producer.add(page(0, 1), false);
        long inFlight = coordinatingBytes(service);
        producer.add(page(1, 1), false);
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);

        // drops the producer's batch and calls the producers back
        writer.stop();
        taskQueue.runAllRunnableTasks();
        assertThat(coordinatingBytes(service), equalTo(inFlight));
        assertThat(capacitySignals.get(), greaterThan(0));
        assertTrue(producer.hasCapacity());
        assertNull(writer.failure());

        // rows added after the stop are dropped as well
        producer.add(page(2, 1), false);
        assertThat(coordinatingBytes(service), equalTo(inFlight));

        answer();
        assertThat("only the bulk that was in flight is sent", client.bulks, empty());
        assertFalse(done.isDone());
        producer.close();
        completed(done);
        assertNull(writer.failure());
        assertThat(coordinatingBytes(service), equalTo(0L));
    }

    public void testCloseOnceDoneDoesNothing() {
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
        }
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        answer();
        assertNull(safeGet(done));
        int signals = capacitySignals.get();

        writer.close();
        taskQueue.runAllRunnableTasks();
        assertThat(capacitySignals.get(), equalTo(signals));
        assertThat(writer.failure(), nullValue());
    }

    public void testThrowingCallbackFailsTheWriter() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = service.newWriter(
            client,
            breaker,
            INDEX,
            true,
            new EscfBulkWriter.Policy(1, 1),
            FAIL_ON_FAILED_ITEM,
            () -> {
                throw new IllegalStateException("callback");
            }
        );
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            answer();
        }
        assertThat(writer.failure().getMessage(), equalTo("callback"));
        assertThat(client.bulks, empty());
    }

    public void testTripHoldsProducersUntilTheirRowsAreSent() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(1, 1);
        long oneBatch;
        try (EscfBulkWriter.Producer producer = writer(service, policy).newProducer()) {
            producer.add(page(0, 1), false);
            oneBatch = breaker.getUsed();
        }
        answer();
        // fits two batches, not three, and trips permanently, as a query's own limit does
        breaker = breaker(2 * oneBatch + oneBatch / 2, CircuitBreaker.Durability.PERMANENT);

        EscfBulkWriter writer = writer(service, policy);
        EscfBulkWriter.Producer first = writer.newProducer();
        EscfBulkWriter.Producer second = writer.newProducer();
        first.add(page(0, 1), false);
        second.add(page(1, 1), false);
        // trips: the batch waits behind the second producer's
        first.add(page(2, 1), false);
        assertNull(writer.failure());
        assertFalse(first.hasCapacity());

        // the bulk ahead of the rows that tripped settles, then the second producer's
        answer();
        assertFalse(first.hasCapacity());
        answer();
        assertFalse(first.hasCapacity());
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-2")));
        answer();
        assertTrue(first.hasCapacity());
        first.close();
        second.close();
    }

    public void testTripWhileHoldingNoRowsFailsTheWriter() {
        long limit = ONE_MB;
        breaker = breaker(limit, CircuitBreaker.Durability.TRANSIENT);
        EscfBulkWriter writer = writer(new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Producer producer = writer.newProducer();
        producer.add(page(0, 1), false);
        answer();
        assertNull(writer.failure());

        // the rest of the task takes the memory once the writer holds nothing
        breaker.addWithoutBreaking(limit);
        producer.add(page(1, 1), false);
        assertThat(writer.failure(), instanceOf(CircuitBreakingException.class));
        assertThat(client.bulks, empty());
        producer.close();
        breaker.addWithoutBreaking(-limit);
    }

    public void testProducersTrippingOnEachOthersRowsWait() throws Exception {
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(1, MAX_TARGET);
        long oneBatch;
        try (EscfBulkWriter.Producer producer = writer(policy).newProducer()) {
            producer.add(page(0, 1), false);
            oneBatch = breaker.getUsed();
        }
        answer();
        // fits one batch, and holds the first charge until the second one tripped on it
        CountDownLatch charged = new CountDownLatch(1);
        CountDownLatch tripped = new CountDownLatch(1);
        breaker = new LimitedBreaker(oneBatch + oneBatch / 2, CircuitBreaker.Durability.TRANSIENT) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (charged.getCount() > 0) {
                    super.addEstimateBytesAndMaybeBreak(bytes, label);
                    charged.countDown();
                    safeAwait(tripped);
                    return;
                }
                try {
                    super.addEstimateBytesAndMaybeBreak(bytes, label);
                } finally {
                    tripped.countDown();
                }
            }
        };
        breakers.add(breaker);

        EscfBulkWriter writer = writer(policy);
        EscfBulkWriter.Producer first = writer.newProducer();
        EscfBulkWriter.Producer second = writer.newProducer();
        Thread adding = new Thread(() -> first.add(page(1, 1), false));
        adding.start();
        safeAwait(charged);
        // trips on the rows the first producer is adding, which the writer will send
        second.add(page(2, 1), false);
        adding.join(TimeUnit.SECONDS.toMillis(30));
        assertFalse(adding.isAlive());

        assertNull(writer.failure());
        assertFalse(second.hasCapacity());
        first.close();
        second.close();
        while (client.bulks.isEmpty() == false) {
            answer();
        }
        assertTrue(second.hasCapacity());
        assertNull(writer.failure());
    }

    public void testTripOnRowsBeingAcknowledgedDoesNotFailTheWriter() throws Exception {
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(1, MAX_TARGET);
        long oneBatch;
        try (EscfBulkWriter.Producer producer = writer(policy).newProducer()) {
            producer.add(page(0, 1), false);
            oneBatch = breaker.getUsed();
        }
        answer();
        // fits one batch; the first trip goes on once the bulk it tripped on settled on another thread
        CountDownLatch settled = new CountDownLatch(1);
        AtomicReference<Thread> settling = new AtomicReference<>();
        breaker = new LimitedBreaker(oneBatch + oneBatch / 2, CircuitBreaker.Durability.TRANSIENT) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                try {
                    super.addEstimateBytesAndMaybeBreak(bytes, label);
                } catch (CircuitBreakingException e) {
                    if (settling.get() == null) {
                        Thread thread = new Thread(client::answer);
                        settling.set(thread);
                        thread.start();
                        safeAwait(settled);
                    }
                    throw e;
                }
            }
        };
        breakers.add(breaker);

        // settles on the thread that acknowledges
        EscfBulkWriter writer = service(Runnable::run, UNBOUNDED).newWriter(
            client,
            breaker,
            INDEX,
            true,
            policy,
            FAIL_ON_FAILED_ITEM,
            settled::countDown
        );
        EscfBulkWriter.Producer producer = writer.newProducer();
        producer.add(page(1, 1), false);
        // trips on the rows of the bulk in flight, which are acknowledged before the writer checks what it holds
        producer.add(page(2, 1), false);
        settling.get().join(TimeUnit.SECONDS.toMillis(30));
        assertFalse(settling.get().isAlive());

        assertNull(writer.failure());
        assertTrue(producer.hasCapacity());
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-2")));
        producer.close();
        answer();
    }

    public void testTripDuringAReleaseDoesNotFailTheWriter() throws Exception {
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(1, MAX_TARGET);
        long oneBatch;
        try (EscfBulkWriter.Producer producer = writer(policy).newProducer()) {
            producer.add(page(0, 1), false);
            oneBatch = breaker.getUsed();
        }
        answer();
        // fits one batch; the first trip goes on while the bulk it tripped on is releasing its memory on another thread
        CountDownLatch releasing = new CountDownLatch(1);
        CountDownLatch added = new CountDownLatch(1);
        AtomicReference<Thread> settling = new AtomicReference<>();
        breaker = new LimitedBreaker(oneBatch + oneBatch / 2, CircuitBreaker.Durability.TRANSIENT) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                try {
                    super.addEstimateBytesAndMaybeBreak(bytes, label);
                } catch (CircuitBreakingException e) {
                    if (settling.get() == null) {
                        Thread thread = new Thread(client::answer);
                        settling.set(thread);
                        thread.start();
                        safeAwait(releasing);
                    }
                    throw e;
                }
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                if (bytes < 0 && releasing.getCount() > 0) {
                    releasing.countDown();
                    safeAwait(added);
                }
                super.addWithoutBreaking(bytes);
            }
        };
        breakers.add(breaker);

        // settles on the thread that acknowledges
        EscfBulkWriter writer = service(Runnable::run, UNBOUNDED).newWriter(
            client,
            breaker,
            INDEX,
            true,
            policy,
            FAIL_ON_FAILED_ITEM,
            () -> {}
        );
        EscfBulkWriter.Producer producer = writer.newProducer();
        producer.add(page(1, 1), false);
        // trips on the rows of the bulk in flight, whose memory is not free yet: they still count as held
        producer.add(page(2, 1), false);
        added.countDown();
        settling.get().join(TimeUnit.SECONDS.toMillis(30));
        assertFalse(settling.get().isAlive());

        assertNull(writer.failure());
        assertFalse(producer.hasCapacity());
        assertThat(ids(client.bulks.getFirst()), equalTo(List.of("id-2")));
        client.answer();
        assertTrue(producer.hasCapacity());
        producer.close();
    }

    private CircuitBreaker breaker(long limit, CircuitBreaker.Durability durability) {
        CircuitBreaker b = new LimitedBreaker(limit, durability);
        breakers.add(b);
        return b;
    }

    /**
     * A breaker that trips past {@code limit} with {@code durability}.
     */
    private static class LimitedBreaker extends NoopCircuitBreaker {
        private final long limit;
        private final Durability durability;
        private final AtomicLong used = new AtomicLong();

        LimitedBreaker(long limit, Durability durability) {
            super(CircuitBreaker.REQUEST);
            this.limit = limit;
            this.durability = durability;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (used.addAndGet(bytes) > limit && bytes > 0) {
                used.addAndGet(-bytes);
                throw new CircuitBreakingException("no room", bytes, limit, durability);
            }
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used.addAndGet(bytes);
        }

        @Override
        public long getUsed() {
            return used.get();
        }

        @Override
        public long getLimit() {
            return limit;
        }
    }

    public void testFailureReleasesProducersHeldByATrip() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter.Policy policy = new EscfBulkWriter.Policy(1, 1);
        long oneBatch;
        try (EscfBulkWriter.Producer producer = writer(service, policy).newProducer()) {
            producer.add(page(0, 1), false);
            oneBatch = breaker.getUsed();
        }
        answer();
        breaker = breaker(ByteSizeValue.ofBytes(oneBatch + oneBatch / 2));

        EscfBulkWriter writer = writer(service, policy);
        EscfBulkWriter.Producer producer = writer.newProducer();
        producer.add(page(0, 1), false);
        // trips while the first bulk is in flight
        producer.add(page(1, 1), false);
        assertFalse(producer.hasCapacity());

        writer.close();
        taskQueue.runAllRunnableTasks();
        assertTrue(producer.hasCapacity());
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        producer.close();
        answer();
        expectThrows(IllegalStateException.class, () -> completed(done));
    }

    public void testBulksStillSettleOnShutdown() {
        Executor shutDown = command -> { throw new EsRejectedExecutionException("shut down", true); };
        EscfBulkWriter writer = writer(service(shutDown, UNBOUNDED), new EscfBulkWriter.Policy(1, MAX_TARGET));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
        }
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        writer.finish(done);
        client.answer();
        assertNull(safeGet(done));
    }

    public void testAppendFailure() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(page(0, 1), false);
            producer.add(page(1, 1), false);
            producer.add(new EscfBulkWriter.Rows() {
                @Override
                public int count() {
                    return 1;
                }

                @Override
                public void append(EscfBulkWriter.Batch batch) throws IOException {
                    throw new IOException("unwritable");
                }

                @Override
                public IndexRequest request(int row) {
                    throw new AssertionError("no request for a row that failed");
                }
            }, false);
        }
        assertThat(writer.failure().getMessage(), equalTo("unwritable"));
        answer();
        assertThat(client.bulks, empty());
    }

    public void testRequestFailure() {
        EscfBulkService service = service(UNBOUNDED);
        EscfBulkWriter writer = writer(service, new EscfBulkWriter.Policy(1, MAX_TARGET));
        EscfBulkWriter.Rows rows = page(0, 2);
        try (EscfBulkWriter.Producer producer = writer.newProducer()) {
            producer.add(new EscfBulkWriter.Rows() {
                @Override
                public int count() {
                    return rows.count();
                }

                @Override
                public void append(EscfBulkWriter.Batch batch) throws IOException {
                    rows.append(batch);
                }

                @Override
                public IndexRequest request(int row) {
                    if (row == 1) {
                        throw new IllegalStateException("no request");
                    }
                    return rows.request(row);
                }
            }, false);
        }
        assertThat(client.bulks, empty());
        assertThat(writer.failure().getMessage(), equalTo("no request"));
    }

    /**
     * Producers on their own threads, a client that answers on others, and a small breaker and indexing pressure that hold the
     * producers back. Each producer waits the way a caller does: it checks {@code hasCapacity()} under its lock, and
     * {@code onCapacity} takes that lock. Bulks may fail, the writer may be closed at any point, and {@code finish} may be called at
     * any point. Every row is indexed at most once, all of them when nothing fails, in order per producer with one bulk in flight,
     * and every byte is given back.
     */
    public void testConcurrentProducers() {
        ThreadPool realThreadPool = new TestThreadPool(getTestName());
        try {
            runConcurrentProducers(realThreadPool);
        } finally {
            ThreadPool.terminate(realThreadPool, 10, TimeUnit.SECONDS);
        }
    }

    private void runConcurrentProducers(ThreadPool threadPool) {
        boolean failBulks = randomBoolean();
        // the ids in the order they were indexed
        List<Integer> indexed = Collections.synchronizedList(new ArrayList<>());
        // a fake rather than the bulk action, so that the test controls the answers and sees every bulk
        NoOpClient answering = new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                BulkRequest bulk = (BulkRequest) request;
                boolean fail = failBulks && rarely();
                threadPool.generic().execute(() -> ActionListener.run((ActionListener<BulkResponse>) listener, l -> {
                    if (fail == false) {
                        for (DocWriteRequest<?> item : bulk.requests()) {
                            indexed.add(Integer.parseInt(item.id().substring("id-".length())));
                        }
                    }
                    l.onResponse(response(bulk, fail ? 0 : -1));
                }));
            }
        };
        breaker = breaker(ByteSizeValue.ofKb(between(32, 1024)));
        EscfBulkService service = service(threadPool.generic(), ByteSizeValue.ofKb(between(32, 512)).getBytes());
        Object lock = new Object();
        int producers = between(2, 8);
        int pages = between(10, 50);
        int rowsPerPage = between(1, 50);
        int maxBulksInFlight = between(1, producers);
        EscfBulkWriter writer = service.newWriter(
            answering,
            breaker,
            INDEX,
            true,
            new EscfBulkWriter.Policy(maxBulksInFlight, between(1, 64 * 1024)),
            FAIL_ON_FAILED_ITEM,
            () -> {
                synchronized (lock) {
                    lock.notifyAll();
                }
            }
        );
        List<EscfBulkWriter.Producer> handles = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            handles.add(writer.newProducer());
        }
        int closeAfterPage = randomBoolean() ? -1 : between(0, pages - 1);
        CountDownLatch finished = new CountDownLatch(1);
        AtomicReference<Exception> failure = new AtomicReference<>();
        // what is still charged when the writer says it is done, which must be nothing
        AtomicLong chargedWhenDone = new AtomicLong(-1);
        AtomicLong pressureWhenDone = new AtomicLong(-1);
        ActionListener<Void> done = ActionListener.runAfter(ActionListener.wrap(r -> {}, failure::set), () -> {
            chargedWhenDone.set(breaker.getUsed());
            pressureWhenDone.set(coordinatingBytes(service));
            finished.countDown();
        });
        boolean finishFirst = randomBoolean();
        if (finishFirst) {
            writer.finish(done);
        }
        startInParallel(producers, p -> {
            EscfBulkWriter.Producer producer = handles.get(p);
            for (int i = 0; i < pages; i++) {
                awaitCapacity(lock, producer);
                producer.add(page((p * pages + i) * rowsPerPage, rowsPerPage), false);
                if (p == 0 && i == closeAfterPage) {
                    writer.close();
                }
            }
            producer.close();
        });
        if (finishFirst == false) {
            writer.finish(done);
        }
        safeAwait(finished);
        boolean failed = closeAfterPage >= 0 || failBulks;
        if (failed == false) {
            assertNull(failure.get());
        }

        Set<Integer> distinct = new HashSet<>(indexed);
        assertThat("every row indexed at most once", distinct.size(), equalTo(indexed.size()));
        if (failed == false) {
            assertThat(indexed, hasSize(producers * pages * rowsPerPage));
        }
        if (maxBulksInFlight == 1) {
            int rowsPerProducer = pages * rowsPerPage;
            int[] last = new int[producers];
            Arrays.fill(last, -1);
            for (int id : indexed) {
                int p = id / rowsPerProducer;
                assertThat("in order per producer", id, greaterThan(last[p]));
                last[p] = id;
            }
        }
        assertThat(pressureWhenDone.get(), equalTo(0L));
        assertThat(chargedWhenDone.get(), equalTo(0L));
    }

    /**
     * Waits for capacity the way a caller does, bounded so that a writer that never calls back fails the test instead of
     * hanging it.
     */
    private static void awaitCapacity(Object lock, EscfBulkWriter.Producer producer) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        synchronized (lock) {
            while (producer.hasCapacity() == false) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    throw new AssertionError("no capacity and no callback");
                }
                try {
                    lock.wait(TimeUnit.NANOSECONDS.toMillis(left) + 1);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            }
        }
    }
}
