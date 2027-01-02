/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.read.FetchDocsSourceOperator;
import org.elasticsearch.compute.lucene.read.FetchSliceQueue;
import org.elasticsearch.compute.operator.ComputeExecutor;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverExecutor;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineFactory;
import org.elasticsearch.index.engine.ReadOnlyEngine;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.EnginePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.MockSearchService;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.threadpool.ThreadPoolStats;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.FailedComputeUsageHeader;
import org.elasticsearch.xpack.esql.plugin.QueryDriverExecutor;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

/**
 * The data node half of a fetch, on a real {@code SearchService} with the reader contexts the query phase keeps open.
 * {@code MockSearchService} fails a test that leaves a context open, and every test ends with an empty request breaker.
 */
public class FetchServiceTests extends FetchContextsTestCase {
    private static final String FETCHED = "fetched";
    /**
     * Enough documents that a shard holds more than one slice.
     */
    private static final int DOCS = 300;
    private static final Attribute ID = field("id", DataType.KEYWORD);
    private static final Attribute N = field("n", DataType.LONG);

    private BlockFactory blockFactory;

    /**
     * The open context of one shard and where each document of the shard is, by its {@code n}.
     */
    private record OpenShard(ShardId shardId, ShardSearchContextId contextId, Map<Long, int[]> segmentAndDocByN) {}

    private record Fetched(List<Page> pages, DriverCompletionInfo info) implements Releasable {
        @Override
        public void close() {
            Releasables.closeExpectNoException(pages);
        }
    }

    /**
     * A point in time, like the one of a query's snapshot, and where each document is in its readers.
     */
    private record PointInTime(BytesReference id, List<OpenShard> shards) {}

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return CollectionUtils.appendToCopy(super.getPlugins(), ReadOnlyEnginePlugin.class);
    }

    @Before
    public void createIndexAndBlockFactory() {
        CircuitBreaker breaker = getInstanceFromNode(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST);
        blockFactory = BlockFactory.builder(getInstanceFromNode(BigArrays.class)).breaker(breaker).build();
        createFilledIndex(FETCHED);
    }

    /**
     * Creates {@code index} with {@link #DOCS} documents.
     */
    private void createFilledIndex(String index) {
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", SHARDS).put("index.number_of_replicas", 0))
                .setMapping("id", "type=keyword", "n", "type=long")
        );
        // a few refreshes, so the shards have several segments
        int refreshes = between(1, 4);
        for (int r = 0; r < refreshes; r++) {
            BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
            for (int i = r * DOCS / refreshes; i < (r + 1) * DOCS / refreshes; i++) {
                bulk.add(prepareIndex(index).setSource("id", "doc-" + i, "n", i));
            }
            assertFalse(bulk.get().hasFailures());
        }
    }

    /**
     * Creates {@code index} with {@link #DOCS} documents on the {@link ReadOnlyEngine}, whose readers have the ids of their
     * segments.
     */
    private void createReadOnlyIndex(String index) {
        createFilledIndex(index);
        assertAcked(indicesAdmin().prepareClose(index));
        assertAcked(
            indicesAdmin().prepareUpdateSettings(index)
                .setSettings(Settings.builder().put(ReadOnlyEnginePlugin.READ_ONLY_ENGINE.getKey(), true))
        );
        assertAcked(indicesAdmin().prepareOpen(index));
        ensureGreen(index);
    }

    @After
    public void assertTheBreakerIsEmpty() throws Exception {
        // the request drops its references after the response, on the pool that frees search contexts
        assertBusy(() -> assertThat(blockFactory.breaker().getUsed(), equalTo(0L)));
    }

    /**
     * The drivers of a request take its slices as they go, as many drivers as {@code task_concurrency} allows, and the
     * rows follow the request: the shards in request order, and the documents of each shard in the order the request
     * listed them.
     */
    public void testFetchesTheRowsOfEveryShardInRequestOrder() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = withTaskConcurrency(request(shards, randomSubsetOf(between(1, DOCS), allNs())), between(1, 8));

        try (Fetched fetched = fetch(request)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
            assertThat(fetched.info().driverProfiles(), hasSize(0));
        }
        freeAndAssertAllFreed(shards);
    }

    /**
     * Several drivers load the slices of one shard at the same time. The first task of each driver waits until every
     * driver runs its own, which drivers that ran one after the other would never do.
     */
    public void testLoadsOneShardOnSeveralDrivers() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest everyShard = request(shards, allNs());
        // the shard with the most documents holds more than one full slice, enough for two drivers
        FetchRequest.ShardDocs largest = everyShard.shardDocs()
            .stream()
            .max(Comparator.comparingInt(FetchRequest.ShardDocs::docCount))
            .orElseThrow();
        assertThat(largest.docCount(), greaterThan(FetchSliceQueue.SLICE_DOCS));
        FetchRequest request = withTaskConcurrency(withShards(everyShard, List.of(largest)), 2);
        AllDriversAtOnce executor = new AllDriversAtOnce(2, computeExecutor());

        try (Fetched fetched = fetch(request, newTask(), (queryId, searched, load) -> executor)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
        }
        freeAndAssertAllFreed(shards);
        assertFalse("a driver waited in vain for the others to run", executor.waitedInVain());
    }

    /**
     * A slice already bounds its documents, so the fetch ignores {@code esql.values_loading_jumbo_size} and loads each
     * slice as one page.
     */
    public void testLoadsEachSliceAsOnePage() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs());
        PlannerSettings tinyJumbo = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));

        try (Fetched fetched = fetch(request, newTask(), throughTheQueryScheduler(), tinyJumbo)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
            assertThat(fetched.pages(), hasSize(slices(request.shardDocs()).sliceCount()));
        }
        freeAndAssertAllFreed(shards);
    }

    /**
     * Once it answered, the node frees the contexts the request reads for the last time, and keeps the ones the
     * coordinator reads again.
     */
    public void testFreesTheContextsOfTheirLastFetchAfterTheResponse() throws Exception {
        List<OpenShard> shards = openEveryShard();
        Set<ShardSearchContextId> lastReads = Set.copyOf(randomSubsetOf(between(1, SHARDS - 1), contextIds(shards)));
        FetchRequest request = request(shards, allNs(), lastReads);

        fetch(request).close();

        awaitActiveContexts(SHARDS - lastReads.size());
        for (OpenShard shard : shards) {
            assertThat(
                "read again " + shard.contextId(),
                isOpen(shard.contextId()),
                equalTo(lastReads.contains(shard.contextId()) == false)
            );
        }
        freeAndAssertAllFreed(shards);
    }

    /**
     * A context that is gone, for example because its keep-alive passed, fails the whole request, like a fetch request of
     * {@code _search}. So does a gone reader the node can't reopen on the segments its id names, which may hold other
     * documents under the same doc ids. The request frees only the contexts of the shards it opened before, so a request
     * frees only contexts it was allowed to read.
     */
    public void testAMissingContextFailsTheRequest() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs(), Set.copyOf(contextIds(shards)));
        int missing = between(0, request.shardDocs().size() - 1);
        List<FetchRequest.ShardDocs> withMissing = new ArrayList<>(request.shardDocs());
        FetchRequest.ShardDocs shard = withMissing.get(missing);
        String sessionId = shard.contextId().getSessionId();
        ShardSearchContextId gone = randomBoolean()
            ? new ShardSearchContextId(sessionId, Long.MAX_VALUE)
            : new ShardSearchContextId(sessionId, Long.MAX_VALUE, randomAlphaOfLength(8));
        withMissing.set(missing, new FetchRequest.ShardDocs(shard.shardId(), gone, true, shard.segments(), shard.docs()));

        Exception e = expectThrows(Exception.class, () -> fetch(withShards(request, withMissing)));
        assertThat(e, instanceOf(SearchContextMissingException.class));

        // the request frees the contexts of the shards it opened before the missing one
        awaitActiveContexts(SHARDS - missing);
        for (int position = 0; position < withMissing.size(); position++) {
            if (position != missing) {
                ShardSearchContextId contextId = withMissing.get(position).contextId();
                assertThat("opened after the missing one " + contextId, isOpen(contextId), equalTo(position > missing));
            }
        }
        freeAndAssertAllFreed(shards);
    }

    /**
     * A query that reads a snapshot keeps no contexts of its own: its documents name the readers of the snapshot's point in
     * time. The node reads them and keeps them, since the snapshot frees them when the query ends.
     */
    public void testReadsTheReadersOfTheQuerySnapshotAndKeepsThem() throws Exception {
        PointInTime snapshot = openPointInTime(FETCHED);
        FetchRequest request = request(snapshot.shards(), randomSubsetOf(between(1, DOCS), allNs()));

        try (Fetched fetched = fetch(request)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(snapshot.shards(), request)));
        }

        awaitTheRelease();
        assertThat(searchService().getActiveContexts(), equalTo(SHARDS));
        for (OpenShard shard : snapshot.shards()) {
            assertTrue("the snapshot holds " + shard.contextId(), isOpen(shard.contextId()));
        }
        closeAndAssertAllFreed(snapshot);
    }

    /**
     * A node that no longer holds a reader of the snapshot, like the node a shard relocated to, reopens it on the segments its
     * id names, as the query phase does. It frees what it reopened once it answered, and leaves the snapshot's own readers
     * to the snapshot.
     */
    public void testReopensAReaderOfTheQuerySnapshotThatIsGone() throws Exception {
        String readOnly = "read-only";
        createReadOnlyIndex(readOnly);
        PointInTime snapshot = openPointInTime(readOnly);
        Set<ShardSearchContextId> gone = Set.copyOf(randomSubsetOf(between(1, SHARDS), contextIds(snapshot.shards())));
        for (ShardSearchContextId readerId : gone) {
            assertTrue(searchService().freeReaderContext(readerId));
        }
        Set<ShardSearchContextId> reopened = ConcurrentCollections.newConcurrentSet();
        ((MockSearchService) searchService()).setOnPutContext(context -> reopened.add(context.id()));
        FetchRequest request = withIndices(request(snapshot.shards(), allNs()), readOnly);

        try (Fetched fetched = fetch(request)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(snapshot.shards(), request)));
        }

        assertThat(reopened, hasSize(gone.size()));
        awaitActiveContexts(SHARDS - gone.size());
        for (ShardSearchContextId readerId : reopened) {
            assertFalse("freed after the response " + readerId, isOpen(readerId));
        }
        for (OpenShard shard : snapshot.shards()) {
            assertThat(
                "the snapshot holds " + shard.contextId(),
                isOpen(shard.contextId()),
                equalTo(gone.contains(shard.contextId()) == false)
            );
        }
        closeAndAssertAllFreed(snapshot);
    }

    /**
     * A reader of the snapshot that another node opened, like the one of a shard that relocated here, is reopened under
     * its own id when point in time relocation is on. Later reads of the snapshot find it there, so a request leaves it
     * open, whether it reopened the reader or found it.
     */
    public void testLeavesARelocatedReaderOfTheQuerySnapshotOpen() throws Exception {
        String readOnly = "read-only";
        createReadOnlyIndex(readOnly);
        PointInTime snapshot = openPointInTime(readOnly);
        int relocatedPosition = between(0, SHARDS - 1);
        OpenShard local = snapshot.shards().get(relocatedPosition);
        assertTrue(searchService().freeReaderContext(local.contextId()));
        // the id of the same reader opened by another node
        ShardSearchContextId relocatedId = new ShardSearchContextId(
            randomValueOtherThan(local.contextId().getSessionId(), () -> randomAlphaOfLength(10)),
            local.contextId().getId(),
            local.contextId().getSearcherId()
        );
        List<OpenShard> shards = new ArrayList<>(snapshot.shards());
        shards.set(relocatedPosition, new OpenShard(local.shardId(), relocatedId, local.segmentAndDocByN()));
        List<ShardSearchContextId> reopened = new CopyOnWriteArrayList<>();
        ((MockSearchService) searchService()).setOnPutContext(context -> reopened.add(context.id()));

        for (int read = 0; read < 2; read++) {
            FetchRequest request = withIndices(request(shards, allNs()), readOnly);
            try (Fetched fetched = fetch(request)) {
                assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
            }
            awaitTheRelease();
            assertThat(reopened, equalTo(List.of(relocatedId)));
            assertTrue("the relocated reader stays for the next reads", isOpen(relocatedId));
            assertThat(searchService().getActiveContexts(), equalTo(SHARDS));
        }

        assertTrue(searchService().freeReaderContext(relocatedId));
        closeAndAssertAllFreed(snapshot);
    }

    /**
     * A request carries the index expressions of the query, and security replaces them with the aliases and indices the
     * user may read. So the node resolves aliases and wildcards to the indices that hold its shards.
     */
    public void testFetchesThroughAnAliasOrAWildcard() throws Exception {
        assertAcked(indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias(FETCHED, "fetched-alias"));
        List<OpenShard> shards = openEveryShard();
        String expression = randomFrom("fetched-alias", "fetched-al*", "fetch*", "fetched,other-*");
        FetchRequest request = withIndices(request(shards, randomSubsetOf(between(1, DOCS), allNs())), expression.split(","));

        try (Fetched fetched = fetch(request)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
        }
        freeAndAssertAllFreed(shards);
    }

    /**
     * The searcher of a shard of another index would read it without the document and field level security of that index,
     * for example once an alias the query read through moved to other indices. Such a shard fails the request as a whole,
     * before it opens a shard.
     */
    public void testRefusesAShardOutsideTheIndicesItNames() throws Exception {
        assertAcked(
            indicesAdmin().prepareCreate("moved-to")
                .setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
        );
        assertAcked(indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias("moved-to", "moved"));
        List<OpenShard> shards = openEveryShard();
        String expression = randomFrom("moved", "moved-*");
        FetchRequest request = withIndices(request(shards, allNs(), Set.copyOf(contextIds(shards))), expression);

        Exception e = expectThrows(Exception.class, () -> fetch(request));
        assertThat(e, instanceOf(IllegalArgumentException.class));
        assertThat(e.getMessage(), containsString("isn't in the indices [" + expression + "] of the fetch request"));

        awaitTheRelease();
        assertThat("the request opened no shard, so it freed none", searchService().getActiveContexts(), equalTo(SHARDS));
        freeAndAssertAllFreed(shards);
    }

    /**
     * A cancelled request opens no search context and loads nothing. The contexts stay with their coordinator.
     */
    public void testACancelledRequestLoadsNothing() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs(), Set.copyOf(contextIds(shards)));
        CancellableTask task = newTask();
        TaskCancelHelper.cancel(task, "the query was cancelled");

        Exception e = expectThrows(Exception.class, () -> fetch(request, task));
        assertThat(e, instanceOf(TaskCancelledException.class));
        awaitTheRelease();
        assertThat("the contexts stay open", searchService().getActiveContexts(), equalTo(SHARDS));
        freeAndAssertAllFreed(shards);
    }

    /**
     * The drivers allocate through the breaker of the query, so the request reports the peak of the query on the node.
     */
    public void testReportsThePeakMemoryOfTheQuery() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs());

        try (Fetched fetched = fetch(request)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
            assertThat(fetched.info().peakMemoryBytes(), greaterThan(0L));
        }
        freeAndAssertAllFreed(shards);
        // the query is forgotten once its pages are released
        assertBusy(() -> assertThat(searchService().queryScheduler().queries(), equalTo(0)));
    }

    /**
     * The search contexts of a request charge the query too, until they close.
     */
    public void testTheSearchContextsChargeTheQuery() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs());
        long bytes = chargeEachSearchContext();

        try (Fetched fetched = fetch(request)) {
            assertThat(fetched.info().peakMemoryBytes(), greaterThanOrEqualTo(bytes * request.shardDocs().size()));
        }
        freeAndAssertAllFreed(shards);
        assertBusy(() -> assertThat(searchService().queryScheduler().queries(), equalTo(0)));
    }

    /**
     * A request that fails sends the peak memory of the query in a response header, here what the search contexts it opened
     * before the failure charged.
     */
    public void testAFailedRequestSendsThePeakMemoryOfTheQuery() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs());
        List<FetchRequest.ShardDocs> withMissing = new ArrayList<>(request.shardDocs());
        FetchRequest.ShardDocs last = withMissing.removeLast();
        ShardSearchContextId gone = new ShardSearchContextId(last.contextId().getSessionId(), Long.MAX_VALUE);
        withMissing.add(new FetchRequest.ShardDocs(last.shardId(), gone, false, last.segments(), last.docs()));
        long bytes = chargeEachSearchContext();

        ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
        AtomicReference<DriverCompletionInfo> usage = new AtomicReference<>();
        PlainActionFuture<Fetched> future = new PlainActionFuture<>();
        // reads the header where the transport layer sends it, on the thread that fails the request
        start(
            withShards(request, withMissing),
            newTask(),
            throughTheQueryScheduler(),
            PlannerSettings.DEFAULTS,
            true,
            future.delegateResponse((l, e) -> {
                usage.set(FailedComputeUsageHeader.take(threadContext));
                l.onFailure(e);
            })
        );
        expectThrows(SearchContextMissingException.class, () -> future.actionGet(TimeValue.timeValueSeconds(30)));
        assertThat(usage.get().peakMemoryBytes(), greaterThanOrEqualTo(bytes * (withMissing.size() - 1)));
        freeAndAssertAllFreed(shards);
        assertBusy(() -> assertThat(searchService().queryScheduler().queries(), equalTo(0)));
    }

    /**
     * A response sends the peak memory of the query in a response header too, which an error goes back with when the response
     * fails to serialize.
     */
    public void testAResponseSendsThePeakMemoryInAHeaderToo() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs());
        long bytes = chargeEachSearchContext();

        ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
        AtomicReference<DriverCompletionInfo> usage = new AtomicReference<>();
        PlainActionFuture<Fetched> future = new PlainActionFuture<>();
        start(request, newTask(), throughTheQueryScheduler(), PlannerSettings.DEFAULTS, true, future.map(fetched -> {
            usage.set(FailedComputeUsageHeader.take(threadContext));
            return fetched;
        }));
        try (Fetched fetched = future.actionGet(TimeValue.timeValueSeconds(30))) {
            assertThat(usage.get().peakMemoryBytes(), greaterThanOrEqualTo(bytes * request.shardDocs().size()));
            assertThat(usage.get().peakMemoryBytes(), equalTo(fetched.info().peakMemoryBytes()));
        }
        freeAndAssertAllFreed(shards);
        assertBusy(() -> assertThat(searchService().queryScheduler().queries(), equalTo(0)));
    }

    /**
     * A coordinator that doesn't know the peak memory header wouldn't take it off a response that succeeded, so it doesn't get it.
     */
    public void testAResponseToAnOlderCoordinatorSendsNoPeakMemoryHeader() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = request(shards, allNs());
        chargeEachSearchContext();

        ThreadContext threadContext = getInstanceFromNode(ThreadPool.class).getThreadContext();
        AtomicReference<DriverCompletionInfo> usage = new AtomicReference<>();
        PlainActionFuture<Fetched> future = new PlainActionFuture<>();
        start(request, newTask(), throughTheQueryScheduler(), PlannerSettings.DEFAULTS, false, future.map(fetched -> {
            usage.set(FailedComputeUsageHeader.take(threadContext));
            return fetched;
        }));
        try (Fetched fetched = future.actionGet(TimeValue.timeValueSeconds(30))) {
            assertThat(fetched.info().peakMemoryBytes(), greaterThan(0L));
            assertThat(usage.get(), equalTo(DriverCompletionInfo.EMPTY));
        }
        freeAndAssertAllFreed(shards);
        assertBusy(() -> assertThat(searchService().queryScheduler().queries(), equalTo(0)));
    }

    /**
     * Charges the returned number of bytes through each search context that opens from now on.
     */
    private long chargeEachSearchContext() {
        long bytes = ByteSizeValue.ofMb(1).getBytes();
        ((MockSearchService) searchService()).setOnCreateSearchContext(
            context -> context.getSearchExecutionContext().addCircuitBreakerMemory(bytes, "test")
        );
        return bytes;
    }

    /**
     * A small fetch runs on one driver, even when its documents lie in many segments and so in many slices.
     */
    public void testASmallFetchRunsOnOneDriver() throws Exception {
        List<OpenShard> shards = openEveryShard();
        // one document of each segment of each shard
        List<Long> onePerSegment = new ArrayList<>();
        for (OpenShard shard : shards) {
            Map<Integer, Long> nBySegment = new HashMap<>();
            shard.segmentAndDocByN().forEach((n, location) -> nBySegment.putIfAbsent(location[0], n));
            onePerSegment.addAll(nBySegment.values());
        }
        FetchRequest request = withTaskConcurrency(request(shards, onePerSegment), between(2, 16));
        assertThat(slices(request.shardDocs()).sliceCount(), greaterThan(1));
        FetchRequest profiled = withConfiguration(request, new ConfigurationBuilder(request.configuration()).profile(true).build());

        try (Fetched fetched = fetch(profiled)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
            assertThat(fetched.info().driverProfiles(), hasSize(1));
        }
        freeAndAssertAllFreed(shards);
    }

    /**
     * A profiled query gets the profile of every {@code fetch} driver of the request: {@code task_concurrency} drivers,
     * but no more than full slices of documents.
     */
    public void testProfileListsEveryFetchDriver() throws Exception {
        List<OpenShard> shards = openEveryShard();
        int concurrency = between(1, 16);
        FetchRequest request = withTaskConcurrency(request(shards, allNs()), concurrency);
        FetchRequest profiled = withConfiguration(request, new ConfigurationBuilder(request.configuration()).profile(true).build());

        try (Fetched fetched = fetch(profiled)) {
            List<DriverProfile> profiles = fetched.info().driverProfiles();
            assertThat(profiles, hasSize(Math.min(Math.ceilDiv(DOCS, FetchSliceQueue.SLICE_DOCS), concurrency)));
            for (DriverProfile profile : profiles) {
                assertThat(profile.description(), equalTo(FetchService.DESCRIPTION));
            }
            assertThat(fetched.info().planProfiles(), hasSize(1));
        }
        freeAndAssertAllFreed(shards);
    }

    /**
     * The drivers of a request run through the query scheduler under the id of the query, which is the parent of the
     * request's task, for the shards the request reads. Once the request answered, no slice of those shards is left. The
     * drivers charge their time to the search load of the shards, and the response reports the load of the request.
     */
    public void testDriversRunThroughTheQuerySchedulerAndChargeTheShards() throws Exception {
        List<OpenShard> shards = openEveryShard();
        FetchRequest request = withTaskConcurrency(request(shards, allNs()), between(1, 4));
        CancellableTask task = newTask();
        SetOnce<TaskId> queryId = new SetOnce<>();
        SetOnce<List<QueryScheduler.SearchedShard>> searchedShards = new SetOnce<>();
        FetchDriverExecutors recording = (id, searched, load) -> {
            queryId.set(id);
            searchedShards.set(searched);
            return throughTheQueryScheduler().forRequest(id, searched, load);
        };
        long chargedBefore = chargedTo(shards);

        long reported;
        try (Fetched fetched = fetch(request, task, recording)) {
            assertThat(rows(fetched.pages()), equalTo(expectedRows(shards, request)));
            reported = fetched.info().searchLoad().loadNanos();
        }
        assertThat(queryId.get(), equalTo(task.getParentTaskId()));
        assertThat(
            searchedShards.get().stream().map(searched -> searched.shard().shardId()).toList(),
            containsInAnyOrder(request.shardDocs().stream().map(FetchRequest.ShardDocs::shardId).toArray())
        );
        for (QueryScheduler.SearchedShard searched : searchedShards.get()) {
            assertFalse("a slice of " + searched.shard().shardId() + " is left", searched.hasWork().getAsBoolean());
        }
        assertThat(reported, greaterThan(0L));
        // the search pool charges the rest of the task that opened the shards once it ends
        assertBusy(() -> assertThat(chargedTo(shards) - chargedBefore, greaterThanOrEqualTo(reported)));
        freeAndAssertAllFreed(shards);
    }

    /**
     * Opens a context on every shard the way a data node request does, finds where each document is, and responds, so
     * the contexts stay open for the fetch.
     */
    private List<OpenShard> openEveryShard() throws IOException {
        NodeFetchContexts contexts = newNodeContexts();
        List<SearchContext> opened = openEveryShard(contexts, FETCHED);
        List<OpenShard> shards = new ArrayList<>(opened.size());
        for (SearchContext searchContext : opened) {
            contexts.originOf(searchContext);
            shards.add(new OpenShard(searchContext.shardTarget().getShardId(), searchContext.readerContext().id(), locate(searchContext)));
        }
        endRequest(contexts);
        return shards;
    }

    /**
     * Opens a point in time on {@code index}, the way a query's snapshot does, and finds where each document is in its readers.
     */
    private PointInTime openPointInTime(String index) throws IOException {
        OpenPointInTimeRequest openRequest = new OpenPointInTimeRequest(index).keepAlive(TimeValue.timeValueMinutes(1));
        BytesReference pointInTimeId = client().execute(TransportOpenPointInTimeAction.TYPE, openRequest).actionGet().getPointInTimeId();
        SearchContextId decoded = SearchContextId.decode(getInstanceFromNode(NamedWriteableRegistry.class), pointInTimeId);
        List<OpenShard> shards = new ArrayList<>();
        for (Map.Entry<ShardId, SearchContextIdForNode> shard : decoded.shards().entrySet()) {
            ShardSearchContextId readerId = shard.getValue().getSearchContextId();
            ReaderContext reader = searchService().findReaderContext(readerId, new LookupRequest(), shard.getKey());
            try (Engine.Searcher searcher = reader.acquireSearcher("locate")) {
                shards.add(new OpenShard(shard.getKey(), readerId, locate(searcher.getIndexReader())));
            }
        }
        assertThat(shards, hasSize(SHARDS));
        return new PointInTime(pointInTimeId, shards);
    }

    private void closeAndAssertAllFreed(PointInTime pointInTime) throws Exception {
        client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(pointInTime.id())).actionGet();
        assertAllFreed();
    }

    private static Map<Long, int[]> locate(SearchContext searchContext) throws IOException {
        return locate(searchContext.searcher().getIndexReader());
    }

    private static Map<Long, int[]> locate(IndexReader indexReader) throws IOException {
        Map<Long, int[]> locations = new HashMap<>();
        List<LeafReaderContext> leaves = indexReader.leaves();
        for (int segment = 0; segment < leaves.size(); segment++) {
            LeafReader reader = leaves.get(segment).reader();
            SortedNumericDocValues values = DocValues.getSortedNumeric(reader, "n");
            for (int doc = 0; doc < reader.maxDoc(); doc++) {
                assertTrue(values.advanceExact(doc));
                locations.put(values.nextValue(), new int[] { segment, doc });
            }
        }
        return locations;
    }

    /**
     * Waits until the node holds {@code expected} contexts, once the request freed the ones it should. Idle pools don't
     * prove the frees ran: an idle worker can take the free task straight from the queue of its pool, and for a moment
     * the pool shows neither an active nor a queued task.
     */
    private void awaitActiveContexts(int expected) throws Exception {
        assertBusy(() -> assertThat(searchService().getActiveContexts(), equalTo(expected)));
    }

    /**
     * Waits until the search and generic pools are idle, before a test checks that a request freed nothing. The thread
     * that answered schedules the release on the generic pool, through the executor that frees search contexts. This is
     * best effort: idle pools don't prove the release ran (see {@link #awaitActiveContexts}), so a wrong free can slip
     * past a check that follows. Only a hook in {@link FetchService} would close that gap.
     */
    private void awaitTheRelease() throws Exception {
        ThreadPool threadPool = getInstanceFromNode(ThreadPool.class);
        Set<String> pools = Set.of(ThreadPool.Names.SEARCH, ThreadPool.Names.GENERIC);
        assertBusy(() -> {
            for (ThreadPoolStats.Stats stats : threadPool.stats()) {
                if (pools.contains(stats.name())) {
                    assertThat(stats.name(), stats.active() + stats.queue(), equalTo(0));
                }
            }
        });
    }

    private static List<ShardSearchContextId> contextIds(List<OpenShard> shards) {
        return shards.stream().map(OpenShard::contextId).toList();
    }

    private static List<Long> allNs() {
        List<Long> ns = new ArrayList<>(DOCS);
        for (long n = 0; n < DOCS; n++) {
            ns.add(n);
        }
        return ns;
    }

    private FetchRequest request(List<OpenShard> shards, Collection<Long> ns) {
        return request(shards, ns, Set.of());
    }

    /**
     * A request for the documents with the given {@code n}, the way a coordinator builds it: the shards in any order,
     * the documents of each shard sorted by segment and doc.
     *
     * @param lastReads the contexts the request reads for the last time
     */
    private FetchRequest request(List<OpenShard> shards, Collection<Long> ns, Set<ShardSearchContextId> lastReads) {
        List<FetchRequest.ShardDocs> shardDocs = new ArrayList<>();
        for (OpenShard shard : shards) {
            List<int[]> wanted = new ArrayList<>();
            for (long n : ns) {
                int[] location = shard.segmentAndDocByN().get(n);
                if (location != null) {
                    wanted.add(location);
                }
            }
            if (wanted.isEmpty()) {
                continue;
            }
            wanted.sort((a, b) -> a[0] != b[0] ? Integer.compare(a[0], b[0]) : Integer.compare(a[1], b[1]));
            int[] segments = wanted.stream().mapToInt(l -> l[0]).toArray();
            int[] docs = wanted.stream().mapToInt(l -> l[1]).toArray();
            boolean freeAfterFetch = lastReads.contains(shard.contextId());
            shardDocs.add(new FetchRequest.ShardDocs(shard.shardId(), shard.contextId(), freeAfterFetch, segments, docs));
        }
        return new FetchRequest(
            randomAlphaOfLength(8),
            "",
            new OriginalIndices(new String[] { FETCHED }, IndicesOptions.strictExpandOpen()),
            shuffledList(shardDocs),
            EsqlTestUtils.TEST_CFG,
            List.of(ID, N),
            List.of()
        );
    }

    private static FetchRequest withShards(FetchRequest request, List<FetchRequest.ShardDocs> shards) {
        return copy(request, request.indices(), shards, request.configuration());
    }

    private static FetchRequest withConfiguration(FetchRequest request, Configuration configuration) {
        return copy(request, request.indices(), request.shardDocs(), configuration);
    }

    private static FetchRequest withTaskConcurrency(FetchRequest request, int taskConcurrency) {
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency).build());
        return withConfiguration(request, new ConfigurationBuilder(request.configuration()).pragmas(pragmas).build());
    }

    private static FetchRequest withIndices(FetchRequest request, String... indices) {
        return copy(request, indices, request.shardDocs(), request.configuration());
    }

    private static FetchRequest copy(
        FetchRequest request,
        String[] indices,
        List<FetchRequest.ShardDocs> shards,
        Configuration configuration
    ) {
        return new FetchRequest(
            request.sessionId(),
            request.clusterAlias(),
            new OriginalIndices(indices, request.indicesOptions()),
            shards,
            configuration,
            request.attributes(),
            request.computed()
        );
    }

    /**
     * The rows the request asks for, in its order: the shards as listed, the documents of each shard as listed.
     */
    private static List<Tuple<String, Long>> expectedRows(List<OpenShard> shards, FetchRequest request) {
        List<Tuple<String, Long>> rows = new ArrayList<>();
        for (FetchRequest.ShardDocs shardDocs : request.shardDocs()) {
            OpenShard shard = shards.stream().filter(s -> s.shardId().equals(shardDocs.shardId())).findFirst().orElseThrow();
            for (int i = 0; i < shardDocs.docCount(); i++) {
                int segment = shardDocs.segments()[i];
                int doc = shardDocs.docs()[i];
                long n = shard.segmentAndDocByN()
                    .entrySet()
                    .stream()
                    .filter(e -> e.getValue()[0] == segment && e.getValue()[1] == doc)
                    .findFirst()
                    .orElseThrow()
                    .getKey();
                rows.add(Tuple.tuple("doc-" + n, n));
            }
        }
        return rows;
    }

    private static List<Tuple<String, Long>> rows(List<Page> pages) {
        List<Tuple<String, Long>> rows = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        for (Page page : pages) {
            BytesRefBlock ids = page.getBlock(0);
            LongBlock ns = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                rows.add(
                    Tuple.tuple(ids.getBytesRef(ids.getFirstValueIndex(p), scratch).utf8ToString(), ns.getLong(ns.getFirstValueIndex(p)))
                );
            }
        }
        return rows;
    }

    private Fetched fetch(FetchRequest request) {
        return fetch(request, newTask());
    }

    private Fetched fetch(FetchRequest request, CancellableTask task) {
        return fetch(request, task, throughTheQueryScheduler());
    }

    private Fetched fetch(FetchRequest request, CancellableTask task, FetchDriverExecutors driverExecutors) {
        return fetch(request, task, driverExecutors, PlannerSettings.DEFAULTS);
    }

    /**
     * Runs the request on the search pool, where the transport layer runs fetch requests.
     *
     * @param driverExecutors run the drivers of the request
     */
    private Fetched fetch(
        FetchRequest request,
        CancellableTask task,
        FetchDriverExecutors driverExecutors,
        PlannerSettings plannerSettings
    ) {
        PlainActionFuture<Fetched> future = new PlainActionFuture<>();
        start(request, task, driverExecutors, plannerSettings, true, future);
        return future.actionGet(TimeValue.timeValueSeconds(30));
    }

    /**
     * Runs the request on the search pool, where the transport layer runs fetch requests.
     *
     * @param driverExecutors  run the drivers of the request
     * @param peakMemoryHeader whether the coordinator that sent the request knows the peak memory header
     */
    private void start(
        FetchRequest request,
        CancellableTask task,
        FetchDriverExecutors driverExecutors,
        PlannerSettings plannerSettings,
        boolean peakMemoryHeader,
        ActionListener<Fetched> listener
    ) {
        ThreadPool threadPool = getInstanceFromNode(ThreadPool.class);
        FetchService service = new FetchService(
            getInstanceFromNode(TransportService.class),
            getInstanceFromNode(ClusterService.class),
            getInstanceFromNode(ProjectResolver.class),
            getInstanceFromNode(IndexNameExpressionResolver.class),
            searchService(),
            getInstanceFromNode(BigArrays.class),
            blockFactory,
            () -> plannerSettings,
            () -> EsqlFlags.DEFAULTS,
            driverExecutors
        );
        threadPool.executor(ThreadPool.Names.SEARCH)
            .execute(
                () -> service.execute(request, task, peakMemoryHeader, listener.map(r -> new Fetched(r.takePages(), r.completionInfo())))
            );
    }

    /**
     * The slices the node cuts {@code shards} into.
     */
    private static FetchSliceQueue slices(List<FetchRequest.ShardDocs> shards) {
        List<FetchDocsSourceOperator.ShardDocs> docs = new ArrayList<>(shards.size());
        for (int position = 0; position < shards.size(); position++) {
            docs.add(new FetchDocsSourceOperator.ShardDocs(position, shards.get(position).segments(), shards.get(position).docs()));
        }
        return FetchSliceQueue.create(docs);
    }

    /**
     * The node of these tests has no worker pool of ES|QL, so the drivers run on the generic pool.
     */
    private ComputeExecutor computeExecutor() {
        ThreadPool threadPool = getInstanceFromNode(ThreadPool.class);
        return new ComputeExecutor(threadPool.generic(), threadPool.getThreadContext());
    }

    /**
     * Runs the drivers of each request through the query scheduler of the node, like a data node does.
     */
    private FetchDriverExecutors throughTheQueryScheduler() {
        return (queryId, shards, load) -> new QueryDriverExecutor(
            searchService().queryScheduler(),
            computeExecutor(),
            queryId,
            shards,
            load
        );
    }

    /**
     * The search load charged to the shards of {@code shards} so far.
     */
    private long chargedTo(List<OpenShard> shards) {
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        long charged = 0;
        for (OpenShard shard : shards) {
            charged += indicesService.indexServiceSafe(shard.shardId().getIndex())
                .getShard(shard.shardId().id())
                .shardSearchStats()
                .totalSearchLoadNanos();
        }
        return charged;
    }

    /**
     * Holds the first task of each of {@code drivers} drivers until all of them run, for ten seconds at most. A driver
     * submits its next task only once its first ran, so the first {@code drivers} tasks are the first task of each.
     */
    private static final class AllDriversAtOnce implements DriverExecutor {
        private final int drivers;
        private final DriverExecutor delegate;
        private final CountDownLatch running;
        private final AtomicInteger submitted = new AtomicInteger();
        private final AtomicBoolean waitedInVain = new AtomicBoolean();

        AllDriversAtOnce(int drivers, DriverExecutor delegate) {
            this.drivers = drivers;
            this.delegate = delegate;
            this.running = new CountDownLatch(drivers);
        }

        @Override
        public void execute(Runnable task) {
            if (submitted.getAndIncrement() >= drivers) {
                delegate.execute(task);
                return;
            }
            delegate.execute(() -> {
                running.countDown();
                try {
                    if (running.await(10, TimeUnit.SECONDS) == false) {
                        waitedInVain.set(true);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    waitedInVain.set(true);
                }
                task.run();
            });
        }

        @Override
        public void executeResumed(AbstractRunnable task) {
            delegate.executeResumed(task);
        }

        boolean waitedInVain() {
            return waitedInVain.get();
        }
    }

    private static CancellableTask newTask() {
        return new CancellableTask(
            randomNonNegativeLong(),
            "transport",
            FetchService.FETCH_ACTION_NAME,
            "",
            new TaskId("coordinator", randomNonNegativeLong()),
            Map.of()
        );
    }

    private void freeAndAssertAllFreed(List<OpenShard> shards) throws Exception {
        for (OpenShard shard : shards) {
            searchService().freeReaderContext(shard.contextId());
        }
        assertAllFreed();
    }

    private static Attribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    /**
     * Opens an index with {@link #READ_ONLY_ENGINE} on the {@link ReadOnlyEngine}, the engine of frozen and searchable
     * snapshot indices. Only such an engine names the segments of its readers in their ids, so only on such an engine a
     * node reopens a reader it no longer holds. An index is written first and switched after, by closing and opening it.
     */
    public static class ReadOnlyEnginePlugin extends Plugin implements EnginePlugin {
        static final Setting<Boolean> READ_ONLY_ENGINE = Setting.boolSetting(
            "index.fetch_service_tests.read_only_engine",
            false,
            Setting.Property.IndexScope
        );

        @Override
        public List<Setting<?>> getSettings() {
            return List.of(READ_ONLY_ENGINE);
        }

        @Override
        public Optional<EngineFactory> getEngineFactory(IndexSettings indexSettings) {
            if (READ_ONLY_ENGINE.get(indexSettings.getSettings()) == false) {
                return Optional.empty();
            }
            return Optional.of(config -> new ReadOnlyEngine(config, null, null, true, Function.identity(), true, true));
        }
    }
}
