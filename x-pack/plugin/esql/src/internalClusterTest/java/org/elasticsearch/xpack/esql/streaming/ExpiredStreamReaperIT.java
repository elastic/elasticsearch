/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.admin.indices.refresh.RefreshAction;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.aggregations.MultiBucketConsumerService;
import org.elasticsearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.esql.streaming.ExpiredStreamReaper.Result;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/** What a run of {@link ExpiredStreamReaper} removes from the real stream system index. Each test starts the runs itself. */
public class ExpiredStreamReaperIT extends AbstractStoredStreamIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        return plugins;
    }

    /** A replica that starts during a run would show what the run has deleted before the next refresh does. */
    @Override
    protected Writer createStream(StreamId id) {
        Writer writer = super.createStream(id);
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        return writer;
    }

    public void testNothingStored() {
        assertThat(run(reaper()), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testRemovesExpiredStreamsAndLeavesTheOthers() {
        List<String> expired = new ArrayList<>();
        List<String> live = new ArrayList<>();
        int expiredCount = between(1, 4);
        for (int i = 0; i < expiredCount; i++) {
            expired.add(expiredStream(between(0, 10)));
        }
        int liveCount = between(1, 4);
        for (int i = 0; i < liveCount; i++) {
            live.add(completedStream(between(0, 10)));
        }

        assertThat(run(reaper()), equalTo(new Result(expired.size(), expired.size(), 0, 0)));

        for (String id : expired) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        for (String id : live) {
            assertThat(metadata(id), notNullValue());
        }
        assertThat(run(reaper()), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testRemovesStreamsOfEveryFinalStatus() {
        Writer failed = createStream(streamId(randomNonNegativeLong())).append(3).fail(new ElasticsearchException("failed"));
        Writer canceled = createStream(streamId(randomNonNegativeLong())).append(3).cancel();
        Writer complete = createStream(streamId(randomNonNegativeLong())).complete();
        long now = System.currentTimeMillis();
        setExpiration(failed.id, 0);
        setExpiration(canceled.id, now);
        setExpiration(complete.id, now - 1);

        assertThat(run(reaper(storeClient(), now + 1)), equalTo(new Result(3, 3, 0, 0)));

        for (Writer writer : List.of(failed, canceled, complete)) {
            assertThat(storedDocuments(writer.id), equalTo(0L));
        }
    }

    public void testStreamIsLeftUntilItExpires() {
        String id = completedStream(between(1, 3));
        long expiration = System.currentTimeMillis();
        setExpiration(id, expiration);

        // a read at its expiration time still finds the stream, see StreamSearchSecurity
        assertThat(run(reaper(storeClient(), expiration)), equalTo(new Result(0, 0, 0, 0)));
        assertThat(metadata(id), notNullValue());
        assertThat(pageExists(id, 0), is(true));

        assertThat(run(reaper(storeClient(), expiration + 1)), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testStreamExtendedSinceTheSearchSawItIsKept() {
        String id = expiredStream(between(1, 3));
        // a replica that starts after the extension does not see the stream as expired
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        // the search sees the stream as expired from here on
        indicesAdmin().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
        setExpiration(id, farFuture());
        long stored = 1 + metadata(id).completionInfo().pages();
        BroadcastResponse missedAShard = new BroadcastResponse(6, 5, 0, List.of());
        Client client = answeringRefreshes(missedAShard);

        assertThat(run(reaper(client, System.currentTimeMillis())), equalTo(new Result(1, 0, 1, 0)));

        assertThat(metadata(id), notNullValue());
        assertThat("the metadata and every page", storedDocuments(id), equalTo(stored));
    }

    public void testStreamExtendedBeforeTheTombstoneIsKept() {
        String id = expiredByTheClock(between(1, 3));
        long stored = 1 + metadata(id).completionInfo().pages();
        AtomicBoolean extend = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest && extend.compareAndSet(true, false)) {
                    // the update blocks, which the thread that answered the read must not do
                    threadPool().generic().execute(ActionRunnable.wrap(listener, l -> {
                        setExpiration(id, farFuture());
                        super.doExecute(action, request, l);
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));

        assertThat("the stream was extended", extend.get(), is(false));
        assertThat("the metadata and every page", storedDocuments(id), equalTo(stored));
        assertThat("it has not expired any more", run(reaper), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testExtensionAfterTheTombstoneFails() {
        String id = expiredByTheClock(between(1, 3));
        SystemIndexStreamReader.StoredStream found = safeAwait(l -> new SystemIndexStreamReader(storeClient()).getStoredStream(id, l));
        AtomicBoolean fail = new AtomicBoolean(true);
        // keeps the stream, with its tombstone
        ExpiredStreamReaper reaper = reaper(failing(TransportBulkAction.TYPE, fail), System.currentTimeMillis());
        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));

        Exception e = safeAwaitFailure(
            Boolean.class,
            l -> SystemIndexStreamWriter.updateExpiration(
                storeClient(),
                id,
                Instant.ofEpochMilli(farFuture()),
                found.seqNo(),
                found.primaryTerm(),
                l
            )
        );
        assertThat(ExceptionsHelper.unwrapCause(e), instanceOf(VersionConflictEngineException.class));
        assertThat(metadata(id).expiration(), equalTo(Instant.EPOCH));

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    /** The replica may not have the tombstone yet, and only another write waits for it. */
    public void testTombstoneIsWrittenAgainBeforeThePagesAreDeleted() {
        String id = completedStream(between(1, 3));
        setExpiration(id, 0);
        List<String> steps = new CopyOnWriteArrayList<>();
        Client client = new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof UpdateRequest) {
                    super.doExecute(action, request, listener.delegateFailure((l, response) -> {
                        steps.add("tombstone " + ((UpdateResponse) response).getResult());
                        l.onResponse(response);
                    }));
                } else {
                    if (request instanceof BulkRequest) {
                        steps.add("delete of the pages sent");
                    }
                    super.doExecute(action, request, listener);
                }
            }
        };

        assertThat(run(reaper(client, System.currentTimeMillis())), equalTo(new Result(1, 1, 0, 0)));

        assertThat(steps, equalTo(List.of("tombstone UPDATED", "delete of the pages sent")));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testFinishesFailedDelete() {
        String id = completedStream(between(1, 10));
        Client failingBulks = failing(TransportBulkAction.TYPE, new AtomicBoolean(true));
        safeAwaitFailure(Boolean.class, l -> new SystemIndexStreamDeleter(failingBulks).delete(id, false, l));
        assertThat(metadata(id).expiration().toEpochMilli(), equalTo(0L));
        assertThat(safeAwait((ActionListener<Boolean> l) -> new SystemIndexStreamDeleter(storeClient()).delete(id, false, l)), is(false));
        assertThat(pageExists(id, 0), is(true));

        assertThat(run(reaper()), equalTo(new Result(1, 1, 0, 0)));

        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testRemovesExpiredRunningStream() {
        int pages = between(0, 10);
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        for (int p = 0; p < pages; p++) {
            writer.append(between(1, 5));
        }
        String live = createStream(streamId(randomNonNegativeLong())).append(1).id;
        setExpiration(writer.id, 0);

        assertThat(run(reaper()), equalTo(new Result(1, 1, 0, 0)));

        assertThat(storedDocuments(writer.id), equalTo(0L));
        assertThat("the metadata and one page", storedDocuments(live), equalTo(2L));
    }

    public void testPagesStoredAfterTheRemovalOfTheirStreamAreSwept() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(writer.id, 0);
        ExpiredStreamReaper reaper = reaper();
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));

        for (int i = 0; i < 2; i++) {
            int pages = between(1, 3);
            for (int p = 0; p < pages; p++) {
                writer.append(1);
            }
            assertThat(storedDocuments(writer.id), equalTo((long) pages));
            assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0, 1)));
            assertThat(storedDocuments(writer.id), equalTo(0L));
        }
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testPagesPastTheCountOfAStreamAreSweptByTheNextRun() {
        String id = expiredStream(2);
        copyPage(id, 1, 2);
        copyPage(id, 1, 5);
        ExpiredStreamReaper reaper = reaper();

        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat("the two pages past the count", storedDocuments(id), equalTo(2L));

        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0, 1)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testSweepsEveryStreamWithoutMetadataAndLeavesTheOthers() {
        for (IntSupplier maxBuckets : everyKindOfSweep()) {
            int count = between(3, 8);
            List<String> withoutMetadata = new ArrayList<>();
            List<String> live = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                withoutMetadata.add(streamWithoutMetadata(between(1, 3)));
                live.add(randomBoolean() ? completedStream(between(0, 2)) : createStream(streamId(randomNonNegativeLong())).id);
            }
            // its first page is gone too
            storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, pageId(withoutMetadata.getFirst(), 0))
                .setRouting(withoutMetadata.getFirst())
                .get();
            withoutMetadata.add(streamWithoutMetadata(1));
            String expired = expiredStream(1);
            List<Long> stored = live.stream().map(this::storedDocuments).toList();
            long expectedSwept = withoutMetadata.stream().filter(id -> storedDocuments(id) > 0).count();

            Result result = run(
                new ExpiredStreamReaper(
                    "the test",
                    storeClient(),
                    () -> false,
                    System::currentTimeMillis,
                    maxBuckets,
                    StreamMetrics.NOOP,
                    2,
                    between(1, 3),
                    100
                )
            );

            assertThat(result, equalTo(new Result(1, 1, 0, 0, (int) expectedSwept)));
            assertThat(storedDocuments(expired), equalTo(0L));
            for (String id : withoutMetadata) {
                assertThat(storedDocuments(id), equalTo(0L));
            }
            assertThat(live.stream().map(this::storedDocuments).toList(), equalTo(stored));
        }
    }

    /** Each stream has at least as many documents as a search asks for, so a search in order sees one stream at a time. */
    public void testSweepSkipsTheRestOfEachStream() {
        int size = between(1, 3);
        List<String> live = List.of(
            completedStream(between(size, 5)),
            completedStream(between(size, 5)),
            completedStream(between(size, 5))
        );
        List<Long> stored = live.stream().map(this::storedDocuments).toList();
        for (boolean aggregate : new boolean[] { true, false }) {
            List<String> withoutMetadata = List.of(streamWithoutMetadata(between(size, 5)), streamWithoutMetadata(between(size, 5)));
            AtomicInteger searches = new AtomicInteger();
            Client client = beforeEachSweep(request -> searches.incrementAndGet());

            Result result = run(
                new ExpiredStreamReaper(
                    "the test",
                    client,
                    () -> false,
                    System::currentTimeMillis,
                    () -> aggregate ? maxBuckets() : 0,
                    StreamMetrics.NOOP,
                    2,
                    size,
                    ExpiredStreamReaper.MAX_STREAMS_PER_RUN
                )
            );

            assertThat(result, equalTo(new Result(0, 0, 0, 0, 2)));
            int streams = live.size() + withoutMetadata.size();
            assertThat("aggregate: " + aggregate, searches.get(), equalTo(aggregate ? streams / size + 1 : streams + 1));
            for (String id : withoutMetadata) {
                assertThat(storedDocuments(id), equalTo(0L));
            }
            assertThat(live.stream().map(this::storedDocuments).toList(), equalTo(stored));
        }
    }

    public void testSweepGoesOnWithASmallerSizeAfterACircuitBreaker() {
        // one document each, so that both kinds of search see as many streams
        String live = completedStream(0);
        copyMetadata(live, 300);
        for (boolean aggregate : new boolean[] { true, false }) {
            List<String> withoutMetadata = List.of(streamWithoutMetadata(1), streamWithoutMetadata(1), streamWithoutMetadata(1));
            List<Integer> sizes = new CopyOnWriteArrayList<>();
            Client client = beforeEachSweep(request -> {
                sizes.add(sweepSize(request));
                if (sizes.size() == 2) {
                    throw circuitBreakerOfAShard();
                }
            });

            Result result = run(
                new ExpiredStreamReaper(
                    "the test",
                    client,
                    () -> false,
                    System::currentTimeMillis,
                    () -> aggregate ? maxBuckets() : 0,
                    StreamMetrics.NOOP,
                    2,
                    150,
                    ExpiredStreamReaper.MAX_STREAMS_PER_RUN
                )
            );

            assertThat(result, equalTo(new Result(0, 0, 0, 0, 3)));
            // 304 streams: 150, the breaker, 100 and the last 54
            assertThat("aggregate: " + aggregate, sizes, equalTo(List.of(150, 150, 100, 100)));
            for (String id : withoutMetadata) {
                assertThat(storedDocuments(id), equalTo(0L));
            }
            assertThat("the metadata of the live streams", allDocuments(), equalTo(301L));
        }
    }

    public void testOnlyLiveStreamsAreLeft() {
        List<String> gone = new ArrayList<>();
        Map<String, Long> live = new HashMap<>();
        for (boolean expired : new boolean[] { true, false }) {
            List<String> ids = new ArrayList<>();
            for (StreamMetadata.Status status : StreamMetadata.Status.values()) {
                for (int pages : new int[] { 0, between(1, 4) }) {
                    ids.add(streamWithStatus(status, pages));
                }
                // some of its pages are gone, as after a run that failed
                String inPart = streamWithStatus(status, 3);
                storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, pageId(inPart, between(0, 2))).setRouting(inPart).get();
                ids.add(inPart);
                // it has pages that its metadata does not know of
                String pastTheCount = streamWithStatus(status, 2);
                copyPage(pastTheCount, 1, 2);
                copyPage(pastTheCount, 1, between(3, 1000));
                ids.add(pastTheCount);
            }
            for (String id : ids) {
                if (expired) {
                    setExpiration(id, randomBoolean() ? 0 : System.currentTimeMillis() - 1);
                    gone.add(id);
                } else {
                    live.put(id, storedDocuments(id));
                }
            }
        }
        for (StreamMetadata.Status status : StreamMetadata.Status.values()) {
            String id = streamWithStatus(status, between(1, 4));
            storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, id).setRouting(id).get();
            gone.add(id);
        }
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            storeClient(),
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            new StreamMetrics(registry)
        );

        int statuses = StreamMetadata.Status.values().length;
        assertThat(run(reaper), equalTo(new Result(4 * statuses, 4 * statuses, 0, 0, statuses)));
        // a running stream has no count: its pages were all found by the first run
        assertThat("the pages past the count", run(reaper), equalTo(new Result(0, 0, 0, 0, statuses - 1)));
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));

        for (String id : gone) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        live.forEach((id, documents) -> assertThat(storedDocuments(id), equalTo(documents)));
        assertThat("nothing else is stored", allDocuments(), equalTo(live.values().stream().mapToLong(Long::longValue).sum()));
        assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(4L * statuses));
        assertThat(counted(registry, StreamMetrics.REAPER_SWEPT_TOTAL), equalTo(2L * statuses - 1));
        assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo(0L));
    }

    public void testMetadataWithoutPagesIsRemoved() {
        List<String> ids = List.of(
            createStream(streamId(randomNonNegativeLong())).complete().id,
            createStream(streamId(randomNonNegativeLong())).fail(new ElasticsearchException("failed")).id,
            createStream(streamId(randomNonNegativeLong())).cancel().id,
            createStream(streamId(randomNonNegativeLong())).id
        );
        for (String id : ids) {
            setExpiration(id, 0);
        }

        assertThat(run(reaper()), equalTo(new Result(4, 4, 0, 0)));

        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    public void testStreamWhosePagesAreGoneInPartIsRemoved() {
        Writer finished = createStream(streamId(randomNonNegativeLong())).append(1).append(1).append(1);
        finished.complete();
        Writer running = createStream(streamId(randomNonNegativeLong())).append(1).append(1).append(1);
        for (String id : List.of(finished.id, running.id)) {
            setExpiration(id, 0);
            storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, pageId(id, between(0, 2))).setRouting(id).get();
        }

        assertThat(run(reaper()), equalTo(new Result(2, 2, 0, 0)));

        assertThat(storedDocuments(finished.id), equalTo(0L));
        assertThat(storedDocuments(running.id), equalTo(0L));
    }

    public void testStreamWhoseMetadataTheSweepDoesNotSeeYetIsLeft() throws IOException {
        String id = completedStream(2);
        StreamMetadata metadata = metadata(id);
        storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, id).setRouting(id).get();
        indicesAdmin().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
        storeClient().index(StreamMetadataDocument.indexRequest(metadata)).actionGet(SAFE_AWAIT_TIMEOUT);
        AtomicInteger gets = new AtomicInteger();
        // the run does not refresh
        Client client = new FilterClient(answeringRefreshes(new BroadcastResponse(6, 5, 0, List.of()))) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof GetRequest) {
                    gets.incrementAndGet();
                }
                super.doExecute(action, request, listener);
            }
        };

        assertThat(run(reaper(client, System.currentTimeMillis())), equalTo(new Result(0, 0, 0, 0)));

        assertThat("the sweep looked for the metadata", gets.get(), equalTo(1));
        assertThat("the metadata and two pages", storedDocuments(id), equalTo(3L));
    }

    public void testSweepThatDoesNotFindTheIndexLeavesThePages() {
        String id = streamWithoutMetadata(2);
        AtomicBoolean fail = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof GetRequest && fail.get()) {
                    listener.onFailure(new IndexNotFoundException(EsqlStreamResultsIndexDescriptor.INDEX));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 1)));
        assertThat(storedDocuments(id), equalTo(2L));

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0, 1)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testSweepThatDoesNotReadEveryShardFailsAndRemovesNothing() {
        List<String> withoutMetadata = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            withoutMetadata.add(streamWithoutMetadata(2));
        }
        String expired = expiredStream(1);
        ShardId failing = new ShardId(resolveIndex(EsqlStreamResultsIndexDescriptor.INDEX), between(0, 5));
        // one request for each shard
        updateClusterSettings(Settings.builder().put(SearchService.BATCHED_QUERY_PHASE.getKey(), false));
        try {
            for (IntSupplier maxBuckets : List.<IntSupplier>of(ExpiredStreamReaperIT::maxBuckets, () -> 0)) {
                ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
                    @Override
                    protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        if (isSweep(request)) {
                            failSearches(failing);
                        }
                        super.doExecute(action, request, listener);
                    }
                }, () -> false, System::currentTimeMillis, maxBuckets, StreamMetrics.NOOP);
                Exception e = safeAwaitFailure(Result.class, reaper::runOnce);
                assertThat(ExceptionsHelper.stackTrace(e), containsString("simulated failure of a shard"));
                clearTransportRules();
            }
        } finally {
            clearTransportRules();
            updateClusterSettings(Settings.builder().putNull(SearchService.BATCHED_QUERY_PHASE.getKey()));
        }
        assertThat("the expired streams come first", storedDocuments(expired), equalTo(0L));
        for (String id : withoutMetadata) {
            assertThat(storedDocuments(id), equalTo(2L));
        }

        assertThat(run(reaper()), equalTo(new Result(0, 0, 0, 0, 10)));
    }

    public void testSweepAsksForLessWhenItHitsACircuitBreaker() {
        for (IntSupplier maxBuckets : List.<IntSupplier>of(ExpiredStreamReaperIT::maxBuckets, () -> 0)) {
            List<String> ids = List.of(streamWithoutMetadata(1), streamWithoutMetadata(2), streamWithoutMetadata(1));
            AtomicInteger mostThatWorks = new AtomicInteger(99);
            List<Integer> sizes = new CopyOnWriteArrayList<>();
            ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (isSweep(request)) {
                        int size = sweepSize((SearchRequest) request);
                        sizes.add(size);
                        if (size > mostThatWorks.get()) {
                            listener.onFailure(circuitBreakerOfAShard());
                            return;
                        }
                    }
                    super.doExecute(action, request, listener);
                }
            }, () -> false, System::currentTimeMillis, maxBuckets, StreamMetrics.NOOP);

            Exception e = safeAwaitFailure(Result.class, reaper::runOnce);
            assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
            assertThat(sizes, equalTo(List.of(10_000, 1_000, 100)));
            assertThat(ids.stream().mapToLong(this::storedDocuments).sum(), equalTo(4L));

            sizes.clear();
            mostThatWorks.set(1_000);
            assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0, 3)));
            assertThat("the next run starts with the full size again", sizes, equalTo(List.of(10_000, 1_000)));
            assertThat(ids.stream().mapToLong(this::storedDocuments).sum(), equalTo(0L));
        }
    }

    public void testSweepEndsAfterAsManyStreamsAsTheLimitOfTheRun() {
        int limit = between(1, 3);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < limit + 2; i++) {
            ids.add(streamWithoutMetadata(1));
        }
        for (boolean fail : new boolean[] { true, false }) {
            ExpiredStreamReaper reaper = new ExpiredStreamReaper(
                "the test",
                failing(TransportBulkAction.TYPE, new AtomicBoolean(fail)),
                () -> false,
                System::currentTimeMillis,
                bucketsOrNone(),
                StreamMetrics.NOOP,
                2,
                between(1, 5),
                limit
            );
            assertThat(run(reaper), equalTo(fail ? new Result(0, 0, 0, limit) : new Result(0, 0, 0, 0, limit)));
            assertThat(ids.stream().filter(id -> storedDocuments(id) > 0).count(), equalTo(fail ? limit + 2L : 2L));
        }
    }

    public void testStoppedRunEndsBeforeTheNextStreamOfTheSweep() {
        List<String> ids = List.of(streamWithoutMetadata(1), streamWithoutMetadata(1), streamWithoutMetadata(1));
        AtomicBoolean stopped = new AtomicBoolean(false);
        AtomicInteger searches = new AtomicInteger();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (isSweep(request)) {
                    searches.incrementAndGet();
                } else if (request instanceof BulkRequest) {
                    // stopped while the pages of the first stream are removed
                    stopped.set(true);
                }
                super.doExecute(action, request, listener);
            }
        },
            stopped::get,
            System::currentTimeMillis,
            bucketsOrNone(),
            StreamMetrics.NOOP,
            2,
            between(1, 3),
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0, 1)));
        assertThat(searches.get(), equalTo(1));
        assertThat(ids.stream().filter(id -> storedDocuments(id) > 0).count(), equalTo(2L));
    }

    public void testStreamThatCannotBeSweptDoesNotStopTheOthers() {
        String failing = streamWithoutMetadata(1);
        List<String> others = List.of(streamWithoutMetadata(1), streamWithoutMetadata(1), streamWithoutMetadata(1));
        AtomicBoolean fail = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (fail.get() && request instanceof BulkRequest bulk && bulk.requests().getFirst().id().equals(pageId(failing, 0))) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 1, 3)));
        for (String id : others) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        assertThat(storedDocuments(failing), equalTo(1L));

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0, 1)));
        assertThat(storedDocuments(failing), equalTo(0L));
    }

    public void testSweepWithLowLimitOfBuckets() {
        int count = between(4, 8);
        List<String> ids = new ArrayList<>();
        try {
            for (int limit : new int[] { 0, between(1, 3) }) {
                for (int i = 0; i < count; i++) {
                    ids.add(streamWithoutMetadata(between(1, 3)));
                }
                updateClusterSettings(Settings.builder().put(MultiBucketConsumerService.MAX_BUCKET_SETTING.getKey(), limit));
                assertThat(run(reaper()), equalTo(new Result(0, 0, 0, 0, count)));
            }
        } finally {
            updateClusterSettings(Settings.builder().putNull(MultiBucketConsumerService.MAX_BUCKET_SETTING.getKey()));
        }
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /** The primary has a write that its replica does not have yet, either the first one of a stream or one with a page. */
    public void testSweepLeavesStreamThatIsBeingStored() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        completedStream(1);
        for (int stored : new int[] { 0, 1 }) {
            AtomicInteger arrived = new AtomicInteger();
            SubscribableListener<Void> release = new SubscribableListener<>();
            AtomicReference<Exception> failure = new AtomicReference<>();
            SystemIndexStreamWriter writer = new SystemIndexStreamWriter(
                storeClient(),
                internalCluster().getInstance(EscfBulkService.class, nodeName),
                internalCluster().getInstance(CircuitBreakerService.class, nodeName).getBreaker(CircuitBreaker.REQUEST),
                TransportVersion.current(),
                failure::set
            );
            String id;
            holdReplicaWrites(stored, arrived, release);
            try {
                id = writer.createStarted(
                    streamId(randomNonNegativeLong()),
                    Instant.ofEpochMilli(farFuture()),
                    ZoneOffset.UTC,
                    columns(),
                    Map.of(),
                    List.of()
                );
                assertBusy(() -> assertThat(arrived.get(), greaterThanOrEqualTo(1)));
                for (int p = 0; p < 2; p++) {
                    try (Page page = new Page(TestBlockFactory.getNonBreakingInstance().newConstantLongBlockWith(p, 1))) {
                        writer.appendPage(p, page);
                    }
                }
                assertBusy(() -> assertThat("a write is held", arrived.get(), equalTo(stored + 1)));

                // often enough for the searches and the gets to reach both copies
                for (int i = 0; i < 20; i++) {
                    int limit = i % 2 == 0 ? 0 : maxBuckets();
                    ExpiredStreamReaper reaper = new ExpiredStreamReaper(
                        "the test",
                        storeClient(),
                        () -> false,
                        System::currentTimeMillis,
                        () -> limit,
                        StreamMetrics.NOOP
                    );
                    assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
                }
            } finally {
                release.onResponse(null);
                clearTransportRules();
            }
            writer.markComplete(false, 10);
            safeAwait((ActionListener<Void> l) -> writer.onFinished(l));
            assertThat(failure.get(), nullValue());
            assertThat("the metadata and two pages", storedDocuments(id), equalTo(3L));
        }
    }

    public void testStackDoesNotGrowWithTheNumberOfStreams() {
        int streams = 20;
        Set<String> expired = new HashSet<>();
        for (int i = 0; i < streams; i++) {
            expired.add(expiredStream(0));
            streamWithoutMetadata(1);
        }
        List<Long> depthsOfTheReap = Collections.synchronizedList(new ArrayList<>());
        List<Long> depthsOfTheSweep = Collections.synchronizedList(new ArrayList<>());
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof GetRequest get) {
                    long depth = StackWalker.getInstance().walk(Stream::count);
                    (expired.contains(get.id()) ? depthsOfTheReap : depthsOfTheSweep).add(depth);
                    listener.onFailure(new IndexNotFoundException(EsqlStreamResultsIndexDescriptor.INDEX));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(streams, 0, streams, streams)));

        for (List<Long> depths : List.of(depthsOfTheReap, depthsOfTheSweep)) {
            assertThat(depths, hasSize(streams));
            assertThat(Collections.max(depths) - Collections.min(depths), lessThan((long) streams));
        }
    }

    public void testRunningStreamWhosePagesCannotBeFoundOrDeletedKeepsItsMetadata() {
        for (boolean search : new boolean[] { true, false }) {
            Writer writer = createStream(streamId(randomNonNegativeLong())).append(2).append(2);
            setExpiration(writer.id, 0);
            AtomicBoolean fail = new AtomicBoolean(true);
            ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (fail.get() && (search ? isPageSearch(request) : request instanceof BulkRequest)) {
                        listener.onFailure(new ElasticsearchException("simulated failure"));
                    } else {
                        super.doExecute(action, request, listener);
                    }
                }
            }, System.currentTimeMillis());

            assertThat("search: " + search, run(reaper), equalTo(new Result(1, 0, 0, 1)));
            assertThat("the metadata and two pages", storedDocuments(writer.id), equalTo(3L));

            fail.set(false);
            assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
            assertThat(storedDocuments(writer.id), equalTo(0L));
        }
    }

    public void testPageSearchThatMayMissPagesKeepsTheMetadata() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(writer.id, 0);
        AtomicReference<UnaryOperator<SearchResponseUtils.SearchResponseBuilder>> change = new AtomicReference<>();
        ExpiredStreamReaper reaper = reaper(changingResponses(ExpiredStreamReaperIT::isPageSearch, change), System.currentTimeMillis());

        ShardSearchFailure failure = new ShardSearchFailure(new ElasticsearchException("simulated failure of a shard"));
        List<UnaryOperator<SearchResponseUtils.SearchResponseBuilder>> answers = List.of(
            response -> response.shards(1, 1, 0).timedOut(true),
            response -> response.shards(1, 0, 0).shardFailures(failure),
            response -> response.shards(1, 0, 0)
        );
        for (var answer : answers) {
            change.set(answer);
            assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
            assertThat("the metadata and two pages", storedDocuments(writer.id), equalTo(3L));
        }

        change.set(null);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    public void testIndexNotFoundWhileDeletingPagesKeepsTheMetadata() {
        String finished = expiredStream(2);
        Writer running = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(running.id, 0);
        AtomicBoolean fail = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (fail.get() && (request instanceof BulkRequest || isPageSearch(request))) {
                    listener.onFailure(new IndexNotFoundException(EsqlStreamResultsIndexDescriptor.INDEX));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(2, 0, 0, 2)));
        assertThat("the metadata and two pages", storedDocuments(finished), equalTo(3L));
        assertThat("the metadata and two pages", storedDocuments(running.id), equalTo(3L));

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(2, 2, 0, 0)));
        assertThat(storedDocuments(finished), equalTo(0L));
        assertThat(storedDocuments(running.id), equalTo(0L));
    }

    public void testIndexDeletedDuringTheRun() {
        expiredStream(1);
        AtomicBoolean deleteIndex = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof BulkRequest && deleteIndex.compareAndSet(true, false)) {
                    // deleting the index blocks, which the thread that answered the search must not do
                    threadPool().generic().execute(ActionRunnable.wrap(listener, l -> {
                        storeClient().admin().indices().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX).get();
                        super.doExecute(action, request, l);
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
        assertThat("the index was deleted", deleteIndex.get(), is(false));
        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
    }

    public void testRemovesRunningStreamAndSweepsWithoutExpensiveQueries() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
        setExpiration(writer.id, 0);
        String withoutMetadata = streamWithoutMetadata(2);

        updateClusterSettings(Settings.builder().put(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey(), false));
        try {
            assertThat(run(reaper()), equalTo(new Result(1, 1, 0, 0, 1)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey()));
        }

        assertThat(storedDocuments(writer.id), equalTo(0L));
        assertThat(storedDocuments(withoutMetadata), equalTo(0L));
    }

    public void testTwoReapersAtOnce() {
        List<String> ids = new ArrayList<>();
        int ended = between(2, 5);
        for (int i = 0; i < ended; i++) {
            ids.add(expiredStream(between(0, 5)));
        }
        int running = between(1, 3);
        for (int i = 0; i < running; i++) {
            Writer writer = createStream(streamId(randomNonNegativeLong())).append(1).append(1);
            setExpiration(writer.id, 0);
            ids.add(writer.id);
            ids.add(streamWithoutMetadata(between(1, 5)));
        }
        String live = completedStream(3);

        PlainActionFuture<Result> firstRun = new PlainActionFuture<>();
        PlainActionFuture<Result> secondRun = new PlainActionFuture<>();
        reaper().runOnce(firstRun);
        reaper().runOnce(secondRun);
        firstRun.actionGet(SAFE_AWAIT_TIMEOUT);
        secondRun.actionGet(SAFE_AWAIT_TIMEOUT);

        // what the two left to each other
        run(reaper());
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        assertThat("the metadata and three pages", storedDocuments(live), equalTo(4L));
    }

    public void testSeveralSearchesAndTheLimitOfARun() {
        int streams = between(6, 12);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < streams; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        int limit = between(3, streams - 1);
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            storeClient(),
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            2,
            between(1, 5),
            limit
        );

        assertThat(run(reaper), equalTo(new Result(limit, limit, 0, 0)));
        int left = streams - limit;
        while (left > 0) {
            int next = Math.min(left, limit);
            assertThat(run(reaper), equalTo(new Result(next, next, 0, 0)));
            left -= next;
        }
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /** A search for 0 streams answers without hits, which are as many as it asked for. The run ends all the same. */
    public void testSearchWithoutHitsEndsTheRun() {
        String id = expiredStream(between(0, 2));
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            storeClient(),
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            0,
            between(1, 5),
            1
        );

        assertThat(run(reaper), equalTo(new Result(0, 0, 0, 0)));
        assertThat(metadata(id), notNullValue());
    }

    /** The run still reaches every stream it can remove, wherever the search order puts it. */
    public void testFailedStreamsDoNotUseUpTheLimitOfARun() {
        int limit = between(3, 5);
        // fewer of each than the limit, so that the run goes through every stream
        List<String> failing = new ArrayList<>();
        List<String> firstPages = new ArrayList<>();
        for (int i = 0; i < limit - 1; i++) {
            String id = expiredStream(between(1, 2));
            failing.add(id);
            firstPages.add(pageId(id, 0));
        }
        List<String> expired = new ArrayList<>();
        for (int i = 0; i < limit - 1; i++) {
            expired.add(expiredStream(between(0, 2)));
        }
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof BulkRequest bulk && firstPages.contains(bulk.requests().getFirst().id())) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, () -> false, System::currentTimeMillis, ExpiredStreamReaperIT::maxBuckets, StreamMetrics.NOOP, 2, between(1, 5), limit);

        assertThat(run(reaper), equalTo(new Result(failing.size() + expired.size(), expired.size(), 0, failing.size())));
        for (String id : expired) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        for (String id : failing) {
            assertThat(metadata(id), notNullValue());
        }
    }

    /** The failed streams have a limit of their own, so that a run in which everything fails ends too. */
    public void testRunEndsAfterAsManyFailedStreamsAsItsLimit() {
        int limit = between(1, 3);
        for (int i = 0; i < limit + 2; i++) {
            expiredStream(between(1, 2));
        }
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            failing(TransportBulkAction.TYPE, new AtomicBoolean(true)),
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            between(1, 5),
            between(1, 5),
            limit
        );

        assertThat(run(reaper), equalTo(new Result(limit, 0, 0, limit)));
    }

    /** A stream that is left after its metadata was read, here one extended since the search saw it, has cost a try. So it counts. */
    public void testStreamsLeftAfterATryCountTowardsTheLimitOfARun() {
        int limit = between(1, 3);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < limit + 2; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        // a replica that starts after the extension does not see the streams as expired
        ensureGreen(EsqlStreamResultsIndexDescriptor.INDEX);
        // the search sees the streams as expired from here on
        indicesAdmin().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
        for (String id : ids) {
            setExpiration(id, farFuture());
        }
        Client client = answeringRefreshes(new BroadcastResponse(6, 5, 0, List.of()));
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            client,
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            between(1, 5),
            between(1, 5),
            limit
        );

        assertThat(run(reaper), equalTo(new Result(limit, 0, limit, 0)));
        for (String id : ids) {
            assertThat(metadata(id), notNullValue());
        }
    }

    public void testRemovesExpiredStreamsWithoutExpensiveQueries() {
        List<String> expired = List.of(expiredStream(1), expiredStream(0), expiredStream(2));
        List<String> live = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            live.add(completedStream(1));
        }
        AtomicInteger searches = new AtomicInteger();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest && isSweep(request) == false) {
                    searches.incrementAndGet();
                }
                super.doExecute(action, request, listener);
            }
        },
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            2,
            between(1, 5),
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        updateClusterSettings(Settings.builder().put(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey(), false));
        try {
            assertThat(run(reaper), equalTo(new Result(3, 3, 0, 0)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey()));
        }

        assertThat("the second search reaches the first stream that has not expired", searches.get(), equalTo(2));
        for (String id : expired) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
        for (String id : live) {
            assertThat("the metadata and one page", storedDocuments(id), equalTo(2L));
        }
    }

    public void testFailingStreamIsLeftForTheNextRun() {
        String failing = expiredStream(between(1, 5));
        List<String> others = List.of(expiredStream(between(1, 5)), expiredStream(0), expiredStream(between(1, 5)));
        AtomicBoolean fail = new AtomicBoolean(true);
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (fail.get() && request instanceof BulkRequest bulk && bulk.requests().getFirst().id().equals(pageId(failing, 0))) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(4, 3, 0, 1)));
        assertThat(metadata(failing), notNullValue());
        for (String id : others) {
            assertThat(storedDocuments(id), equalTo(0L));
        }

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(failing), equalTo(0L));
    }

    public void testUnreadableMetadataIsLeftAndDoesNotStopTheOthers() {
        String unreadable = completedStream(2);
        String other = completedStream(between(0, 3));
        storeClient().update(
            new UpdateRequest(EsqlStreamResultsIndexDescriptor.INDEX, unreadable).routing(unreadable)
                .doc(Map.of(EsqlStreamResultsIndexDescriptor.STREAM_STATUS, "A_STATUS_OF_A_NEWER_NODE"))
        ).actionGet(SAFE_AWAIT_TIMEOUT);
        setExpiration(unreadable, 0);
        setExpiration(other, 0);
        ExpiredStreamReaper reaper = reaper();

        assertThat(run(reaper), equalTo(new Result(2, 1, 0, 1)));
        assertThat(storedDocuments(other), equalTo(0L));

        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
        assertThat("the metadata and two pages", storedDocuments(unreadable), equalTo(3L));
    }

    /** The stream id is missing, or is not the id of the document. */
    public void testMetadataWithoutItsStreamIdIsAFailure() {
        String template = completedStream(0);
        Map<String, Object> source = new HashMap<>(
            storeClient().prepareGet(EsqlStreamResultsIndexDescriptor.INDEX, template).setRouting(template).get().getSourceAsMap()
        );
        source.put(EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD, 0);
        for (String storedId : new String[] { null, template }) {
            if (storedId == null) {
                source.remove(EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD);
            } else {
                source.put(EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD, storedId);
            }
            String damaged = streamId(randomNonNegativeLong()).encoded();
            storeClient().prepareIndex(EsqlStreamResultsIndexDescriptor.INDEX).setId(damaged).setRouting(damaged).setSource(source).get();
            String other = expiredStream(1);

            ExpiredStreamReaper reaper = reaper();
            assertThat("stored id " + storedId, run(reaper), equalTo(new Result(2, 1, 0, 1)));
            assertThat(storedDocuments(other), equalTo(0L));
            assertThat(metadata(template), notNullValue());

            storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, damaged).setRouting(damaged).get();
        }
    }

    public void testFailureOfTheRunCarriesTheFirstFailureOfAStream() {
        expiredStream(1);
        expiredStream(1);
        AtomicInteger searches = new AtomicInteger();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof BulkRequest) {
                    listener.onFailure(new ElasticsearchException("simulated failure of a stream"));
                } else if (request instanceof SearchRequest && searches.incrementAndGet() == 2) {
                    listener.onFailure(new ElasticsearchException("simulated failure of the run"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        },
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            1,
            between(1, 5),
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        Exception failure = safeAwaitFailure(Result.class, reaper::runOnce);
        assertThat(failure.getMessage(), equalTo("simulated failure of the run"));
        assertThat(failure.getSuppressed().length, equalTo(1));
        assertThat(failure.getSuppressed()[0].getCause().getMessage(), equalTo("simulated failure of a stream"));
    }

    public void testRunAfterTheMetadataCouldNotBeDeleted() {
        String id = expiredStream(between(1, 5));
        AtomicBoolean fail = new AtomicBoolean(true);
        Exception failure = new ElasticsearchException("simulated failure of the delete of the metadata");
        ExpiredStreamReaper reaper = reaper(failingDeletes(fail, failure), System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 0, 1)));
        assertThat(pageExists(id, 0), is(false));
        assertThat(metadata(id), notNullValue());

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testIndexNotFoundForTheMetadataIsNotARemoval() {
        String id = expiredStream(between(0, 5));
        AtomicBoolean fail = new AtomicBoolean(true);
        Exception failure = new IndexNotFoundException(EsqlStreamResultsIndexDescriptor.INDEX);
        ExpiredStreamReaper reaper = reaper(failingDeletes(fail, failure), System.currentTimeMillis());

        assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        assertThat(metadata(id), notNullValue());

        fail.set(false);
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    public void testStoppedRunEndsBeforeTheNextSearch() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        AtomicBoolean stopped = new AtomicBoolean(false);
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest) {
                    // stopped while the first search is on its way
                    stopped.set(true);
                }
                super.doExecute(action, request, listener);
            }
        },
            stopped::get,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            2,
            between(1, 5),
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        assertThat(run(reaper), equalTo(new Result(2, 2, 0, 0)));

        long left = ids.stream().filter(id -> metadata(id) != null).count();
        assertThat(left, equalTo(3L));
    }

    /** One warning for each run with failures, whether one stream failed or several. */
    public void testCountsAndWarnsAboutFailures() {
        for (int failing : List.of(1, between(2, 4))) {
            List<String> firstPages = new ArrayList<>();
            for (int i = 0; i < failing; i++) {
                firstPages.add(pageId(expiredStream(between(1, 5)), 0));
            }
            String other = expiredStream(between(0, 5));
            AtomicBoolean fail = new AtomicBoolean(true);
            RecordingMeterRegistry registry = new RecordingMeterRegistry();
            ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
                @Override
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (fail.get() && request instanceof BulkRequest bulk && firstPages.contains(bulk.requests().getFirst().id())) {
                        listener.onFailure(new ElasticsearchException("simulated failure of a bulk of pages"));
                    } else {
                        super.doExecute(action, request, listener);
                    }
                }
            }, () -> false, System::currentTimeMillis, ExpiredStreamReaperIT::maxBuckets, new StreamMetrics(registry));

            MockLog.assertThatLogger(
                () -> assertThat(run(reaper), equalTo(new Result(failing + 1, 1, 0, failing))),
                ExpiredStreamReaper.class,
                new MockLog.SeenEventExpectation(
                    "the failures of the run",
                    ExpiredStreamReaper.class.getCanonicalName(),
                    Level.WARN,
                    "failed to remove [" + failing + "] expired streams of the test*"
                ),
                new MockLog.LoggingExpectation() {
                    private final AtomicInteger warnings = new AtomicInteger();

                    @Override
                    public void match(LogEvent event) {
                        if (event.getLevel() == Level.WARN) {
                            warnings.incrementAndGet();
                        }
                    }

                    @Override
                    public void assertMatched() {
                        assertThat("one warning for the run, and none for each stream", warnings.get(), equalTo(1));
                    }
                }
            );
            assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(1L));
            assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo((long) failing));
            assertThat(storedDocuments(other), equalTo(0L));

            fail.set(false);
            MockLog.assertThatLogger(
                () -> assertThat(run(reaper), equalTo(new Result(failing, failing, 0, 0))),
                ExpiredStreamReaper.class,
                new MockLog.UnseenEventExpectation("no warning", ExpiredStreamReaper.class.getCanonicalName(), Level.WARN, "*")
            );
            assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(1L + failing));
            assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo((long) failing));
        }
    }

    /** {@link ExpiredStreamReaper#run} removes the streams, and completes only once it has. */
    public void testRunCompletesOnceTheStreamsAreRemoved() {
        String id = expiredStream(between(1, 3));
        PlainActionFuture<Runnable> deleteOfTheMetadata = new PlainActionFuture<>();
        ExpiredStreamReaper reaper = reaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof DeleteRequest) {
                    // the last step of the run, held back until the test lets it go
                    deleteOfTheMetadata.onResponse(() -> super.doExecute(action, request, listener));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        }, System.currentTimeMillis());
        PlainActionFuture<Void> completed = new PlainActionFuture<>();

        reaper.run(completed);

        Runnable delete = safeGet(deleteOfTheMetadata);
        assertThat("the pages are gone", pageExists(id, 0), is(false));
        assertThat("the run is still removing the stream", completed.isDone(), is(false));
        delete.run();
        safeGet(completed);
        assertThat(storedDocuments(id), equalTo(0L));
    }

    /**
     * The refresh or the search fails. {@link ExpiredStreamReaper#run} still completes without a failure, so that the next run is
     * scheduled.
     */
    public void testRunThatFailsIsAWarningAndStillCompletes() {
        String id = expiredStream(between(0, 3));
        for (ActionType<?> failed : List.of(RefreshAction.INSTANCE, TransportSearchAction.TYPE)) {
            ExpiredStreamReaper reaper = reaper(failing(failed, new AtomicBoolean(true)), System.currentTimeMillis());
            MockLog.assertThatLogger(
                () -> safeAwaitFailure(Result.class, reaper::runOnce),
                ExpiredStreamReaper.class,
                new MockLog.SeenEventExpectation(
                    "the failure of the run",
                    ExpiredStreamReaper.class.getCanonicalName(),
                    Level.WARN,
                    "failed to remove the expired streams of the test*"
                )
            );
            safeAwait((ActionListener<Void> l) -> reaper.run(l));
            assertThat(metadata(id), notNullValue());
        }

        assertThat(run(reaper()), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(id), equalTo(0L));
    }

    /** The second search fails. */
    public void testRunThatFailsAfterItRemovedStreamsCountsThem() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        AtomicInteger searches = new AtomicInteger();
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest && searches.incrementAndGet() == 2) {
                    listener.onFailure(new ElasticsearchException("simulated failure of the second search"));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        },
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            new StreamMetrics(registry),
            2,
            between(1, 5),
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        safeAwaitFailure(Result.class, reaper::runOnce);

        assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(2L));
        assertThat(
            "the failure of a run is not the failure of a stream",
            counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL),
            equalTo(0L)
        );
        assertThat(ids.stream().filter(id -> metadata(id) != null).count(), equalTo(3L));

        assertThat(run(reaper), equalTo(new Result(3, 3, 0, 0)));
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /** A run that removes nothing still counts every stream it could not remove, and so does the run after it. */
    public void testRunInWhichEveryStreamFailsCountsEachOfThem() {
        int streams = between(2, 4);
        for (int i = 0; i < streams; i++) {
            expiredStream(between(1, 2));
        }
        RecordingMeterRegistry registry = new RecordingMeterRegistry();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(
            "the test",
            failing(TransportBulkAction.TYPE, new AtomicBoolean(true)),
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            new StreamMetrics(registry)
        );

        assertThat(run(reaper), equalTo(new Result(streams, 0, 0, streams)));
        assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(0L));
        assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo((long) streams));

        assertThat(run(reaper), equalTo(new Result(streams, 0, 0, streams)));
        assertThat(counted(registry, StreamMetrics.REAPER_DELETED_TOTAL), equalTo(0L));
        assertThat(counted(registry, StreamMetrics.REAPER_FAILURES_TOTAL), equalTo(2L * streams));
    }

    /**
     * A search that timed out answers with the hits it had by then, or with none, as if there were no more. The run removes those, and
     * fails, so that it is not taken for a run that went through every stream.
     */
    public void testSearchThatTimedOutIsAFailureOfTheRun() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ids.add(expiredStream(between(0, 2)));
        }
        ExpiredStreamReaper reaper = new ExpiredStreamReaper("the test", new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest) {
                    super.doExecute(action, request, listener.delegateFailureAndWrap((l, response) -> {
                        // the real hits, in an answer that says that the search timed out
                        SearchResponse timedOut = SearchResponseUtils.response(((SearchResponse) response).getHits())
                            .timedOut(true)
                            .build();
                        try {
                            @SuppressWarnings("unchecked") // the response of a search is a SearchResponse
                            Response answer = (Response) timedOut;
                            l.onResponse(answer);
                        } finally {
                            timedOut.decRef();
                        }
                    }));
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        },
            () -> false,
            System::currentTimeMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP,
            2,
            between(1, 5),
            ExpiredStreamReaper.MAX_STREAMS_PER_RUN
        );

        // two hits, as many as the search asks for: they are removed, and there is no second search
        assertThat(safeAwaitFailure(Result.class, reaper::runOnce), instanceOf(ElasticsearchTimeoutException.class));
        assertThat(ids.stream().filter(id -> metadata(id) != null).count(), equalTo(1L));

        // one hit
        assertThat(safeAwaitFailure(Result.class, reaper::runOnce), instanceOf(ElasticsearchTimeoutException.class));
        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }

        // no hit
        assertThat(safeAwaitFailure(Result.class, reaper::runOnce), instanceOf(ElasticsearchTimeoutException.class));
    }

    /** The sum of what a counter recorded. */
    private static long counted(RecordingMeterRegistry registry, String counter) {
        return registry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, counter).stream().mapToLong(Measurement::getLong).sum();
    }

    private String streamWithStatus(StreamMetadata.Status status, int pages) {
        Writer writer = createStream(streamId(randomNonNegativeLong()));
        for (int p = 0; p < pages; p++) {
            writer.append(1);
        }
        return switch (status) {
            case RUNNING -> writer.id;
            case COMPLETE -> writer.complete().id;
            case FAILED -> writer.fail(new ElasticsearchException("failed")).id;
            case CANCELED -> writer.cancel().id;
        };
    }

    /** Every document of the index, as a search sees them after a refresh. */
    private long allDocuments() {
        indicesAdmin().prepareRefresh(EsqlStreamResultsIndexDescriptor.INDEX).get();
        SearchResponse response = storeClient().prepareSearch(EsqlStreamResultsIndexDescriptor.INDEX)
            .setSize(0)
            .setTrackTotalHits(true)
            .get();
        try {
            return response.getHits().getTotalHits().value();
        } finally {
            response.decRef();
        }
    }

    /** Lets the first {@code pass} writes to a replica of the stream index through, and holds the others until {@code release}. */
    private void holdReplicaWrites(int pass, AtomicInteger arrived, SubscribableListener<Void> release) {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[r]", (handler, request, channel, task) -> {
                    if (request instanceof TransportReplicationAction.ConcreteShardRequest<?> concrete
                        && concrete.getRequest() instanceof BulkShardRequest bulk
                        && bulk.index().startsWith(EsqlStreamResultsIndexDescriptor.INDEX)
                        && arrived.incrementAndGet() > pass) {
                        release.addListener(ActionTestUtils.assertNoFailureListener(v -> handler.messageReceived(request, channel, task)));
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                });
        }
    }

    /** Pages whose metadata is gone. */
    private String streamWithoutMetadata(int pages) {
        String id = completedStream(pages);
        storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, id).setRouting(id).get();
        return id;
    }

    /** Stores the metadata of a stream once more for each of {@code count} other streams, in one bulk. */
    private void copyMetadata(String id, int count) {
        Map<String, Object> metadata = new HashMap<>(
            storeClient().prepareGet(EsqlStreamResultsIndexDescriptor.INDEX, id).setRouting(id).get().getSourceAsMap()
        );
        BulkRequest bulk = new BulkRequest();
        for (int i = 0; i < count; i++) {
            String copy = streamId(randomNonNegativeLong()).encoded();
            metadata.put(EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD, copy);
            bulk.add(new IndexRequest(EsqlStreamResultsIndexDescriptor.INDEX).id(copy).routing(copy).source(metadata));
        }
        assertNoFailures(storeClient().bulk(bulk).actionGet(SAFE_AWAIT_TIMEOUT));
    }

    /** Stores page {@code from} of a stream once more, as page {@code to}. */
    private void copyPage(String id, int from, int to) {
        Map<String, Object> page = new HashMap<>(
            storeClient().prepareGet(EsqlStreamResultsIndexDescriptor.INDEX, pageId(id, from)).setRouting(id).get().getSourceAsMap()
        );
        page.put(EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD, to);
        storeClient().prepareIndex(EsqlStreamResultsIndexDescriptor.INDEX).setId(pageId(id, to)).setRouting(id).setSource(page).get();
    }

    /** The search for the pages of one stream, the only one with a routing. */
    private static boolean isPageSearch(ActionRequest request) {
        return request instanceof SearchRequest search && search.routing() != null;
    }

    /** A search of the sweep, the only one for every document. */
    private static boolean isSweep(ActionRequest request) {
        return request instanceof SearchRequest search && search.routing() == null && search.source().query() == null;
    }

    private static int sweepSize(SearchRequest sweep) {
        return sweep.source().aggregations() == null
            ? sweep.source().size()
            : ((CompositeAggregationBuilder) sweep.source().aggregations().getAggregatorFactories().iterator().next()).size();
    }

    /** Limits of buckets: the sweep aggregates, it searches in order, or both in turn, as if the setting changed during the run. */
    private static List<IntSupplier> everyKindOfSweep() {
        AtomicInteger calls = new AtomicInteger();
        return List.of(ExpiredStreamReaperIT::maxBuckets, () -> 0, () -> calls.getAndIncrement() % 2 == 0 ? maxBuckets() : 0);
    }

    private static IntSupplier bucketsOrNone() {
        return randomFrom(everyKindOfSweep());
    }

    /** Calls {@code before} with each search of the sweep, which fails if that throws. */
    private Client beforeEachSweep(Consumer<SearchRequest> before) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (isSweep(request)) {
                    try {
                        before.accept((SearchRequest) request);
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                }
                super.doExecute(action, request, listener);
            }
        };
    }

    private static SearchPhaseExecutionException circuitBreakerOfAShard() {
        Exception e = new CircuitBreakingException("simulated", CircuitBreaker.Durability.TRANSIENT);
        return new SearchPhaseExecutionException("query", "simulated", List.of(new ShardSearchFailure(e)));
    }

    /** Fails every search of this shard. */
    private static void failSearches(ShardId failing) {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(SearchTransportService.QUERY_ACTION_NAME, (handler, request, channel, task) -> {
                    if (request instanceof ShardSearchRequest search && search.shardId().equals(failing)) {
                        channel.sendResponse(new ElasticsearchException("simulated failure of a shard"));
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                });
        }
    }

    private static void clearTransportRules() {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
    }

    /** Applies {@code change}, while it is set, to the real responses of these searches. */
    private Client changingResponses(
        Predicate<ActionRequest> searches,
        AtomicReference<UnaryOperator<SearchResponseUtils.SearchResponseBuilder>> change
    ) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (change.get() == null || searches.test(request) == false) {
                    super.doExecute(action, request, listener);
                    return;
                }
                super.doExecute(action, request, listener.delegateFailureAndWrap((l, response) -> {
                    SearchResponse real = (SearchResponse) response;
                    SearchResponse changed = change.get()
                        .apply(SearchResponseUtils.response(real.getHits()).aggregations(real.getAggregations()))
                        .build();
                    try {
                        @SuppressWarnings("unchecked") // the response of a search is a SearchResponse
                        Response answer = (Response) changed;
                        l.onResponse(answer);
                    } finally {
                        changed.decRef();
                    }
                }));
            }
        };
    }

    /** Answers every refresh with {@code response}, without a refresh. */
    private Client answeringRefreshes(BroadcastResponse response) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (action == RefreshAction.INSTANCE) {
                    @SuppressWarnings("unchecked") // the response of a refresh is a BroadcastResponse
                    Response answer = (Response) response;
                    listener.onResponse(answer);
                } else {
                    super.doExecute(action, request, listener);
                }
            }
        };
    }

    /** Fails the delete of metadata, the only one outside a bulk, with {@code failure}. */
    private Client failingDeletes(AtomicBoolean fail, Exception failure) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> type,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof DeleteRequest && fail.get()) {
                    listener.onFailure(failure);
                } else {
                    super.doExecute(type, request, listener);
                }
            }
        };
    }

    /** A completed stream that has expired. */
    private String expiredStream(int pages) {
        String id = completedStream(pages);
        setExpiration(id, randomBoolean() ? 0 : System.currentTimeMillis() - 1);
        return id;
    }

    /** As {@link #expiredStream}, but never by a tombstone. */
    private String expiredByTheClock(int pages) {
        String id = completedStream(pages);
        setExpiration(id, System.currentTimeMillis() - 1);
        return id;
    }

    private ExpiredStreamReaper reaper() {
        return reaper(storeClient(), System.currentTimeMillis());
    }

    private ExpiredStreamReaper reaper(Client client, long nowMillis) {
        return new ExpiredStreamReaper(
            "the test",
            client,
            () -> false,
            () -> nowMillis,
            ExpiredStreamReaperIT::maxBuckets,
            StreamMetrics.NOOP
        );
    }

    private static int maxBuckets() {
        return internalCluster().getInstance(ClusterService.class).getClusterSettings().get(MultiBucketConsumerService.MAX_BUCKET_SETTING);
    }

    private Result run(ExpiredStreamReaper reaper) {
        return safeAwait(reaper::runOnce);
    }

    /** Fails the requests of {@code action} while {@code fail} is set. */
    private Client failing(ActionType<?> action, AtomicBoolean fail) {
        return new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> type,
                Request request,
                ActionListener<Response> listener
            ) {
                if (type == action && fail.get()) {
                    listener.onFailure(new ElasticsearchException("simulated failure of [" + action.name() + "]"));
                } else {
                    super.doExecute(type, request, listener);
                }
            }
        };
    }
}
