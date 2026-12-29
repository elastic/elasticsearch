/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.admin.indices.refresh.RefreshAction;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.broadcast.BroadcastResponse;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.xpack.esql.streaming.ExpiredStreamReaper.Result;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/** What a run of {@link ExpiredStreamReaper} removes from the real stream system index. Each test starts the runs itself. */
public class ExpiredStreamReaperIT extends AbstractStoredStreamIntegTestCase {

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

    public void testRunningStreamIsSkipped() {
        Writer writer = createStream(streamId(randomNonNegativeLong())).append(2).append(1);
        setExpiration(writer.id, 0);
        ExpiredStreamReaper reaper = reaper();

        for (int i = 0; i < 3; i++) {
            assertThat(run(reaper), equalTo(new Result(1, 0, 1, 0)));
        }

        assertThat("the metadata and two pages", storedDocuments(writer.id), equalTo(3L));
        // with a final status it is removed
        writer.cancel();
        assertThat(run(reaper), equalTo(new Result(1, 1, 0, 0)));
        assertThat(storedDocuments(writer.id), equalTo(0L));
    }

    public void testSeveralSearches() {
        int streams = between(3, 8);
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < streams; i++) {
            ids.add(expiredStream(between(0, 2)));
        }

        assertThat(run(new ExpiredStreamReaper(storeClient(), System::currentTimeMillis, 2)), equalTo(new Result(streams, streams, 0, 0)));

        for (String id : ids) {
            assertThat(storedDocuments(id), equalTo(0L));
        }
    }

    /** The searched fields have doc values only, which some queries refuse with this setting. */
    public void testRemovesExpiredStreamsWithoutExpensiveQueries() {
        List<String> expired = List.of(expiredStream(1), expiredStream(0), expiredStream(2));
        List<String> live = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            live.add(completedStream(1));
        }
        AtomicInteger searches = new AtomicInteger();
        ExpiredStreamReaper reaper = new ExpiredStreamReaper(new FilterClient(storeClient()) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                if (request instanceof SearchRequest) {
                    searches.incrementAndGet();
                }
                super.doExecute(action, request, listener);
            }
        }, System::currentTimeMillis, 2);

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
        return new ExpiredStreamReaper(client, () -> nowMillis);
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
