/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.action.EsqlStreamQueryAction.ResultStream;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests {@link StoredStreamPageProducer} the way the REST layer uses it: it is given a request, hands the result stream to a listener,
 * and the pages come out of the {@link PageStreamPublisher} to a subscriber that asks for them. The storage is a real
 * {@link InMemoryStreamStore} (wrapped, where a test has to watch or change one call), and the pages are real, from a circuit breaking
 * block factory, so a page that is not released fails the test.
 */
public class StoredStreamPageProducerTests extends AbstractStreamTestCase {

    /** What a client does with the stream: records every row and the way the stream ended, and asks for pages as the test tells it to. */
    private static final class Client implements Flow.Subscriber<Page> {
        final List<Long> values = new CopyOnWriteArrayList<>();
        final AtomicInteger pages = new AtomicInteger();
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicInteger completions = new AtomicInteger();
        final CountDownLatch finished = new CountDownLatch(1);
        volatile Flow.Subscription subscription;
        private final long initialDemand;
        boolean cancelOnFirstPage;
        boolean failOnPage;

        Client(long initialDemand) {
            this.initialDemand = initialDemand;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            if (initialDemand > 0) {
                subscription.request(initialDemand);
            }
        }

        @Override
        public void onNext(Page page) {
            try {
                LongBlock block = page.getBlock(0);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    values.add(block.getLong(block.getFirstValueIndex(p)));
                }
                if (pages.incrementAndGet() == 1 && cancelOnFirstPage) {
                    subscription.cancel();
                }
                if (failOnPage) {
                    throw new IllegalStateException("the subscriber failed");
                }
            } finally {
                page.releaseBlocks();
            }
        }

        @Override
        public void onError(Throwable throwable) {
            error.set(throwable);
            finished.countDown();
        }

        @Override
        public void onComplete() {
            completions.incrementAndGet();
            finished.countDown();
        }
    }

    /** One run of a producer: the client, the result stream it was given, and how the transport action ended. */
    private final class Run {
        final Client client;
        final CancellableTask task = newTask();
        final AtomicReference<ResultStream> resultStream = new AtomicReference<>();
        final List<Object> transportOutcomes = Collections.synchronizedList(new ArrayList<>());
        final CountDownLatch transportDone = new CountDownLatch(1);

        Run(Client client) {
            this.client = client;
        }

        ActionListener<ActionResponse.Empty> transportListener() {
            return ActionListener.wrap(response -> {
                transportOutcomes.add(response);
                transportDone.countDown();
            }, e -> {
                transportOutcomes.add(e);
                transportDone.countDown();
            });
        }

        ActionListener<ResultStream> resultStreamListener() {
            return ActionListener.wrap(stream -> {
                resultStream.set(stream);
                stream.publisher().subscribe(client);
            }, e -> { throw new AssertionError(e); });
        }

        PageStreamPublisher.StreamFooter footer() {
            return resultStream.get().publisher().footer();
        }

        /** The failure the transport action ended with, or {@code null} if it ended with a response. */
        Exception transportFailure() {
            assertThat("the transport action completes exactly once", transportOutcomes, hasSize(1));
            return transportOutcomes.get(0) instanceof Exception e ? e : null;
        }

        void awaitFinished() {
            safeAwait(client.finished);
        }

        void awaitTransport() {
            safeAwait(transportDone);
        }

        void assertEndedNormally() {
            awaitFinished();
            awaitTransport();
            assertThat(client.error.get(), nullValue());
            assertThat(client.completions.get(), equalTo(1));
            assertThat(transportFailure(), nullValue());
        }
    }

    private Run start(StreamStorage storage, GetStreamResultRequest request, long initialDemand) {
        return start(storage, request, new Client(initialDemand));
    }

    private Run start(StreamStorage storage, GetStreamResultRequest request, Client client) {
        Run run = new Run(client);
        return start(run, storage, request, run.resultStreamListener());
    }

    private Run start(Run run, StreamStorage storage, GetStreamResultRequest request, ActionListener<ResultStream> resultStreamListener) {
        StreamMetadata metadata = safeAwait(l -> security().findStream(storage, request.streamId(), System.currentTimeMillis(), l));
        StoredStreamPageProducer producer = new StoredStreamPageProducer(
            run.task,
            request.withResultStreamListener(resultStreamListener),
            metadata,
            storage,
            run.transportListener()
        );
        producer.start();
        return run;
    }

    /** A stream of {@code rows} rows in pages of {@code pageRows}, complete. */
    private Writer completeStream(String id, int rows, int pageRows) {
        Writer writer = createStream(id);
        for (int appended = 0; appended < rows; appended += pageRows) {
            writer.append(Math.min(pageRows, rows - appended));
        }
        return writer.complete();
    }

    /** A storage that changes the metadata it reports, to show a status the in-memory store has no way to produce. */
    private class MetadataStore extends RecordingStore {
        volatile UnaryOperator<StreamMetadata> transform = UnaryOperator.identity();

        @Override
        public void getMetadata(String streamId, ActionListener<StreamMetadata> listener) {
            super.getMetadata(streamId, listener.map(metadata -> metadata == null ? null : transform.apply(metadata)));
        }
    }

    private static StreamMetadata withStatus(
        StreamMetadata m,
        StreamMetadata.Status status,
        List<String> warnings,
        StreamMetadata.StreamCompletionInfo completion
    ) {
        return new StreamMetadata(
            m.streamId(),
            m.taskId(),
            m.expiration(),
            m.zoneId(),
            m.columns(),
            m.headers(),
            warnings,
            status,
            completion
        );
    }

    // ---- the start of the stream ----

    public void testResultStreamCarriesTheStoredStream() {
        ZoneId paris = ZoneId.of("Europe/Paris");
        createStream("s", Map.of(), farFuture(), paris).append(5).complete();

        Run run = start(new RecordingStore(), request("s", 3, GetStreamResultRequest.NO_LIMIT, GetStreamResultRequest.NO_LIMIT), 0);

        ResultStream stream = run.resultStream.get();
        assertThat(stream, notNullValue());
        assertThat("dates are written in the time zone of the query", stream.zoneId(), equalTo(paris));
        assertThat(stream.streamId(), equalTo(id("s")));
        assertThat("next_offset counts from where the read started", stream.firstRow(), equalTo(3L));
        assertThat(stream.columns().stream().map(c -> c.name()).toList(), equalTo(List.of("n")));
        assertThat(stream.nullColumns(), nullValue());
        assertThat(stream.originHeaders(), equalTo(Map.of()));
        run.client.subscription.cancel();
    }

    public void testOffsetBeyondTheEndIsABadRequestAndStartsNoStream() {
        completeStream("s", 10, 10);
        RecordingStore storage = new RecordingStore();

        Run run = start(storage, request("s", 11, GetStreamResultRequest.NO_LIMIT, GetStreamResultRequest.NO_LIMIT), 1);

        run.awaitTransport();
        Exception failure = run.transportFailure();
        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString("beyond the end"));
        assertThat(ExceptionsHelper.status(failure), equalTo(RestStatus.BAD_REQUEST));
        assertThat("no stream was started", run.resultStream.get(), nullValue());
        assertThat(storage.getPagesCalls.get(), equalTo(0));
    }

    public void testOffsetAtTheEndIsAnEmptyCompleteResult() {
        completeStream("s", 10, 10);

        Run run = start(new RecordingStore(), request("s", 10, GetStreamResultRequest.NO_LIMIT, GetStreamResultRequest.NO_LIMIT), 1);

        run.assertEndedNormally();
        assertThat(run.client.values, empty());
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(true));
    }

    public void testAPublisherThatFailedDuringStartReadsNothing() {
        completeStream("s", 10, 10);
        RecordingStore storage = new RecordingStore();
        IllegalStateException failure = new IllegalStateException("failed at start");
        Run run = new Run(new Client(1));
        ActionListener<ResultStream> failing = ActionListener.wrap(stream -> {
            run.resultStream.set(stream);
            stream.publisher().failStream(failure);
        }, e -> { throw new AssertionError(e); });

        start(run, storage, request("s"), failing);

        run.awaitTransport();
        assertThat(run.transportFailure(), sameInstance(failure));
        assertThat(storage.getPagesCalls.get(), equalTo(0));
    }

    public void testATaskCancelledBeforeTheStartFailsWithoutStartingAStream() {
        completeStream("s", 10, 10);
        Run run = new Run(new Client(1));
        TaskCancelHelper.cancel(run.task, "test");

        start(run, new RecordingStore(), request("s"), run.resultStreamListener());

        run.awaitTransport();
        assertThat(run.transportFailure(), instanceOf(TaskCancelledException.class));
        assertThat(run.resultStream.get(), nullValue());
    }

    // ---- demand ----

    public void testNothingIsReadBeforeTheClientAsksAndASlowClientHoldsTheReadsBack() {
        completeStream("s", 2500, 300);
        RecordingStore storage = new RecordingStore();

        Run run = start(storage, request("s"), 0);
        assertThat("nothing is read before the client asks", storage.getPagesCalls.get(), equalTo(0));

        run.client.subscription.request(1);
        assertThat("one batch is read for the first request", storage.getPagesCalls.get(), equalTo(1));
        assertThat(storage.requestedRows, equalTo(List.of((long) StoredStreamPageProducer.READ_BATCH_ROWS)));
        assertThat("one page was asked for and delivered", run.client.pages.get(), equalTo(1));

        // the batch holds more pages than the client asked for, and no more is read until the client has taken them
        run.client.subscription.request(1);
        assertThat(storage.getPagesCalls.get(), equalTo(1));

        run.client.subscription.request(Long.MAX_VALUE);
        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 2500)));
    }

    // ---- reading ----

    public void testALargeResultIsReadInBatchesAndArrivesInOrder() {
        completeStream("s", 2500, 300);
        RecordingStore storage = new RecordingStore();

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 2500)));
        assertThat(storage.requestedOffsets, equalTo(List.of(0L, 1000L, 2000L, 2500L)));
        assertThat(storage.requestedRows, equalTo(List.of(1000L, 1000L, 1000L, 1000L)));
        // The status of a stream that has ended does not change, and neither does its owner, so its metadata is read once: the
        // "metadata" is the read that found the stream, before the producer started.
        assertThat(storage.calls, equalTo(List.of("metadata", "pages", "pages", "pages", "pages")));
        assertThat("the whole stored result was delivered", run.resultStream.get().complete().getAsBoolean(), is(true));
        assertThat(run.footer().status(), equalTo(200));
        assertThat(run.footer().error(), nullValue());
    }

    public void testOffsetAndMaxRowsAreRespectedAcrossBatches() {
        completeStream("s", 2500, 300);
        RecordingStore storage = new RecordingStore();

        Run run = start(storage, request("s", 150, 1200, GetStreamResultRequest.NO_LIMIT), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(150, 1350)));
        assertThat(storage.requestedOffsets, equalTo(List.of(150L, 1150L)));
        assertThat("the last batch is only as large as what is left of max_rows", storage.requestedRows, equalTo(List.of(1000L, 200L)));
        assertThat("rows are left, so the result was not delivered whole", run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    public void testMaxRowsEndingOnABatchBoundaryReadsNoMore() {
        completeStream("s", 2500, 300);
        RecordingStore storage = new RecordingStore();

        Run run = start(storage, request("s", 0, 1000, GetStreamResultRequest.NO_LIMIT), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 1000)));
        assertThat("no read was made to find out that the limit was reached", storage.getPagesCalls.get(), equalTo(1));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    public void testMaxRowsThatEqualsTheResultIsComplete() {
        completeStream("s", 1000, 250);

        Run run = start(new RecordingStore(), request("s", 0, 1000, GetStreamResultRequest.NO_LIMIT), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 1000)));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(true));
    }

    /** A request for the status reads no rows, and complete says whether the stream is complete, whatever the offset is. */
    public void testStatusOnlyReadsNoPagesAndSaysWhetherTheStreamIsComplete() {
        completeStream("s", 10, 10);
        RecordingStore storage = new RecordingStore();
        long offset = randomLongBetween(0, 10);
        GetStreamResultRequest request = randomBoolean()
            ? request("s", offset, 0, GetStreamResultRequest.NO_LIMIT)
            : request("s", offset, GetStreamResultRequest.NO_LIMIT, 0);

        Run run = start(storage, request, 1);

        run.assertEndedNormally();
        assertThat(storage.getPagesCalls.get(), equalTo(0));
        assertThat(run.client.values, empty());
        assertThat("the stream is complete", run.resultStream.get().complete().getAsBoolean(), is(true));
        assertThat(run.footer().status(), equalTo(200));
    }

    public void testStatusOnlyOfARunningStreamIsNotComplete() {
        createStream("s").append(10);
        RecordingStore storage = new RecordingStore();

        Run run = start(storage, request("s", 0, 0, GetStreamResultRequest.NO_LIMIT), 1);

        run.assertEndedNormally();
        assertThat(storage.getPagesCalls.get(), equalTo(0));
        // a request for the status does not look at the stream again: it has just been found
        assertThat(storage.calls, equalTo(List.of("metadata")));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    public void testAStreamWithNoRowsHasOnlyTheLastLine() {
        createStream("s").complete();

        Run run = start(new RecordingStore(), request("s"), 1);

        run.assertEndedNormally();
        assertThat(run.client.values, empty());
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(true));
    }

    // ---- the last line ----

    public void testCompleteStreamFooterHasTheStoredDetails() {
        completeStream("s", 5, 5);
        MetadataStore storage = new MetadataStore();
        storage.transform = m -> withStatus(
            m,
            StreamMetadata.Status.COMPLETE,
            List.of("w1", "w2"),
            new StreamMetadata.StreamCompletionInfo(true, 42L, 1L, 5L, null)
        );

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        PageStreamPublisher.StreamFooter footer = run.footer();
        assertThat(footer.status(), equalTo(200));
        assertThat(footer.tookMillis(), equalTo(42L));
        assertThat(footer.isPartial(), is(true));
        assertThat(footer.warnings(), equalTo(List.of("w1", "w2")));
        assertThat(footer.error(), nullValue());
        assertThat(run.resultStream.get().isPartial().getAsBoolean(), is(true));
        assertThat(run.resultStream.get().completedWarnings().get(), equalTo(Set.of("w1", "w2")));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(true));
    }

    /**
     * The last line the listener writes when it ends the response at max_bytes: the stored time and warnings, in their order, as
     * when the read ends any other way, and no stored failure, because rows may be left.
     */
    public void testTheLastLineForALimitHasTheStoredDetails() {
        createStream("s").append(5).fail(new IllegalStateException("boom"));
        MetadataStore storage = new MetadataStore();
        storage.transform = m -> withStatus(
            m,
            StreamMetadata.Status.FAILED,
            List.of("w3", "w1", "w2"),
            new StreamMetadata.StreamCompletionInfo(true, 42L, null, null, m.completionInfo().failure())
        );

        Run run = start(storage, request("s"), 0);

        PageStreamPublisher.StreamFooter atLimit = run.resultStream.get().limitFooter().get();
        assertThat(atLimit.status(), equalTo(200));
        assertThat(atLimit.tookMillis(), equalTo(42L));
        assertThat(atLimit.isPartial(), is(true));
        assertThat(atLimit.warnings(), equalTo(List.of("w3", "w1", "w2")));
        assertThat(atLimit.error(), nullValue());
        run.client.subscription.cancel();
    }

    public void testFailedStreamDeliversItsRowsAndThenTheStoredFailure() {
        createStream("s").append(5).fail(new IllegalStateException("boom"));

        Run run = start(new RecordingStore(), request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat("the rows that were stored come first", run.client.values, equalTo(range(0, 5)));
        PageStreamPublisher.StreamFooter footer = run.footer();
        assertThat(footer.status(), equalTo(500));
        assertThat(footer.error(), instanceOf(ElasticsearchStatusException.class));
        assertThat(footer.error().getMessage(), equalTo("boom"));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    public void testFailedStreamWithNoRowsFailsTheStream() {
        createStream("s").fail(new ElasticsearchStatusException("bad query", RestStatus.BAD_REQUEST));

        Run run = start(new RecordingStore(), request("s"), 1);

        run.awaitFinished();
        run.awaitTransport();
        assertThat(
            "with no row to write the response can still be an HTTP error",
            run.client.error.get(),
            instanceOf(ElasticsearchStatusException.class)
        );
        assertThat(ExceptionsHelper.status(run.client.error.get()), equalTo(RestStatus.BAD_REQUEST));
        assertThat(run.client.error.get().getMessage(), equalTo("bad query"));
        assertThat(run.footer().status(), equalTo(400));
        assertThat(run.transportFailure(), sameInstance(run.client.error.get()));
    }

    /**
     * When max_rows stops the reads, stored rows may be left, so the last line must not carry the stored failure: a client that sees
     * an error would not come back for the rest. It gets the failure from the read that finds no more rows.
     */
    public void testAFailedStreamReadWithMaxRowsReportsTheFailureOnlyAtTheEnd() {
        createStream("s").append(5).append(5).fail(new IllegalStateException("boom"));

        Run first = start(new RecordingStore(), request("s", 0, 5, GetStreamResultRequest.NO_LIMIT), Long.MAX_VALUE);
        first.assertEndedNormally();
        assertThat(first.client.values, equalTo(range(0, 5)));
        assertThat("rows are left, so this is not the place for the failure", first.footer().status(), equalTo(200));
        assertThat(first.footer().error(), nullValue());
        assertThat(first.resultStream.get().complete().getAsBoolean(), is(false));

        Run second = start(new RecordingStore(), request("s", 5, 5, GetStreamResultRequest.NO_LIMIT), Long.MAX_VALUE);
        second.assertEndedNormally();
        assertThat(second.client.values, equalTo(range(5, 10)));
        assertThat(second.footer().error(), nullValue());

        // no rows are left: the failure is the answer
        Run last = start(new RecordingStore(), request("s", 10, 5, GetStreamResultRequest.NO_LIMIT), Long.MAX_VALUE);
        last.awaitFinished();
        assertThat(last.client.values, empty());
        assertThat(last.client.error.get(), instanceOf(ElasticsearchStatusException.class));
        assertThat(last.client.error.get().getMessage(), equalTo("boom"));
        assertThat(last.footer().status(), equalTo(500));
    }

    public void testCanceledStreamWithRowsEndsWithTheCancellation() {
        createStream("s").append(5);
        MetadataStore storage = new MetadataStore();
        storage.transform = m -> withStatus(m, StreamMetadata.Status.CANCELED, List.of(), null);

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 5)));
        assertThat(run.footer().error(), instanceOf(TaskCancelledException.class));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    public void testCanceledStreamWithNoRowsFailsTheStream() {
        createStream("s");
        MetadataStore storage = new MetadataStore();
        storage.transform = m -> withStatus(m, StreamMetadata.Status.CANCELED, List.of(), null);

        Run run = start(storage, request("s"), 1);

        run.awaitFinished();
        assertThat(run.client.error.get(), instanceOf(TaskCancelledException.class));
    }

    public void testACompleteStreamThatReadsShortIsNotComplete() {
        completeStream("s", 5, 5);
        AtomicInteger reads = new AtomicInteger();
        // what the storage that does not read pages yet does: the stream is complete, and a read finds nothing
        RecordingStore storage = new RecordingStore() {
            @Override
            public void getPages(String streamId, long offset, long rows, ActionListener<List<Page>> listener) {
                reads.incrementAndGet();
                listener.onResponse(List.of());
            }
        };

        Run run = start(storage, request("s"), 1);

        run.assertEndedNormally();
        assertThat(reads.get(), equalTo(1));
        assertThat(run.client.values, empty());
        assertThat("the rows that were not read are not delivered", run.resultStream.get().complete().getAsBoolean(), is(false));
        assertThat(run.footer().status(), equalTo(200));
        assertThat(run.footer().error(), nullValue());
    }

    // ---- a stream that is still running ----
    // TODO (follow-up, page read): wait_timeout is not used yet. Test the wait (rows arrive, the stream ends, the deadline passes, a client
    // disconnects)
    // when the pages are read from the index.

    /** A running stream may have ended since it was found, so it is looked at once more, after the read that found no more rows. */
    public void testARunningStreamIsLookedAtOnceAfterTheLastRead() {
        createStream("s").append(10);
        RecordingStore storage = new RecordingStore();

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 10)));
        assertThat(storage.calls, equalTo(List.of("metadata", "pages", "pages", "metadata")));
        assertThat(run.footer().status(), equalTo(200));
        assertThat("a stream that is running has no time yet", run.footer().tookMillis(), equalTo(0L));
        assertThat(run.footer().error(), nullValue());
        assertThat("it is still running", run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    public void testAStreamThatEndedDuringTheReadsIsCompleteInTheLastLine() {
        Writer writer = createStream("s");
        AtomicBoolean ended = new AtomicBoolean();
        RecordingStore storage = new RecordingStore() {
            @Override
            public void getPages(String streamId, long offset, long rows, ActionListener<List<Page>> listener) {
                super.getPages(streamId, offset, rows, listener.map(pages -> {
                    if (pages.isEmpty() && ended.compareAndSet(false, true)) {
                        // the stream ends after the read that found nothing, and before it is looked at again
                        writer.complete();
                    }
                    return pages;
                }));
            }
        };
        writer.append(10);

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 10)));
        assertThat("every stored row was read", run.resultStream.get().complete().getAsBoolean(), is(true));
        // the look found that the stream had ended, so one more read made sure that no row was left
        assertThat(storage.calls, equalTo(List.of("metadata", "pages", "pages", "metadata", "pages")));
    }

    /** A storage that changes the stream once, just before the look at a stream that was running. */
    private final class ChangingBeforeTheLook extends RecordingStore {
        private final Runnable change;
        private final AtomicInteger metadataReads = new AtomicInteger();

        ChangingBeforeTheLook(Runnable change) {
            this.change = change;
        }

        @Override
        public void getMetadata(String streamId, ActionListener<StreamMetadata> listener) {
            // the first read is the one that found the stream, before the producer started
            if (metadataReads.incrementAndGet() == 2) {
                change.run();
            }
            super.getMetadata(streamId, listener);
        }
    }

    /** Rows added between the last read and the look at the metadata, by a stream that then ended, are read before the last line. */
    public void testRowsAddedBeforeTheStreamEndedAreReadToo() {
        Writer writer = createStream("s").append(5);
        RecordingStore storage = new ChangingBeforeTheLook(() -> writer.append(5).complete());

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 10)));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(true));
        assertThat(run.footer().status(), equalTo(200));
    }

    /**
     * A stream that failed after it added rows: the rows come before the failure. A client that sees an error does not come back, so
     * the last line must not carry the failure while stored rows are unread.
     */
    public void testRowsAddedBeforeTheStreamFailedAreReadBeforeTheFailure() {
        Writer writer = createStream("s").append(5);
        RecordingStore storage = new ChangingBeforeTheLook(() -> writer.append(5).fail(new IllegalStateException("boom")));

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat("every stored row, before the failure", run.client.values, equalTo(range(0, 10)));
        assertThat(run.footer().status(), equalTo(500));
        assertThat(run.footer().error().getMessage(), equalTo("boom"));
        assertThat(run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    /** Rows added to a stream that is still running are for the next request: this one ends, not complete. */
    public void testRowsAddedToAStreamThatIsStillRunningDoNotMakeTheResultComplete() {
        Writer writer = createStream("s").append(5);
        RecordingStore storage = new ChangingBeforeTheLook(() -> writer.append(5));

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, equalTo(range(0, 5)));
        assertThat("five rows are left to read", run.resultStream.get().complete().getAsBoolean(), is(false));
        assertThat(run.footer().status(), equalTo(200));
    }

    /**
     * An offset past the end of a stream that had ended is a 400. For a stream that was running the total is not known at the start,
     * so the read goes on; if the stream ends during it, short of the offset, the result must not be called complete.
     */
    public void testAnOffsetPastTheEndOfAStreamThatEndedDuringTheReadIsNotComplete() {
        Writer writer = createStream("s").append(5);
        RecordingStore storage = new ChangingBeforeTheLook(() -> writer.append(5).complete());

        Run run = start(storage, request("s", 50, GetStreamResultRequest.NO_LIMIT, GetStreamResultRequest.NO_LIMIT), Long.MAX_VALUE);

        run.assertEndedNormally();
        assertThat(run.client.values, empty());
        assertThat("rows 0 to 9 exist, and none was delivered", run.resultStream.get().complete().getAsBoolean(), is(false));
    }

    public void testARunningStreamDeletedBeforeTheLastLookIsNotFound() {
        createStream("s").append(5);
        AtomicInteger metadataReads = new AtomicInteger();
        RecordingStore storage = new RecordingStore() {
            @Override
            public void getMetadata(String streamId, ActionListener<StreamMetadata> listener) {
                if (metadataReads.incrementAndGet() > 1) {
                    awaitVoid(l -> store.delete(id("s"), l));
                }
                super.getMetadata(streamId, listener);
            }
        };

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.awaitFinished();
        run.awaitTransport();
        assertThat(run.client.values, equalTo(range(0, 5)));
        assertThat(run.client.error.get(), instanceOf(ResourceNotFoundException.class));
        assertThat(run.client.error.get().getMessage(), equalTo(id("s")));
        assertThat(run.transportFailure(), sameInstance(run.client.error.get()));
    }

    // ---- cancellation ----

    public void testAClientThatCancelsInTheMiddleOfABatchStopsTheReadsAndReleasesThePages() {
        completeStream("s", 600, 100);
        RecordingStore storage = new RecordingStore();
        Client client = new Client(Long.MAX_VALUE);
        client.cancelOnFirstPage = true;

        Run run = start(storage, request("s"), client);

        run.awaitTransport();
        assertThat("a client that went away is not a failure", run.transportFailure(), nullValue());
        assertThat(client.values, equalTo(range(0, 100)));
        assertThat(client.completions.get(), equalTo(0));
        assertThat(client.error.get(), nullValue());
        assertThat("nothing more is read", storage.getPagesCalls.get(), equalTo(1));
        // the pages of the batch that the client did not take are released: the breaker is checked after the test
    }

    public void testATaskCancelledWhileWaitingForTheClientEndsTheStream() {
        completeStream("s", 2500, 300);
        RecordingStore storage = new RecordingStore();
        Run run = start(storage, request("s"), 0);

        TaskCancelHelper.cancel(run.task, "test");
        run.client.subscription.request(1);

        run.awaitFinished();
        run.awaitTransport();
        assertThat(run.client.error.get(), instanceOf(TaskCancelledException.class));
        assertThat(run.transportFailure(), instanceOf(TaskCancelledException.class));
        assertThat(storage.getPagesCalls.get(), equalTo(0));
    }

    /** A cancelled task must end the stream without waiting for a read that is under way. */
    public void testATaskCancelledWhileTheStorageHoldsARead() {
        createStream("s");
        AtomicReference<ActionListener<List<Page>>> held = new AtomicReference<>();
        RecordingStore storage = new RecordingStore() {
            @Override
            public void getPages(String streamId, long offset, long rows, ActionListener<List<Page>> listener) {
                held.set(listener);
            }
        };
        Run run = start(storage, request("s"), Long.MAX_VALUE);
        assertThat("the read is held", held.get(), notNullValue());

        TaskCancelHelper.cancel(run.task, "test");

        run.awaitFinished();
        run.awaitTransport();
        assertThat(run.client.error.get(), instanceOf(TaskCancelledException.class));
        assertThat(run.transportFailure(), instanceOf(TaskCancelledException.class));

        // the read ends later, with pages: they are released, and the transport action does not complete again
        held.get().onResponse(List.of(page(0, 5)));
        assertThat(run.transportOutcomes, hasSize(1));
    }

    // ---- failures ----

    public void testAFailedReadFailsTheStreamAndKeepsTheRowsThatWereDelivered() {
        completeStream("s", 2500, 300);
        IllegalStateException failure = new IllegalStateException("storage failed");
        RecordingStore storage = new RecordingStore() {
            @Override
            public void getPages(String streamId, long offset, long rows, ActionListener<List<Page>> listener) {
                if (getPagesCalls.get() >= 1) {
                    getPagesCalls.incrementAndGet();
                    listener.onFailure(failure);
                } else {
                    super.getPages(streamId, offset, rows, listener);
                }
            }
        };

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.awaitFinished();
        run.awaitTransport();
        assertThat(run.client.values, equalTo(range(0, 1000)));
        assertThat(run.client.error.get(), sameInstance(failure));
        assertThat(run.transportFailure(), sameInstance(failure));
    }

    /**
     * The last line of a read that fails says what is stored about the stream, the time its query took and its warnings, with the
     * failure of the read: not the time this request has run, which is what the listener would report by itself.
     */
    public void testAFailedReadKeepsTheStoredDetailsInTheLastLine() {
        completeStream("s", 2500, 300);
        IllegalStateException failure = new IllegalStateException("storage failed");
        MetadataStore storage = new MetadataStore() {
            @Override
            public void getPages(String streamId, long offset, long rows, ActionListener<List<Page>> listener) {
                if (getPagesCalls.get() >= 1) {
                    listener.onFailure(failure);
                } else {
                    super.getPages(streamId, offset, rows, listener);
                }
            }
        };
        storage.transform = m -> withStatus(
            m,
            StreamMetadata.Status.COMPLETE,
            List.of("w3", "w1", "w2"),
            new StreamMetadata.StreamCompletionInfo(true, 42L, 9L, 2500L, null)
        );

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.awaitFinished();
        run.awaitTransport();
        assertThat(run.client.error.get(), sameInstance(failure));
        PageStreamPublisher.StreamFooter footer = run.footer();
        assertThat(footer.status(), equalTo(500));
        assertThat(footer.error(), sameInstance(failure));
        assertThat("the time the query took, as stored", footer.tookMillis(), equalTo(42L));
        assertThat(footer.isPartial(), is(true));
        assertThat(footer.warnings(), equalTo(List.of("w3", "w1", "w2")));
    }

    public void testAFailedLookAtARunningStreamFailsTheStream() {
        createStream("s").append(5);
        IllegalStateException failure = new IllegalStateException("storage failed");
        AtomicInteger metadataReads = new AtomicInteger();
        RecordingStore storage = new RecordingStore() {
            @Override
            public void getMetadata(String streamId, ActionListener<StreamMetadata> listener) {
                // the first read is the one that found the stream, before the producer started
                if (metadataReads.incrementAndGet() > 1) {
                    listener.onFailure(failure);
                } else {
                    super.getMetadata(streamId, listener);
                }
            }
        };

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.awaitFinished();
        run.awaitTransport();
        assertThat(run.client.values, equalTo(range(0, 5)));
        assertThat(run.client.error.get(), sameInstance(failure));
        assertThat(run.transportFailure(), sameInstance(failure));
    }

    /**
     * A storage may throw where it should fail its listener. On the first read the stream was already handed to its listener, which
     * waits for it: the stream has to fail, or the response would never end.
     */
    public void testAStorageThatThrowsOnTheFirstReadFailsTheStream() {
        completeStream("s", 10, 10);
        IllegalStateException failure = new IllegalStateException("storage threw");
        RecordingStore storage = new RecordingStore() {
            @Override
            public void getPages(String streamId, long offset, long rows, ActionListener<List<Page>> listener) {
                throw failure;
            }
        };

        Run run = start(storage, request("s"), Long.MAX_VALUE);

        run.awaitFinished();
        run.awaitTransport();
        assertThat("the client is told, it is not left waiting", run.client.error.get(), sameInstance(failure));
        assertThat(run.transportFailure(), sameInstance(failure));
    }

    public void testASubscriberThatFailsOnAPageLeaksNothing() {
        completeStream("s", 600, 100);
        Client client = new Client(Long.MAX_VALUE);
        client.failOnPage = true;

        Run run = start(new RecordingStore(), request("s"), client);

        run.awaitFinished();
        run.awaitTransport();
        assertThat("the stream ends with the failure of the subscriber", client.error.get(), instanceOf(IllegalStateException.class));
        assertThat(client.error.get().getMessage(), equalTo("the subscriber failed"));
        assertThat("only the page that failed was delivered", client.pages.get(), equalTo(1));
        assertThat("the transport action completes once", run.transportOutcomes, hasSize(1));
        // the pages of the batch that were not handed to the subscriber are released: the breaker is checked after the test
    }

    // ---- completion of the transport action ----

    /**
     * The action completes when the producer has published everything, as that of {@code POST} does, and not when the client has read
     * it. The row budget ends the stream on the first read, while the client has taken one page of two.
     */
    public void testTheTransportActionCompletesOnceWhenEverythingIsPublished() {
        completeStream("s", 20, 10);
        Run run = start(new RecordingStore(), request("s", 0, 20, GetStreamResultRequest.NO_LIMIT), 1);

        assertThat("the client has read one page", run.client.values, equalTo(range(0, 10)));
        assertThat("everything is published, so the action completed", run.transportOutcomes, hasSize(1));
        assertThat(run.transportFailure(), nullValue());
        assertThat("the client has not got the end of the stream yet", run.client.completions.get(), equalTo(0));

        run.client.subscription.request(Long.MAX_VALUE);

        run.awaitFinished();
        assertThat(run.client.values, equalTo(range(0, 20)));
        // a late failure does not complete the transport action a second time
        run.resultStream.get().publisher().failStream(new RuntimeException("late"));
        assertThat(run.transportOutcomes, hasSize(1));
        assertThat(run.client.completions.get(), equalTo(1));
        assertThat(run.client.error.get(), nullValue());
    }

    /** The action does not complete while the producer still has something to publish, however much the client has read. */
    public void testTheTransportActionDoesNotCompleteBeforeEverythingIsPublished() {
        completeStream("s", 10, 10);
        Run run = start(new RecordingStore(), request("s"), 1);

        assertThat(run.client.values, equalTo(range(0, 10)));
        assertThat("the end of the result is not read yet", run.transportOutcomes, empty());

        run.client.subscription.request(1);

        run.assertEndedNormally();
        assertThat(run.transportOutcomes, hasSize(1));
    }

}
