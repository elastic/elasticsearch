/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.util.concurrent.UncategorizedExecutionException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.RendezvousSplitAssigner;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;

public class ExternalSplitBrokerTests extends ESTestCase {

    private static FileSplit split(String name) {
        return new FileSplit("test", StoragePath.of("s3://bucket/" + name), 0, 100, "csv", Map.of(), Map.of());
    }

    private static ListingContinuation continuation(String token, @Nullable Releasable page1Lease) {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(null, FileList.EMPTY, Map.of(), PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        return new ListingContinuation(seed, new ListingResume(token, 0, 0), null, page1Lease);
    }

    private static NextExternalSplitsResponse pull(ExternalSplitBroker broker, int maxSplits) throws Exception {
        PlainActionFuture<NextExternalSplitsResponse> future = new PlainActionFuture<>();
        broker.nextSplits(maxSplits, null, future);
        return future.actionGet(5, TimeUnit.SECONDS);
    }

    public void testMissingBrokerFailsClosedNeverEof() {
        ExternalSplitBrokerRegistry registry = new ExternalSplitBrokerRegistry();
        AtomicReference<TransportResponse> responseRef = new AtomicReference<>();
        AtomicReference<Exception> errorRef = new AtomicReference<>();
        TransportChannel channel = new TransportChannel() {
            @Override
            public void sendResponse(TransportResponse response) {
                responseRef.set(response);
            }

            @Override
            public void sendResponse(Exception exception) {
                errorRef.set(exception);
            }

            @Override
            public String getProfileName() {
                return "test";
            }
        };

        registry.handleRequest(new NextExternalSplitsRequest("missing-session", "hop-1", 4), channel, mock(Task.class));

        assertNull("missing broker must never return an EOF response", responseRef.get());
        assertThat(errorRef.get(), instanceOf(IllegalStateException.class));
        assertThat(errorRef.get().getMessage(), containsString("external split broker not found"));
    }

    public void testRegistryRemoveChecksBrokerIdentity() {
        ExternalSplitBrokerRegistry registry = new ExternalSplitBrokerRegistry();
        ExternalSplitBroker broker1 = new ExternalSplitBroker(new ExternalSliceQueue(List.of(split("a.csv"))), 1, () -> false);
        ExternalSplitBroker broker2 = new ExternalSplitBroker(new ExternalSliceQueue(List.of(split("b.csv"))), 1, () -> false);

        registry.register("sess-1", broker1);
        assertFalse(registry.remove("sess-1", broker2));
        assertTrue(registry.remove("sess-1", broker1));

        PlainActionFuture<NextExternalSplitsResponse> future = new PlainActionFuture<>();
        registry.handleRequest(new NextExternalSplitsRequest("sess-1", "hop-1", 4), responseChannel(future), mock(Task.class));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> future.actionGet(5, TimeUnit.SECONDS));
        assertThat(e.getMessage(), containsString("external split broker not found"));
        broker1.close();
        broker2.close();
    }

    public void testClosedBrokerFailsClosedNeverEof() throws Exception {
        AtomicBoolean cancelled = new AtomicBoolean(false);
        ExternalSplitBroker broker = new ExternalSplitBroker(new ExternalSliceQueue(List.of(split("a.csv"))), 2, cancelled::get);
        broker.close();

        IllegalStateException nonCancelled = expectThrows(IllegalStateException.class, () -> pull(broker, 4));
        assertThat(nonCancelled.getMessage(), containsString("closed"));

        cancelled.set(true);
        TaskCancelledException cancelledErr = expectThrows(TaskCancelledException.class, () -> pull(broker, 4));
        assertThat(cancelledErr.getMessage(), containsString("cancelled"));
    }

    /** Volatile {@code closed} must be visible off-lock to refill cancel on a non-cancelled broker. */
    public void testClosedFlagVisibleToRefillCancelOffLockOnSuccessfulClose() {
        AtomicReference<BooleanSupplier> capturedCancel = new AtomicReference<>();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(
            List.of(),
            (cancelSupplier, listener) -> capturedCancel.set(cancelSupplier),
            0
        );
        ExternalSplitBroker broker = new ExternalSplitBroker(queue, 1, () -> false);

        PlainActionFuture<NextExternalSplitsResponse> parked = new PlainActionFuture<>();
        broker.nextSplits(4, null, parked);
        assertNotNull(capturedCancel.get());
        assertFalse(capturedCancel.get().getAsBoolean());

        broker.close();
        assertTrue("refill cancel supplier must see volatile closed == true off-lock", capturedCancel.get().getAsBoolean());
        expectThrows(IllegalStateException.class, () -> parked.actionGet(5, TimeUnit.SECONDS));
    }

    /**
     * Cancelling a parked {@link NextExternalSplitsRequest} worker task removes and fails only that
     * waiter immediately with {@link TaskCancelledException} while leaving the shared coordinator
     * LIST alive for other hops.
     */
    public void testParkedPullTaskCancellationSettlesWithoutCancellingSharedRefill() throws Exception {
        FileSplit s1 = split("s1.csv");
        AtomicReference<BooleanSupplier> refillCancelled = new AtomicReference<>();
        AtomicReference<ActionListener<ExternalSliceQueue.RemoteBatch>> parkedRefill = new AtomicReference<>();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(List.of(), (isCancelled, listener) -> {
            refillCancelled.set(isCancelled);
            parkedRefill.set(listener);
        }, 0);

        ExternalSplitBrokerRegistry registry = new ExternalSplitBrokerRegistry();
        AtomicBoolean queryCancelled = new AtomicBoolean(false);
        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, queryCancelled::get)) {
            registry.register("sess-1", broker);

            NextExternalSplitsRequest req1 = new NextExternalSplitsRequest("sess-1", "hop-1", 2);
            CancellableTask task1 = (CancellableTask) req1.createTask(
                101L,
                "transport",
                ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
                new TaskId("worker-1", 1L),
                Map.of()
            );
            PlainActionFuture<NextExternalSplitsResponse> future1 = new PlainActionFuture<>();
            registry.handleRequest(req1, responseChannel(future1), task1);
            assertNotNull("shared refill must be in flight", parkedRefill.get());

            NextExternalSplitsRequest req2 = new NextExternalSplitsRequest("sess-1", "hop-2", 2);
            CancellableTask task2 = (CancellableTask) req2.createTask(
                102L,
                "transport",
                ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
                new TaskId("worker-2", 2L),
                Map.of()
            );
            PlainActionFuture<NextExternalSplitsResponse> future2 = new PlainActionFuture<>();
            registry.handleRequest(req2, responseChannel(future2), task2);

            // Cancel only hop-1's pull RPC while the shared LIST stays blocked.
            TaskCancelHelper.cancel(task1, "worker hop aborted");
            TaskCancelledException cancelled = expectThrows(TaskCancelledException.class, () -> future1.actionGet(5, TimeUnit.SECONDS));
            assertThat(cancelled.getMessage(), containsString("worker hop aborted"));
            assertFalse("cancelling one pull RPC must not cancel the shared refill", refillCancelled.get().getAsBoolean());
            assertFalse("other hop must stay parked waiting on shared LIST", future2.isDone());

            // When shared LIST completes, hop-2 still consumes the refill cleanly.
            parkedRefill.get().onResponse(new ExternalSliceQueue.RemoteBatch(List.of(s1), true, List.of()));
            NextExternalSplitsResponse resp2 = future2.actionGet(5, TimeUnit.SECONDS);
            assertThat(resp2.splits(), contains(s1));
            assertFalse(resp2.eof());
        }
    }

    /** Re-parking across empty filtered pages keeps task cancellation wired for the parked pull. */
    public void testReparkAcrossEmptyPagesCancelsCleanly() throws Exception {
        AtomicInteger refillCalls = new AtomicInteger();
        AtomicReference<ActionListener<ExternalSliceQueue.RemoteBatch>> page2Listener = new AtomicReference<>();
        AtomicReference<ActionListener<ExternalSliceQueue.RemoteBatch>> page3Listener = new AtomicReference<>();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(List.of(), (isCancelled, listener) -> {
            int call = refillCalls.incrementAndGet();
            if (call == 1) {
                page2Listener.set(listener);
            } else {
                page3Listener.set(listener);
            }
        }, 0);

        CancellableTask task = new CancellableTask(
            201L,
            "transport",
            ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
            "next_external_splits",
            new TaskId("worker-1", 1L),
            Map.of()
        );

        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 1, () -> false)) {
            PlainActionFuture<NextExternalSplitsResponse> future = new PlainActionFuture<>();
            broker.nextSplits(2, task, future);
            assertNotNull(page2Listener.get());

            // Complete Page 2 empty so the broker kicks Page 3 refill and re-parks the same pull request.
            page2Listener.get().onResponse(new ExternalSliceQueue.RemoteBatch(List.of(), false, List.of()));
            assertNotNull(page3Listener.get());
            assertFalse(future.isDone());

            TaskCancelHelper.cancel(task, "aborted after repark");
            TaskCancelledException cancelled = expectThrows(TaskCancelledException.class, () -> future.actionGet(5, TimeUnit.SECONDS));
            assertThat(cancelled.getMessage(), containsString("aborted after repark"));
        }
    }

    /** Multi-page broker pulls refund each page lease and decrement {@code residentFiles} immediately per poll. */
    public void testMultiPagePullsReleaseLeasesImmediatelyWithBoundedResidentFiles() throws Exception {
        FileSplit p2a = split("p2a.csv");
        FileSplit p2b = split("p2b.csv");
        FileSplit p3a = split("p3a.csv");
        FileSplit p3b = split("p3b.csv");
        AtomicInteger p1Released = new AtomicInteger();
        AtomicInteger p2Released = new AtomicInteger();
        AtomicInteger p3Released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-2", p1Released::incrementAndGet), 1, 1);
        AtomicInteger pageCalls = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            if (pageCalls.incrementAndGet() == 1) {
                listener.onResponse(
                    new SplitDiscoveryResult(List.of(p2a, p2b), 2, false, 0L, null, null, List.of()).withResume(
                        new ListingResume("tok-3", 2, 2)
                    ).withPlanningReservation(p2Released::incrementAndGet)
                );
            } else {
                listener.onResponse(
                    new SplitDiscoveryResult(List.of(p3a, p3b), 2, false, 0L, null, null, List.of()).withPlanningReservation(
                        p3Released::incrementAndGet
                    )
                );
            }
        });

        assertEquals("empty initial queue releases page-1 reservation immediately", 1, p1Released.get());
        assertEquals(0, queue.residentFiles());

        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 1, () -> false)) {
            assertThat(pull(broker, 1).splits(), contains(p2a));
            assertEquals("broker pulls must not register coordinator-side local claims", 0, queue.claimed());
            assertTrue(queue.waitForNoClaimed().isDone());
            assertEquals(0, p2Released.get());
            assertEquals("lowWater=1 prefetches page 3 while keeping page 2 + page 3 bounded", 3, queue.residentFiles());

            assertThat(pull(broker, 1).splits(), contains(p2b));
            assertEquals(0, queue.claimed());
            assertEquals("draining page 2 must immediately release its lease", 1, p2Released.get());
            assertEquals(2, queue.residentFiles());

            assertThat(pull(broker, 2).splits(), contains(p3a, p3b));
            assertEquals(0, queue.claimed());
            assertTrue(queue.waitForNoClaimed().isDone());
            assertEquals("draining page 3 must immediately release its lease", 1, p3Released.get());
            assertEquals(0, queue.residentFiles());

            assertTrue(pull(broker, 2).eof());
        }
    }

    public void testComputeBatchSizeTapering() {
        assertEquals(4, ExternalSplitBroker.computeBatchSize(20, 4, 3));
        assertEquals(3, ExternalSplitBroker.computeBatchSize(9, 4, 3));
        assertEquals(2, ExternalSplitBroker.computeBatchSize(6, 4, 3));
        assertEquals(1, ExternalSplitBroker.computeBatchSize(3, 4, 3));
        assertEquals(1, ExternalSplitBroker.computeBatchSize(1, 4, 3));
        assertEquals(1, ExternalSplitBroker.computeBatchSize(0, 4, 3));
    }

    public void testMultiWorkerPullDistributionWarningsAndEof() throws Exception {
        FileSplit s1 = split("s1.csv");
        FileSplit s2 = split("s2.csv");
        FileSplit s3 = split("s3.csv");
        FileSplit s4 = split("s4.csv");
        AtomicInteger pageCalls = new AtomicInteger();
        ExternalSliceQueue queue = ExternalSliceQueue.forRemotePull(List.of(s1, s2), (c, l) -> {
            int call = pageCalls.incrementAndGet();
            if (call == 1) {
                l.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(s3, s4), true, List.of("page-2-warn")));
            } else {
                l.onResponse(new ExternalSliceQueue.RemoteBatch(List.of(), true, List.of()));
            }
        }, 0);

        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, () -> false)) {
            NextExternalSplitsResponse r1 = pull(broker, 4);
            assertFalse(r1.eof());
            assertEquals(1, r1.splits().size());

            NextExternalSplitsResponse r2 = pull(broker, 4);
            assertFalse(r2.eof());
            assertEquals(1, r2.splits().size());

            NextExternalSplitsResponse r3 = pull(broker, 4);
            assertFalse(r3.eof());
            assertEquals(1, r3.splits().size());

            NextExternalSplitsResponse r4 = pull(broker, 4);
            assertFalse(r4.eof());
            assertEquals(1, r4.splits().size());

            NextExternalSplitsResponse eof1 = pull(broker, 4);
            assertTrue(eof1.eof());
            assertThat(eof1.splits(), empty());

            NextExternalSplitsResponse eof2 = pull(broker, 4);
            assertTrue(eof2.eof());
            assertThat(eof2.splits(), empty());

            Set<ExternalSplit> delivered = new HashSet<>();
            delivered.addAll(r1.splits());
            delivered.addAll(r2.splits());
            delivered.addAll(r3.splits());
            delivered.addAll(r4.splits());
            assertEquals(Set.of(s1, s2, s3, s4), delivered);

            List<String> allWarnings = new ArrayList<>();
            allWarnings.addAll(r3.warnings());
            allWarnings.addAll(r4.warnings());
            allWarnings.addAll(eof1.warnings());
            allWarnings.addAll(eof2.warnings());
            assertThat(allWarnings, contains("page-2-warn"));
        }
    }

    public void testSingleFlightRefillWakesParkedPullsAndRefillFailureFailsAllWaiters() throws Exception {
        FileSplit s1 = split("s1.csv");
        FileSplit s2 = split("s2.csv");
        AtomicInteger refillCount = new AtomicInteger();
        AtomicReference<ActionListener<ExternalSliceQueue.RemoteBatch>> pendingRefill = new AtomicReference<>();
        CountDownLatch refillStarted = new CountDownLatch(1);

        ExternalSliceQueue okQueue = ExternalSliceQueue.forRemotePull(List.of(), (c, l) -> {
            refillCount.incrementAndGet();
            pendingRefill.set(l);
            refillStarted.countDown();
        }, 0);

        try (ExternalSplitBroker broker = new ExternalSplitBroker(okQueue, 2, () -> false)) {
            PlainActionFuture<NextExternalSplitsResponse> f1 = new PlainActionFuture<>();
            PlainActionFuture<NextExternalSplitsResponse> f2 = new PlainActionFuture<>();
            broker.nextSplits(4, null, f1);
            assertTrue(refillStarted.await(5, TimeUnit.SECONDS));
            broker.nextSplits(4, null, f2);
            assertEquals("concurrent pulls must share one in-flight refill", 1, refillCount.get());

            pendingRefill.get().onResponse(new ExternalSliceQueue.RemoteBatch(List.of(s1, s2), false, List.of()));
            NextExternalSplitsResponse r1 = f1.actionGet(5, TimeUnit.SECONDS);
            NextExternalSplitsResponse r2 = f2.actionGet(5, TimeUnit.SECONDS);
            assertEquals(Set.of(s1, s2), Set.of(r1.splits().get(0), r2.splits().get(0)));
        }

        // Failure case: refill error must fail every parked pull (never return eof = true).
        AtomicReference<ActionListener<ExternalSliceQueue.RemoteBatch>> failingRefill = new AtomicReference<>();
        ExternalSliceQueue failQueue = ExternalSliceQueue.forRemotePull(List.of(), (c, l) -> failingRefill.set(l), 0);
        try (ExternalSplitBroker broker = new ExternalSplitBroker(failQueue, 2, () -> false)) {
            PlainActionFuture<NextExternalSplitsResponse> f1 = new PlainActionFuture<>();
            PlainActionFuture<NextExternalSplitsResponse> f2 = new PlainActionFuture<>();
            broker.nextSplits(4, null, f1);
            broker.nextSplits(4, null, f2);
            failingRefill.get().onFailure(new IOException("listing failed"));

            UncategorizedExecutionException e1 = expectThrows(
                UncategorizedExecutionException.class,
                () -> f1.actionGet(5, TimeUnit.SECONDS)
            );
            UncategorizedExecutionException e2 = expectThrows(
                UncategorizedExecutionException.class,
                () -> f2.actionGet(5, TimeUnit.SECONDS)
            );
            assertEquals("listing failed", ExceptionsHelper.unwrap(e1, IOException.class).getMessage());
            assertEquals("listing failed", ExceptionsHelper.unwrap(e2, IOException.class).getMessage());
        }
    }

    public void testRequestResponseAndRefSerialization() throws IOException {
        expectThrows(IllegalArgumentException.class, () -> new NextExternalSplitsRequest("", "hop", 1));
        expectThrows(IllegalArgumentException.class, () -> new NextExternalSplitsRequest("sess", "", 1));
        expectThrows(IllegalArgumentException.class, () -> new NextExternalSplitsRequest("sess", "hop", 0));

        expectThrows(IllegalArgumentException.class, () -> new DynamicSplitSourceRef("", "coord", 1));
        expectThrows(IllegalArgumentException.class, () -> new DynamicSplitSourceRef("sess", "", 1));
        expectThrows(IllegalArgumentException.class, () -> new DynamicSplitSourceRef("sess", "coord", 0));

        NextExternalSplitsRequest req = new NextExternalSplitsRequest("sess-1", "hop-9", 6);
        assertThat(req.createTask(1L, "transport", "act", new TaskId("n1", 2L), Map.of()), instanceOf(CancellableTask.class));
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            req.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                NextExternalSplitsRequest decoded = new NextExternalSplitsRequest(in);
                assertEquals("sess-1", decoded.sessionId());
                assertEquals("hop-9", decoded.hopSessionId());
                assertEquals(6, decoded.maxSplits());
            }
        }

        DynamicSplitSourceRef ref = new DynamicSplitSourceRef("sess-1", "coord-1", 4);
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            ref.writeTo(out);
            try (StreamInput in = out.bytes().streamInput()) {
                assertEquals(ref, DynamicSplitSourceRef.readFrom(in));
            }
        }

        FileSplit s1 = split("a.csv");
        NextExternalSplitsResponse resp = new NextExternalSplitsResponse(List.of(s1), true, List.of("warn-1"));
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            resp.writeTo(out);
            try (
                StreamInput in = new NamedWriteableAwareStreamInput(
                    out.bytes().streamInput(),
                    new NamedWriteableRegistry(List.of(FileSplit.ENTRY))
                )
            ) {
                NextExternalSplitsResponse decoded = new NextExternalSplitsResponse(in);
                assertThat(decoded.splits(), equalTo(List.of(s1)));
                assertTrue(decoded.eof());
                assertThat(decoded.warnings(), contains("warn-1"));
            }
        }
    }

    public void testSetupSplitBrokerTracksDispatchedFirstPageAgainstResidencyAndReleases() {
        AtomicInteger page1Releases = new AtomicInteger();
        ListingContinuation continuation = continuation("tok-2", page1Releases::incrementAndGet);
        ExternalSourceExec source = new ExternalSourceExec(Source.EMPTY, "s3://bucket/*.csv", "csv", List.of(), Map.of(), Map.of(), null)
            .withListingContinuation(continuation);
        ExchangeSinkExec plan = new ExchangeSinkExec(Source.EMPTY, List.of(), false, source);
        ExternalDistributionPlan distributionPlan = new ExternalDistributionPlan(
            Map.of("n1", List.of(split("p1-a.csv")), "n2", List.of(split("p1-b.csv"))),
            true
        );
        ExternalSplitBrokerRegistry registry = new ExternalSplitBrokerRegistry();
        AtomicReference<ExternalSplitBroker> brokerRef = new AtomicReference<>();

        ComputeService.SplitBrokerSetup setup = ComputeService.setupSplitBroker(
            "sess-setup",
            "coord-0",
            plan,
            distributionPlan,
            1,
            2,
            () -> false,
            null,
            registry,
            brokerRef
        );
        ExternalSplitBroker broker = brokerRef.get();
        assertNotNull(broker);
        assertNotNull(setup.firstPageReservation());
        assertEquals("dispatch-held page 1 files must count in coordinator residentFiles", 2, broker.queue().residentFiles());
        assertEquals(0, page1Releases.get());

        // Initial handoff releases the dispatch-held page-1 slot, residentFiles, and reservation once.
        Releasables.closeExpectNoException(setup.firstPageReservation());
        assertEquals(0, broker.queue().residentFiles());
        assertEquals(1, page1Releases.get());

        // Broker/queue cleanup remains idempotent after handoff.
        ComputeService.cleanupExternalDistribution(
            "sess-setup",
            () -> {},
            new AtomicReference<>(),
            registry,
            broker,
            new AtomicReference<>(setup.firstPageReservation())
        );
        assertEquals(1, page1Releases.get());
        assertFalse(registry.remove("sess-setup", broker));
    }

    public void testBrokerDefersPullWhileDispatchHoldsExceedActiveCapAndServesOnRelease() throws Exception {
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-3", null), 2, 0);
        queue.enableStrictResidency();
        Releasable hold1 = queue.holdDispatchedPage(List.of(split("p1-a.csv")), () -> {});
        Releasable hold2 = queue.holdDispatchedPage(List.of(split("p2-a.csv")), () -> {});
        assertNotNull(hold1);
        assertNotNull(hold2);

        AtomicInteger planCalls = new AtomicInteger();
        queue.setPrefetch((cont, cancelled, listener) -> {
            FileList files = GlobExpander.truncatedFileListOf(
                List.of(new StorageEntry(StoragePath.of("s3://bucket/p3-a.csv"), 10, Instant.EPOCH)),
                "s3://bucket/*.csv"
            );
            listener.onResponse(new ExternalSliceQueue.PrefetchedPage(files, null, List.of(), cont.resume(), null));
        });
        queue.setPlanPage((page, cont, cancelled, listener) -> {
            planCalls.incrementAndGet();
            listener.onResponse(new SplitDiscoveryResult(List.of(split("p3-a.csv")), 1, false, 0L, null, null, List.of()));
        });
        queue.kickPrefetch();

        ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, () -> false);
        PlainActionFuture<NextExternalSplitsResponse> pullFuture = new PlainActionFuture<>();
        broker.nextSplits(1, null, pullFuture);
        assertFalse("broker pull must stay parked while two dispatch-held pages are active", pullFuture.isDone());
        assertEquals(0, planCalls.get());

        // Releasing one hold drops active pages below 2, waking the broker pull to plan and serve page 3.
        hold1.close();
        NextExternalSplitsResponse resp = pullFuture.actionGet(5, TimeUnit.SECONDS);
        assertEquals(1, planCalls.get());
        assertEquals(List.of(split("p3-a.csv")), resp.splits());
        hold2.close();
        assertTrue(pull(broker, 1).eof());
        broker.close();
    }

    /** Verifies {@link ExternalSplitBroker} records empty waits strictly when a pull genuinely parks. */
    public void testParkedPullRecordsEmptyWaitAndReadyPullDoesNot() throws Exception {
        FileSplit p1 = split("p1.csv");
        FileSplit p2 = split("p2.csv");
        FileSplit p3 = split("p3.csv");
        ExternalPlanningIo io = new ExternalPlanningIo();
        SplitDiscoveryContext seed = new SplitDiscoveryContext(null, FileList.EMPTY, Map.of(), PartitionMetadata.EMPTY, List.of())
            .withPagedListing(true);
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(p1), new ListingContinuation(seed, new ListingResume("tok-2", 0, 0), io));
        AtomicInteger refillCalls = new AtomicInteger();
        AtomicReference<ActionListener<SplitDiscoveryResult>> parkedListener = new AtomicReference<>();
        queue.setRefill((cont, cancelled, listener) -> {
            if (refillCalls.getAndIncrement() == 0) {
                parkedListener.set(listener);
            } else {
                listener.onResponse(new SplitDiscoveryResult(List.of(p3), 1, false, 0L, null, null, List.of()));
            }
        });

        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 1, () -> false)) {
            // Pull from ready Page 1 splits: no refill, no empty wait.
            assertThat(pull(broker, 1).splits(), contains(p1));
            assertEquals(new ExternalPlanningIo.RefillPagingStats(0, 0), io.snapshotAndResetRefillPagingStats());

            // Queue is empty and Page 2 refill stays in flight: broker pull genuinely parks.
            PlainActionFuture<NextExternalSplitsResponse> parked = new PlainActionFuture<>();
            broker.nextSplits(1, null, parked);
            assertFalse(parked.isDone());
            assertNotNull(parkedListener.get());
            assertEquals(new ExternalPlanningIo.RefillPagingStats(0, 1), io.snapshotAndResetRefillPagingStats());

            // Completing Page 2 serves p2 and records 1 refill page with no extra wait.
            parkedListener.get()
                .onResponse(
                    new SplitDiscoveryResult(List.of(p2), 1, false, 0L, null, null, List.of()).withResume(new ListingResume("tok-3", 1, 1))
                );
            assertThat(parked.actionGet(5, TimeUnit.SECONDS).splits(), contains(p2));
            assertEquals(new ExternalPlanningIo.RefillPagingStats(1, 0), io.snapshotAndResetRefillPagingStats());

            // Synchronous ready refill serves p3 without parking: 1 refill page, 0 empty waits.
            assertThat(pull(broker, 1).splits(), contains(p3));
            assertEquals(new ExternalPlanningIo.RefillPagingStats(1, 0), io.snapshotAndResetRefillPagingStats());
        }
    }

    public void testBrokerAffinityPrefersPullerSplitsAndPreservesLeaseRelease() throws Exception {
        List<String> candidates = List.of("node-a", "node-b");
        FileSplit forA1 = null;
        FileSplit forB1 = null;
        FileSplit forA2 = null;
        for (int i = 0; i < 100 && (forA1 == null || forB1 == null || forA2 == null); i++) {
            FileSplit candidate = split("aff-" + i + ".parquet");
            String owner = RendezvousSplitAssigner.preferredNodeId(candidate, candidates);
            if ("node-a".equals(owner)) {
                if (forA1 == null) {
                    forA1 = candidate;
                } else if (forA2 == null) {
                    forA2 = candidate;
                }
            } else if ("node-b".equals(owner) && forB1 == null) {
                forB1 = candidate;
            }
        }
        assertNotNull(forA1);
        assertNotNull(forA2);
        assertNotNull(forB1);

        AtomicInteger pageReleased = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(
            List.of(forB1, forA1, forA2),
            continuation("tok-aff", pageReleased::incrementAndGet),
            0,
            0
        );
        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, () -> false, candidates, true)) {
            PlainActionFuture<NextExternalSplitsResponse> pullA = new PlainActionFuture<>();
            broker.nextSplits(1, "node-a", null, pullA);
            assertThat(pullA.actionGet(5, TimeUnit.SECONDS).splits(), contains(forA1));
            assertEquals("lease stays held until all splits on page are polled", 0, pageReleased.get());

            PlainActionFuture<NextExternalSplitsResponse> pullB = new PlainActionFuture<>();
            broker.nextSplits(1, "node-b", null, pullB);
            assertThat(pullB.actionGet(5, TimeUnit.SECONDS).splits(), contains(forB1));
            assertEquals(0, pageReleased.get());

            PlainActionFuture<NextExternalSplitsResponse> pullLast = new PlainActionFuture<>();
            broker.nextSplits(1, "node-c", null, pullLast);
            assertThat(pullLast.actionGet(5, TimeUnit.SECONDS).splits(), contains(forA2));
            assertEquals("draining final split immediately releases page lease", 1, pageReleased.get());
            assertEquals(0, queue.residentFiles());
        }
    }

    public void testMultiPagePullsReleaseLeasesWithAffinityEnabled() throws Exception {
        FileSplit p2a = split("p2a.csv");
        FileSplit p2b = split("p2b.csv");
        FileSplit p3a = split("p3a.csv");
        FileSplit p3b = split("p3b.csv");
        AtomicInteger p1Released = new AtomicInteger();
        AtomicInteger p2Released = new AtomicInteger();
        AtomicInteger p3Released = new AtomicInteger();
        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), continuation("tok-2", p1Released::incrementAndGet), 1, 1);
        AtomicInteger pageCalls = new AtomicInteger();
        queue.setRefill((cont, cancelled, listener) -> {
            if (pageCalls.incrementAndGet() == 1) {
                listener.onResponse(
                    new SplitDiscoveryResult(List.of(p2a, p2b), 2, false, 0L, null, null, List.of()).withResume(
                        new ListingResume("tok-3", 2, 2)
                    ).withPlanningReservation(p2Released::incrementAndGet)
                );
            } else {
                listener.onResponse(
                    new SplitDiscoveryResult(List.of(p3a, p3b), 2, false, 0L, null, null, List.of()).withPlanningReservation(
                        p3Released::incrementAndGet
                    )
                );
            }
        });

        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, () -> false, List.of("node-a", "node-b"), true)) {
            PlainActionFuture<NextExternalSplitsResponse> f1 = new PlainActionFuture<>();
            broker.nextSplits(1, "node-a", null, f1);
            assertEquals(1, f1.actionGet(5, TimeUnit.SECONDS).splits().size());
            assertEquals(0, queue.claimed());
            assertEquals("page-2 lease must remain held after 1 of 2 splits polled", 0, p2Released.get());
            assertEquals(3, queue.residentFiles());

            PlainActionFuture<NextExternalSplitsResponse> f2 = new PlainActionFuture<>();
            broker.nextSplits(1, "node-b", null, f2);
            assertEquals(1, f2.actionGet(5, TimeUnit.SECONDS).splits().size());
            assertEquals("draining page 2 must immediately release its lease", 1, p2Released.get());
            assertEquals(2, queue.residentFiles());

            PlainActionFuture<NextExternalSplitsResponse> f3 = new PlainActionFuture<>();
            broker.nextSplits(2, "node-a", null, f3);
            assertEquals("tapering with workerCount=2 serves 1 of 2 remaining", 1, f3.actionGet(5, TimeUnit.SECONDS).splits().size());
            assertEquals("page-3 lease stays held until final split polled", 0, p3Released.get());
            assertEquals(1, queue.residentFiles());

            PlainActionFuture<NextExternalSplitsResponse> f4 = new PlainActionFuture<>();
            broker.nextSplits(2, "node-b", null, f4);
            assertEquals(1, f4.actionGet(5, TimeUnit.SECONDS).splits().size());
            assertEquals("draining page 3 must immediately release its lease", 1, p3Released.get());
            assertEquals(0, queue.residentFiles());
        }
    }

    public void testRegistryExtractsPullerNodeIdFromParentTask() throws Exception {
        List<String> candidates = List.of("node-a", "node-b");
        FileSplit forA = null;
        FileSplit forB = null;
        for (int i = 0; i < 100 && (forA == null || forB == null); i++) {
            FileSplit candidate = split("reg-" + i + ".parquet");
            String owner = RendezvousSplitAssigner.preferredNodeId(candidate, candidates);
            if ("node-a".equals(owner) && forA == null) {
                forA = candidate;
            } else if ("node-b".equals(owner) && forB == null) {
                forB = candidate;
            }
        }
        assertNotNull(forA);
        assertNotNull(forB);

        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(forB, forA), continuation("tok-reg", null), 0, 0);
        ExternalSplitBrokerRegistry registry = new ExternalSplitBrokerRegistry();
        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, () -> false, candidates, true)) {
            registry.register("sess-reg", broker);

            // Task with parent on node-a must pull node-a's preferred split (forA) ahead of head (forB).
            NextExternalSplitsRequest reqA = new NextExternalSplitsRequest("sess-reg", "hop-a", 1);
            CancellableTask taskA = (CancellableTask) reqA.createTask(
                201L,
                "transport",
                ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
                new TaskId("node-a", 1L),
                Map.of()
            );
            PlainActionFuture<NextExternalSplitsResponse> futureA = new PlainActionFuture<>();
            registry.handleRequest(reqA, responseChannel(futureA), taskA);
            assertThat(futureA.actionGet(5, TimeUnit.SECONDS).splits(), contains(forA));

            // Task with EMPTY_TASK_ID parent falls back cleanly to plain FIFO (forB).
            NextExternalSplitsRequest reqEmpty = new NextExternalSplitsRequest("sess-reg", "hop-empty", 1);
            CancellableTask taskEmpty = (CancellableTask) reqEmpty.createTask(
                202L,
                "transport",
                ComputeService.NEXT_EXTERNAL_SPLITS_ACTION_NAME,
                TaskId.EMPTY_TASK_ID,
                Map.of()
            );
            PlainActionFuture<NextExternalSplitsResponse> futureEmpty = new PlainActionFuture<>();
            registry.handleRequest(reqEmpty, responseChannel(futureEmpty), taskEmpty);
            assertThat(futureEmpty.actionGet(5, TimeUnit.SECONDS).splits(), contains(forB));
        }
    }

    public void testBrokerAffinityIgnoresUnknownPullerAndUsesFifo() throws Exception {
        List<String> candidates = List.of("node-a", "node-b");
        FileSplit forA = null;
        FileSplit forB = null;
        for (int i = 0; i < 100 && (forA == null || forB == null); i++) {
            FileSplit candidate = split("unk-" + i + ".parquet");
            String owner = RendezvousSplitAssigner.preferredNodeId(candidate, candidates);
            if ("node-a".equals(owner) && forA == null) {
                forA = candidate;
            } else if ("node-b".equals(owner) && forB == null) {
                forB = candidate;
            }
        }
        assertNotNull(forA);
        assertNotNull(forB);

        ExternalSliceQueue queue = new ExternalSliceQueue(List.of(forB, forA), continuation("tok-unk", null), 0, 0);
        try (ExternalSplitBroker broker = new ExternalSplitBroker(queue, 2, () -> false, candidates, true)) {
            // Unknown puller takes plain FIFO head (forB) without mutating the candidate set.
            PlainActionFuture<NextExternalSplitsResponse> pullUnknown = new PlainActionFuture<>();
            broker.nextSplits(1, "node-unknown", null, pullUnknown);
            assertThat(pullUnknown.actionGet(5, TimeUnit.SECONDS).splits(), contains(forB));

            PlainActionFuture<NextExternalSplitsResponse> pullA = new PlainActionFuture<>();
            broker.nextSplits(1, "node-a", null, pullA);
            assertThat(pullA.actionGet(5, TimeUnit.SECONDS).splits(), contains(forA));
        }
    }

    private static TransportChannel responseChannel(PlainActionFuture<NextExternalSplitsResponse> future) {
        return new TransportChannel() {
            @Override
            public void sendResponse(TransportResponse response) {
                future.onResponse((NextExternalSplitsResponse) response);
            }

            @Override
            public void sendResponse(Exception exception) {
                future.onFailure(exception);
            }

            @Override
            public String getProfileName() {
                return "test";
            }
        };
    }
}
