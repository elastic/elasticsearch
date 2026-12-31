/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.rest;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.common.bytes.BytesReferenceTestUtils.equalBytes;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class OffThreadXContentResponseTests extends ESTestCase {

    /** Fails the test, when it ends, if a rendered chunk was not released. */
    private final BigArrays mockBigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService());

    /**
     * A response of many rows, with names and values that repeat so that the formats that refer back to them (SMILE) and the ones that
     * keep an indentation (YAML) have state that has to survive from one chunk, and one thread, to the next.
     */
    private static ChunkedToXContent rows(int count, AtomicInteger rendered, List<String> renderingThreads) {
        return params -> Iterators.concat(
            Iterators.single((b, p) -> b.startObject().startArray("rows")),
            Iterators.map(Iterators.forRange(0, count, i -> i), i -> (b, p) -> {
                rendered.incrementAndGet();
                if (renderingThreads != null) {
                    renderingThreads.add(Thread.currentThread().getName());
                }
                b.startObject()
                    .field("id", i)
                    .field("name", "row-" + (i % 7))
                    .field("payload", Map.of("a", "x".repeat(i % 50), "b", List.of(i, i + 1)))
                    .endObject();
                b.flush();
                return b;
            }),
            Iterators.single((b, p) -> b.endArray().endObject())
        );
    }

    private FakeRestChannel channel(XContentType type, boolean pretty) {
        final var request = new FakeRestRequest.Builder(xContentRegistry()).withContent(BytesArray.EMPTY, type)
            .withParams(pretty ? Map.of("pretty", "true") : Map.of())
            .build();
        return new FakeRestChannel(request, randomBoolean());
    }

    private static BytesReference drainSingleThreaded(ChunkedRestResponseBodyPart firstPart) throws Exception {
        final List<BytesReference> chunks = new ArrayList<>();
        var part = firstPart;
        while (true) {
            while (part.isPartComplete() == false) {
                try (var chunk = part.encodeChunk(randomIntBetween(2, 10), BytesRefRecycler.NON_RECYCLING_INSTANCE)) {
                    chunks.add(new BytesArray(BytesReference.toBytes(chunk)));
                }
            }
            if (part.isLastPart()) {
                break;
            }
            final var next = new PlainActionFuture<ChunkedRestResponseBodyPart>();
            part.getNextPart(next);
            part = next.get(10, TimeUnit.SECONDS);
        }
        return CompositeBytesReference.of(chunks.toArray(new BytesReference[0]));
    }

    /**
     * The bytes are exactly what {@link ChunkedRestResponseBodyPart#fromXContent} produces, in every format, compact and pretty, with the
     * response cut into chunks and parts of various sizes and each part rendered by a different thread.
     */
    public void testSameBytesAsRenderingOnTheCallingThread() throws Exception {
        final ExecutorService executor = Executors.newFixedThreadPool(randomIntBetween(1, 4));
        try {
            for (final var type : XContentType.values()) {
                for (final boolean pretty : new boolean[] { false, true }) {
                    final int count = randomIntBetween(1, 300);
                    final var expected = drainSingleThreaded(
                        ChunkedRestResponseBodyPart.fromXContent(
                            rows(count, new AtomicInteger(), null),
                            ToXContent.EMPTY_PARAMS,
                            channel(type, pretty)
                        )
                    );
                    final var released = new AtomicBoolean();
                    try (
                        var response = OffThreadXContentResponse.create(
                            rows(count, new AtomicInteger(), null),
                            ToXContent.EMPTY_PARAMS,
                            channel(type, pretty),
                            executor,
                            BigArrays.NON_RECYCLING_INSTANCE,
                            () -> assertTrue(released.compareAndSet(false, true)),
                            randomIntBetween(1, 2000),
                            randomIntBetween(1, 8000)
                        )
                    ) {
                        assertThat(
                            "type [" + type + "] pretty [" + pretty + "]",
                            drainSingleThreaded(response.firstBodyPart()),
                            equalBytes(expected)
                        );
                        assertFalse("the resources are held until the response is closed", released.get());
                    }
                    assertTrue(released.get());
                }
            }
        } finally {
            terminate(executor);
        }
    }

    public void testContentType() throws Exception {
        for (final var type : XContentType.values()) {
            try (
                var response = OffThreadXContentResponse.create(
                    rows(3, new AtomicInteger(), null),
                    ToXContent.EMPTY_PARAMS,
                    channel(type, false),
                    Runnable::run,
                    BigArrays.NON_RECYCLING_INSTANCE,
                    () -> {}
                )
            ) {
                assertThat(
                    response.firstBodyPart().getResponseContentTypeString(),
                    equalTo(
                        ChunkedRestResponseBodyPart.fromXContent(
                            rows(3, new AtomicInteger(), null),
                            ToXContent.EMPTY_PARAMS,
                            channel(type, false)
                        ).getResponseContentTypeString()
                    )
                );
            }
        }
    }

    /** Everything after the first part is rendered by the executor, and none of it by the thread that sends the chunks. */
    public void testLaterPartsAreRenderedOnTheExecutor() throws Exception {
        final var renderingThreads = java.util.Collections.synchronizedList(new ArrayList<String>());
        final ExecutorService executor = Executors.newSingleThreadExecutor(r -> new Thread(r, "off-thread-test-executor"));
        try (
            var response = OffThreadXContentResponse.create(
                rows(200, new AtomicInteger(), renderingThreads),
                ToXContent.EMPTY_PARAMS,
                channel(randomFrom(XContentType.values()), randomBoolean()),
                executor,
                BigArrays.NON_RECYCLING_INSTANCE,
                () -> {},
                100,
                500
            )
        ) {
            drainSingleThreaded(response.firstBodyPart());
        } finally {
            terminate(executor);
        }
        final var testThread = Thread.currentThread().getName();
        assertThat(renderingThreads, hasSize(200));
        assertThat("the first part is rendered by the caller", renderingThreads.get(0), equalTo(testThread));
        assertThat("later parts are rendered by the executor", renderingThreads.get(199), equalTo("off-thread-test-executor"));
        // Once the executor has taken over, the thread that sends the chunks never renders again.
        final int firstOnExecutor = renderingThreads.indexOf("off-thread-test-executor");
        assertThat(firstOnExecutor, greaterThan(0));
        assertThat(renderingThreads.subList(firstOnExecutor, 200), not(org.hamcrest.Matchers.hasItem(testThread)));
    }

    /**
     * The response is rendered one part ahead of what is being sent, no further: nothing is scheduled until the transmission of a part
     * starts, and then one part is.
     */
    public void testRendersOnePartAhead() throws Exception {
        final var queue = new ArrayDeque<Runnable>();
        final var rendered = new AtomicInteger();
        try (
            var response = OffThreadXContentResponse.create(
                rows(100, rendered, null),
                ToXContent.EMPTY_PARAMS,
                channel(XContentType.JSON, false),
                queue::add,
                BigArrays.NON_RECYCLING_INSTANCE,
                () -> {},
                1,
                1000
            )
        ) {
            // Every row is a chunk, and a part is a number of them.
            final int afterFirstPart = rendered.get();
            assertThat(afterFirstPart, greaterThan(0));
            assertThat("nothing is scheduled before the transmission starts", queue.size(), equalTo(0));

            var part = response.firstBodyPart();
            part.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
            assertFalse("the part has more chunks", part.isPartComplete());
            assertThat("the next part is scheduled when the first chunk is requested", queue.size(), equalTo(1));
            assertThat("and not rendered yet", rendered.get(), equalTo(afterFirstPart));

            part.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
            assertThat("asking for more chunks of the same part does not schedule another", queue.size(), equalTo(1));

            queue.poll().run();
            assertThat(rendered.get(), greaterThan(afterFirstPart));
            assertThat("a part that is rendered does not start the rendering of the part after it", queue.size(), equalTo(0));

            final var next = new PlainActionFuture<ChunkedRestResponseBodyPart>();
            // The first part has more chunks: drain it, as the REST layer does, before it asks for the next.
            while (part.isPartComplete() == false) {
                part.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
            }
            part.getNextPart(next);
            assertTrue("the next part is the one that was rendered ahead", next.isDone());
            assertThat(queue.size(), equalTo(0));
            part = next.get();
            part.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
            assertThat("sending the next part schedules the one after it", queue.size(), equalTo(1));
        }
    }

    /** Closing the response while there are parts that were rendered and not sent releases their bytes. */
    public void testCloseReleasesWhatWasNotSent() throws Exception {
        final var queue = new ArrayDeque<Runnable>();
        final var released = new AtomicBoolean();
        final var response = OffThreadXContentResponse.create(
            rows(100, new AtomicInteger(), null),
            ToXContent.EMPTY_PARAMS,
            channel(randomFrom(XContentType.values()), randomBoolean()),
            queue::add,
            mockBigArrays,
            () -> released.set(true),
            1,
            1
        );
        final var first = response.firstBodyPart();
        first.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        queue.poll().run(); // the next part is rendered, and nobody is going to ask for it
        final var next = new PlainActionFuture<ChunkedRestResponseBodyPart>();
        first.getNextPart(next);

        response.close();
        assertTrue("the resources are released", released.get());
        response.close(); // closing again does nothing
        expectThrows(TaskCancelledException.class, () -> first.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE));
        // mockBigArrays checks that nothing is left allocated when the test ends.
    }

    /** A part that is being rendered when the response is closed is released when it is done, and the resources stay until then. */
    public void testCloseWhileAPartIsBeingRendered() throws Exception {
        final var queue = new ArrayDeque<Runnable>();
        final var released = new AtomicBoolean();
        final var insideRendering = new AtomicBoolean();
        final var closeDuringRendering = new ArrayList<Runnable>();
        final var resourcesReleasedDuringRendering = new AtomicBoolean();
        final var rows = (ChunkedToXContent) params -> Iterators.concat(
            Iterators.single((b, p) -> b.startObject().startArray("rows")),
            Iterators.map(Iterators.forRange(0, 500, i -> i), i -> (b, p) -> {
                if (insideRendering.get()) {
                    closeDuringRendering.forEach(Runnable::run);
                    closeDuringRendering.clear();
                    resourcesReleasedDuringRendering.compareAndSet(false, released.get());
                }
                {
                    b.value(i);
                    b.flush();
                    return b;
                }
            }),
            Iterators.single((b, p) -> b.endArray().endObject())
        );
        final var response = OffThreadXContentResponse.create(
            rows,
            ToXContent.EMPTY_PARAMS,
            channel(XContentType.JSON, false),
            queue::add,
            mockBigArrays,
            () -> released.set(true),
            1,
            100
        );
        closeDuringRendering.add(response::close);
        final var first = response.firstBodyPart();
        first.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        final var next = new PlainActionFuture<ChunkedRestResponseBodyPart>();
        first.getNextPart(next);
        insideRendering.set(true);
        queue.poll().run();
        assertFalse("the resources are not released while a part is rendered", resourcesReleasedDuringRendering.get());
        assertTrue("they are released when the rendering is done", released.get());
        final var failure = expectThrows(Exception.class, () -> next.get(10, TimeUnit.SECONDS));
        assertThat(ExceptionsHelperCause.unwrap(failure), instanceOf(TaskCancelledException.class));
    }

    public void testFailureWhileRenderingALaterPart() throws Exception {
        final var queue = new ArrayDeque<Runnable>();
        final var rows = (ChunkedToXContent) params -> Iterators.concat(
            Iterators.single((b, p) -> b.startObject().startArray("rows")),
            Iterators.map(Iterators.forRange(0, 500, i -> i), i -> (b, p) -> {
                if (i == 300) {
                    throw new IOException("simulated failure at row " + i);
                }
                {
                    b.value(i);
                    b.flush();
                    return b;
                }
            }),
            Iterators.single((b, p) -> b.endArray().endObject())
        );
        try (
            var response = OffThreadXContentResponse.create(
                rows,
                ToXContent.EMPTY_PARAMS,
                channel(XContentType.JSON, false),
                queue::add,
                mockBigArrays,
                () -> {},
                1,
                100
            )
        ) {
            var part = response.firstBodyPart();
            Exception failure = null;
            while (failure == null) {
                part.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
                while (part.isPartComplete() == false) {
                    part.encodeChunk(1, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
                }
                final var next = new PlainActionFuture<ChunkedRestResponseBodyPart>();
                part.getNextPart(next);
                queue.poll().run();
                try {
                    part = next.get(10, TimeUnit.SECONDS);
                } catch (Exception e) {
                    failure = e;
                }
            }
            assertThat(ExceptionsHelperCause.unwrap(failure).getMessage(), containsString("simulated failure at row 300"));
        }
    }

    /** A rejection of the task must not cut off a response that is being sent: the part is rendered by the caller instead. */
    public void testExecutorRejectingTheTaskRendersOnTheCaller() throws Exception {
        final var expected = drainSingleThreaded(
            ChunkedRestResponseBodyPart.fromXContent(
                rows(100, new AtomicInteger(), null),
                ToXContent.EMPTY_PARAMS,
                channel(XContentType.JSON, false)
            )
        );
        final var rejections = new AtomicInteger();
        try (
            var response = OffThreadXContentResponse.create(
                rows(100, new AtomicInteger(), null),
                ToXContent.EMPTY_PARAMS,
                channel(XContentType.JSON, false),
                r -> {
                    rejections.incrementAndGet();
                    throw randomBoolean()
                        ? new java.util.concurrent.RejectedExecutionException("shutting down")
                        : new org.elasticsearch.common.util.concurrent.EsRejectedExecutionException("queue full");
                },
                mockBigArrays,
                () -> {},
                1,
                300
            )
        ) {
            assertThat(drainSingleThreaded(response.firstBodyPart()), equalBytes(expected));
            assertThat(rejections.get(), greaterThan(0));
        }
    }

    /**
     * A failure in the first part is thrown to the caller, which has not sent anything and still owns the resources.
     */
    public void testFailureWhileRenderingTheFirstPart() {
        final var released = new AtomicBoolean();
        final ChunkedToXContent failing = params -> Iterators.single((b, p) -> { throw new IOException("simulated"); });
        expectThrows(
            IOException.class,
            () -> OffThreadXContentResponse.create(
                failing,
                ToXContent.EMPTY_PARAMS,
                channel(XContentType.JSON, false),
                Runnable::run,
                mockBigArrays,
                () -> released.set(true)
            )
        );
        assertFalse("the caller still owns the resources", released.get());
    }

    /** The response lives until it has been written, so it must not keep the {@link ChunkedToXContent} reachable. */
    public void testDoesNotRetainChunkedToXContent() throws Exception {
        final var channel = channel(XContentType.JSON, false);
        final var holder = new Object[1];
        final var response = responseOfUnreferencedXContent(channel, holder);
        final var ref = (java.lang.ref.WeakReference<?>) holder[0];
        try (response) {
            assertBusy(() -> {
                System.gc();
                assertNull(ref.get());
            });
            assertThat(drainSingleThreaded(response.firstBodyPart()).utf8ToString(), equalTo("{}"));
        }
    }

    private OffThreadXContentResponse responseOfUnreferencedXContent(RestChannel channel, Object[] holder) throws IOException {
        final ChunkedToXContent source = new EmptyObject();
        holder[0] = new java.lang.ref.WeakReference<>(source);
        return OffThreadXContentResponse.create(
            source,
            ToXContent.EMPTY_PARAMS,
            channel,
            Runnable::run,
            BigArrays.NON_RECYCLING_INSTANCE,
            () -> {}
        );
    }

    /** A class rather than a lambda, since a non-capturing lambda is a singleton and would never be collected. */
    private static final class EmptyObject implements ChunkedToXContent {
        @Override
        public Iterator<? extends ToXContent> toXContentChunked(ToXContent.Params params) {
            return Iterators.single((b, p) -> b.startObject().endObject());
        }
    }

    /** What the tests above compare failures with: the cause that the future wraps. */
    private static final class ExceptionsHelperCause {
        static Throwable unwrap(Throwable t) {
            while (t.getCause() != null
                && (t instanceof java.util.concurrent.ExecutionException
                    || t instanceof RuntimeException && t.getClass() == RuntimeException.class)) {
                t = t.getCause();
            }
            return t;
        }
    }
}
