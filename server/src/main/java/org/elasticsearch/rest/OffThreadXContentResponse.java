/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.rest;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.ReleasableBytesStreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.ChunkedToXContent;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Streams;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * <p>A chunked x-content response whose bytes are rendered on an {@link Executor} instead of on the network thread that sends them.</p>
 *
 * <p>{@link ChunkedRestResponseBodyPart#fromXContent} renders each chunk inside {@link ChunkedRestResponseBodyPart#encodeChunk}, which runs
 * on a network thread that HTTP and node-to-node traffic share. That is cheap when a response is a sequence of small fragments, but a
 * single fragment can be large and expensive to produce: for example an ES|QL {@code _source} value that cannot be copied as raw bytes
 * (because of {@code pretty}, a {@code filter_path} that keeps the value, or a format other than JSON) is parsed and written again token
 * by token. This class does that work on the executor, and {@link ChunkedRestResponseBodyPart#encodeChunk} only hands over bytes that are
 * already there.</p>
 *
 * <p>The response is split into parts. A part is a few chunks, each about {@link #DEFAULT_CHUNK_SIZE} bytes (a fragment is never split, so
 * a chunk is larger when a fragment is). The first part is rendered by {@link #create} on the calling thread, which must not be a network
 * thread. Every later part is rendered on the executor, and the REST layer asks for it through
 * {@link ChunkedRestResponseBodyPart#getNextPart}. Rendering of a part starts when the transmission of the part before it starts, so at
 * most two parts, the one being sent and the one after it, hold memory at the same time. That keeps the pacing that
 * {@code encodeChunk} has when it is called only when the channel is writable.</p>
 *
 * <p>If the executor rejects the rendering of a part, which would cut off a response that is already being sent, the part is rendered by
 * the thread that asked for it, which is where every part of a response that does not use this class is rendered.</p>
 *
 * <p>All parts write to one {@link XContentBuilder}, as {@link ChunkedRestResponseBodyPart#fromXContent} does, so the output is
 * byte-for-byte what that method produces, in every format. This matters for the formats that keep state across chunks, such as the names
 * and values that SMILE refers back to. The builder is used by one thread at a time, and the completion of the listener that
 * {@code getNextPart} subscribes to orders the hand-off between them.</p>
 *
 * <p>The rendered bytes are allocated from the given {@link BigArrays}, so they count against the circuit breaker if it has one.
 * Closing this object releases the bytes of every chunk that has not been sent, and stops any rendering that is still going on. The
 * REST layer closes the {@link RestResponse} when the transmission ends, fails or is cancelled, so pass this object as the
 * {@code releasable} of {@link RestResponse#chunked}.</p>
 *
 * <p>The thread that renders reads what the response refers to, for example the blocks of an ES|QL response, so that must not be released
 * while a part is being rendered, and a close can come from any thread at any time. This object therefore takes ownership of the
 * {@code resources} that the response needs: it releases them when it is closed and no part is being rendered, which is the end of the
 * last rendering if there is one going on.</p>
 */
public final class OffThreadXContentResponse implements Releasable {

    private static final Logger logger = LogManager.getLogger(OffThreadXContentResponse.class);

    /** The size at which a chunk is complete. This is the most that Netty writes to a channel at once. */
    public static final int DEFAULT_CHUNK_SIZE = 1 << 18;

    /** The size at which a part is complete: a few chunks, so that the hand-off between threads does not happen for each of them. */
    public static final int DEFAULT_PART_SIZE = 4 * DEFAULT_CHUNK_SIZE;

    private final Executor executor;
    private final BigArrays bigArrays;
    private final int chunkSize;
    private final int partSize;
    private final ToXContent.Params params;
    private final XContentBuilder builder;
    private final AtomicBoolean closed = new AtomicBoolean();

    /** One reference for as long as this is open, and one for each part that is being rendered. Releases the resources at zero. */
    private final RefCounted lifecycle;

    /** The parts that were rendered and still hold chunks. At most two, but a set, so that a part can remove itself from any thread. */
    private final Set<Part> live = ConcurrentHashMap.newKeySet();

    /** Only used by the thread that is rendering, and handed over with the completion of the listeners. */
    private Iterator<? extends ToXContent> serialization;
    private ReleasableBytesStreamOutput target;

    private Part firstPart;

    private OffThreadXContentResponse(
        ToXContent.Params params,
        RestChannel channel,
        Executor executor,
        BigArrays bigArrays,
        int chunkSize,
        int partSize,
        Releasable resources
    ) throws IOException {
        this.lifecycle = AbstractRefCounted.of(resources::close);
        this.params = params;
        this.executor = executor;
        this.bigArrays = bigArrays;
        this.chunkSize = chunkSize;
        this.partSize = partSize;
        final OutputStream out = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                target.write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                target.write(b, off, len);
            }
        };
        this.builder = channel.newBuilder(channel.request().getXContentType(), null, true, Streams.noCloseStream(out));
    }

    /**
     * Renders the first part of the response, on the calling thread.
     *
     * @param chunkedToXContent the response
     * @param params            the parameters to serialize it with
     * @param channel           the channel that the response is written to
     * @param executor          where every part after the first is rendered
     * @param bigArrays         where the rendered bytes are allocated, and accounted if it has a circuit breaker
     * @param resources         what {@code chunkedToXContent} needs for as long as a part can be rendered. The caller hands over its
     *                          ownership if this method returns: it is released by {@link #close}. If this method throws, the caller still
     *                          owns it.
     * @throws IOException if the first part cannot be rendered. Nothing has been sent at that point, so it is safe to send an error
     *                     response instead.
     */
    public static OffThreadXContentResponse create(
        ChunkedToXContent chunkedToXContent,
        ToXContent.Params params,
        RestChannel channel,
        Executor executor,
        BigArrays bigArrays,
        Releasable resources
    ) throws IOException {
        return create(chunkedToXContent, params, channel, executor, bigArrays, resources, DEFAULT_CHUNK_SIZE, DEFAULT_PART_SIZE);
    }

    /**
     * As {@link #create(ChunkedToXContent, ToXContent.Params, RestChannel, Executor, BigArrays, Releasable)}, with the sizes at which a chunk and a
     * part are complete. Small sizes are for tests.
     */
    public static OffThreadXContentResponse create(
        ChunkedToXContent chunkedToXContent,
        ToXContent.Params params,
        RestChannel channel,
        Executor executor,
        BigArrays bigArrays,
        Releasable resources,
        int chunkSize,
        int partSize
    ) throws IOException {
        assert chunkSize > 0 && partSize > 0 : "sizes must be positive";
        final var response = new OffThreadXContentResponse(params, channel, executor, bigArrays, chunkSize, partSize, resources);
        boolean success = false;
        try {
            // Assigned after construction so that nothing here keeps chunkedToXContent alive, which the response does for a long time:
            // what the iterator has already dropped can then be collected.
            response.serialization = chunkedToXContent.toXContentChunked(response.builder.getRestApiVersion(), params);
            response.firstPart = response.renderPart();
            success = true;
            return response;
        } finally {
            if (success == false) {
                // The caller keeps the resources: release only what was rendered.
                response.closed.set(true);
                response.releaseParts();
            }
        }
    }

    /**
     * @return the first part of the response. The REST layer asks for the others.
     */
    public ChunkedRestResponseBodyPart firstBodyPart() {
        assert firstPart != null;
        return firstPart;
    }

    /**
     * Releases the bytes of every chunk that was not sent, stops rendering, and releases the resources once no part is being rendered.
     * Parts that are being rendered at this moment release their bytes when they are done. It is safe to call this more than once, and
     * from any thread.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            releaseParts();
            lifecycle.decRef();
        }
    }

    private void releaseParts() {
        for (final var part : live) {
            part.close();
        }
    }

    /**
     * Renders the next part: chunks until {@link #partSize} bytes are complete, or until the response is.
     * Only called by one thread at a time, as every part writes to the same builder.
     */
    private Part renderPart() throws IOException {
        final var chunks = new ArrayDeque<ReleasableBytesReference>();
        boolean success = false;
        try {
            long partBytes = 0;
            // A part has at least one chunk, as the REST layer requires, even if it is an empty one.
            do {
                final var chunk = renderChunk();
                chunks.add(chunk);
                partBytes += chunk.length();
            } while (serialization.hasNext() && partBytes < partSize);
            final var part = new Part(chunks, serialization.hasNext() == false);
            live.add(part);
            success = true;
            if (closed.get()) {
                // The response was closed while this part was rendered, and close() may have run before the part was in the set.
                part.close();
            }
            return part;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(chunks.toArray(new Releasable[0]));
            }
        }
    }

    private ReleasableBytesReference renderChunk() throws IOException {
        final var out = new ReleasableBytesStreamOutput(bigArrays);
        assert target == null;
        target = out;
        boolean success = false;
        try {
            while (serialization.hasNext()) {
                serialization.next().toXContent(builder, params);
                if (out.size() >= chunkSize) {
                    break;
                }
            }
            if (serialization.hasNext() == false) {
                builder.close();
            }
            final var result = new ReleasableBytesReference(out.bytes(), out);
            success = true;
            return result;
        } finally {
            target = null;
            if (success == false) {
                out.close();
            }
        }
    }

    /**
     * A sequence of chunks that are ready to be sent, which the REST layer takes from one by one. It also starts the rendering of the
     * part after it, as soon as it starts to send this one.
     */
    private final class Part implements ChunkedRestResponseBodyPart, Releasable {

        private final ArrayDeque<ReleasableBytesReference> chunks;
        private final boolean last;
        /** Completed with the part after this one. Only set if there is one, once the rendering of it has been started. */
        private SubscribableListener<ChunkedRestResponseBodyPart> next;

        private Part(ArrayDeque<ReleasableBytesReference> chunks, boolean last) {
            this.chunks = chunks;
            this.last = last;
        }

        @Override
        public synchronized boolean isPartComplete() {
            return chunks.isEmpty();
        }

        @Override
        public boolean isLastPart() {
            return last;
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            assert last == false : "no continuations";
            final SubscribableListener<ChunkedRestResponseBodyPart> nextListener;
            synchronized (this) {
                startRenderingNext();
                nextListener = next;
            }
            nextListener.addListener(listener);
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) {
            final ReleasableBytesReference chunk;
            synchronized (this) {
                if (closed.get()) {
                    throw new TaskCancelledException("response closed");
                }
                // The transmission of this part has started, so the one after it can be rendered while it is sent.
                startRenderingNext();
                chunk = chunks.removeFirst();
                if (chunks.isEmpty()) {
                    live.remove(this);
                }
            }
            return chunk;
        }

        @Override
        public String getResponseContentTypeString() {
            return builder.getResponseContentTypeString();
        }

        /** Must be called with the lock held. */
        private void startRenderingNext() {
            if (last || next != null) {
                return;
            }
            final var nextListener = new SubscribableListener<ChunkedRestResponseBodyPart>();
            next = nextListener;
            if (closed.get()) {
                nextListener.onFailure(new TaskCancelledException("response closed"));
                return;
            }
            final Runnable render = () -> {
                if (lifecycle.tryIncRef() == false) {
                    nextListener.onFailure(new TaskCancelledException("response closed"));
                    return;
                }
                final Part part;
                try {
                    part = renderPart();
                } catch (Exception e) {
                    logger.debug("failure rendering a part of the response", e);
                    nextListener.onFailure(e);
                    return;
                } finally {
                    lifecycle.decRef();
                }
                if (closed.get()) {
                    // Nobody is going to send it. close() released the parts that existed when it ran: this is not one of them.
                    part.close();
                    nextListener.onFailure(new TaskCancelledException("response closed"));
                } else {
                    nextListener.onResponse(part);
                }
            };
            try {
                executor.execute(render);
            } catch (RejectedExecutionException e) {
                // The executor is full or shutting down. Failing here would cut off a response that has been started, so render the part
                // on this thread instead, which is what happens to every part of a response that does not use this class.
                logger.debug("executor rejected the rendering of a part of the response, rendering it on the calling thread", e);
                render.run();
            } catch (Exception e) {
                nextListener.onFailure(e);
            }
        }

        @Override
        public void close() {
            final List<ReleasableBytesReference> unsent;
            synchronized (this) {
                unsent = new ArrayList<>(chunks);
                chunks.clear();
                live.remove(this);
            }
            Releasables.closeExpectNoException(unsent.toArray(new Releasable[0]));
        }
    }
}
