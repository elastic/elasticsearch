/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.spill;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.spill.spi.SpillScope;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * Writes rows that arrive in ascending order of their key bytes into one framed run, for a {@link SortedRunMerger} to
 * read back. A row is two opaque byte strings, the key, whose unsigned order is the run's, and the value; nothing here
 * knows what they encode. Rows are packed on the caller's thread into frames of about {@link Options#frameBytes}, each
 * one record of the run: {@code int rows} (little-endian), then per row {@code vint keyLength, key, vint valueLength,
 * value}. A frame is charged to the breaker while it is built and until the codec thread has serialized it, so the
 * writer holds at most {@link Options#maxFramesInFlight} frames plus the one being built, and the framed writer's
 * chunk buffers. The caller stops appending while {@link #mayAppend} is false and waits on {@link #blocked}.
 * <p>
 * Every frame but the last holds at least {@link Options#frameBytes}, so a run holds at most one record per that many
 * bytes written, and one more. The run's index takes 16 bytes per record, and the framed writer counts it on the
 * breaker without a check up to its allowance of 2^20 records, see {@code FramedRunWriter.Options#uncheckedIndexEntries}:
 * at most 16 MiB of index per open run past the limit, and as much again for the copy at the seal. With the default
 * 64 KB frames a run reaches the allowance only past 64 GB.
 * <p>
 * Rows that carry document references must keep their shards open until the merge decodes them: {@link #pin} takes
 * one reference per distinct shard, which the sealed {@link SortedRun} keeps until it is deleted.
 * <p>
 * Every method but the listeners' completions is the caller's thread's.
 */
public final class SortedRunWriter {

    /**
     * @param frameBytes payload bytes after which a frame is shipped; a row larger than it makes a frame of its own
     * @param chunkBytes payload bytes per chunk of the run; the reader's window is at least one chunk
     * @param maxFramesInFlight frames shipped and not yet serialized before {@link #mayAppend} turns false
     */
    public record Options(int frameBytes, int chunkBytes, int maxFramesInFlight) {
        public static final Options DEFAULT = new Options(64 * 1024, 64 * 1024, 2);

        public Options {
            if (frameBytes <= 0 || chunkBytes <= 0 || maxFramesInFlight <= 0) {
                throw new IllegalArgumentException("sorted run options must be positive: " + this);
            }
        }

        /**
         * The most a writer holds at once, rows larger than a frame aside: its chunk buffers, the frames waiting for the
         * codec thread and the one being built. The run's index grows besides, by an entry per frame, until it is sealed.
         */
        public long bytesHeld() {
            long chunkBuffers = (long) FRAMED_DEPTH * (chunkBytes + FramedRunLayout.CHUNK_TRAILER_BYTES);
            return chunkBuffers + (maxFramesInFlight + 1L) * (frameBytes + FRAME_SLACK_BYTES);
        }

        FramedRunWriter.Options framed() {
            return new FramedRunWriter.Options(FramedRunLayout.KIND_SORTED, chunkBytes, FRAMED_DEPTH, FramedRunMaxima.DEFAULT);
        }
    }

    static final int FRAME_HEADER_BYTES = Integer.BYTES;
    /** Chunk buffers of the framed writer: one filled while the other is appended. */
    private static final int FRAMED_DEPTH = 2;
    /** A frame's room past {@link Options#frameBytes}, for the row that crosses it. */
    private static final int FRAME_SLACK_BYTES = 64;

    private final FramedRunWriter writer;
    private final CircuitBreaker breaker;
    private final Options options;

    @Nullable
    private BreakingBytesRefBuilder frame;
    private int frameRows;
    /** Where the last key of the frame being built starts, -1 when the frame holds none. */
    private int lastKeyOffset = -1;
    private int lastKeyLength;
    /** The last key of the last frame shipped. */
    @Nullable
    private BytesRef lastKey;
    private long rows;
    private boolean finishing;

    private final Set<RefCounted> pinned = Collections.newSetFromMap(new IdentityHashMap<>());
    private final List<RefCounted> pins = new ArrayList<>();
    private boolean pinsHandedOver;

    private final Object lock = new Object();
    /** Guarded by {@link #lock}: the codec thread completes frames. */
    private int framesInFlight;
    @Nullable
    private SubscribableListener<Void> frameWait;
    /** Guarded by {@link #lock}: what an abort waits on until every frame in flight is released. */
    @Nullable
    private SubscribableListener<Void> framesBack;
    @Nullable
    private volatile Exception failure;

    private SortedRunWriter(FramedRunWriter writer, CircuitBreaker breaker, Options options) {
        this.writer = writer;
        this.breaker = breaker;
        this.options = options;
    }

    /**
     * Creates the run's writer and charges its chunk buffers; the listener gets the writer, or the failure with nothing
     * retained.
     *
     * @param breaker the query's root view: the frames are released on the codec thread
     */
    public static void create(
        SpillScope scope,
        String name,
        CircuitBreaker breaker,
        Executor codecExecutor,
        Options options,
        ActionListener<SortedRunWriter> listener
    ) {
        FramedRunWriter.create(
            scope,
            name,
            breaker,
            codecExecutor,
            options.framed(),
            listener.map(framed -> new SortedRunWriter(framed, breaker, options))
        );
    }

    public String name() {
        return writer.name();
    }

    /**
     * Rows appended so far.
     */
    public long rows() {
        return rows;
    }

    /**
     * Payload bytes handed to the store so far, in whole chunks.
     */
    public long bytesWritten() {
        return writer.bytesWritten();
    }

    /**
     * Appends one row, whose key must be no less than the previous row's; the bytes are copied, so the caller may reuse
     * them. Throws a failure of an earlier frame, and a breaker trip of the frame's growth, after which the writer must
     * be aborted.
     */
    public void append(BytesRef key, BytesRef value) {
        checkFailure();
        if (finishing) {
            throw new IllegalStateException("sorted run [" + writer.name() + "] is finished");
        }
        if (frame == null) {
            frame = new BreakingBytesRefBuilder(breaker, "sorted run frame", options.frameBytes() + FRAME_SLACK_BYTES);
            frame.setLength(FRAME_HEADER_BYTES);
            frameRows = 0;
        }
        assert inOrder(key) : "sorted run [" + writer.name() + "] got a key below the previous one";
        writeVInt(frame, key.length);
        lastKeyOffset = frame.length();
        lastKeyLength = key.length;
        frame.append(key);
        writeVInt(frame, value.length);
        frame.append(value);
        frameRows++;
        rows++;
        if (frame.length() >= options.frameBytes()) {
            ship();
        }
    }

    private boolean inOrder(BytesRef key) {
        BytesRef previous = lastKeyOffset >= 0 ? new BytesRef(frame.bytes(), lastKeyOffset, lastKeyLength) : lastKey;
        return previous == null || previous.compareTo(key) <= 0;
    }

    private static void writeVInt(BreakingBytesRefBuilder into, int value) {
        while ((value & ~0x7F) != 0) {
            into.append((byte) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        into.append((byte) value);
    }

    /**
     * Takes a reference on {@code shard} unless the writer holds one already: for the document references the rows
     * appended carry.
     */
    public void pin(RefCounted shard) {
        if (pinned.add(shard)) {
            shard.mustIncRef();
            pins.add(shard);
        }
    }

    private void ship() {
        BreakingBytesRefBuilder shipped = frame;
        frame = null;
        ByteUtils.writeIntLE(frameRows, shipped.bytes(), 0);
        // one copy per frame, not per row: the bound a sealed run reports
        lastKey = BytesRef.deepCopyOf(new BytesRef(shipped.bytes(), lastKeyOffset, lastKeyLength));
        lastKeyOffset = -1;
        int length = shipped.length();
        synchronized (lock) {
            framesInFlight++;
        }
        writer.append(0, out -> out.writeBytes(shipped.bytes(), 0, length), shipped, new ActionListener<>() {
            @Override
            public void onResponse(Long offset) {
                frameDone();
            }

            @Override
            public void onFailure(Exception e) {
                if (failure == null) {
                    failure = e;
                }
                frameDone();
            }
        });
    }

    private void frameDone() {
        SubscribableListener<Void> wake;
        SubscribableListener<Void> back = null;
        synchronized (lock) {
            framesInFlight--;
            wake = frameWait;
            frameWait = null;
            if (framesInFlight == 0) {
                back = framesBack;
                framesBack = null;
            }
        }
        if (wake != null) {
            wake.onResponse(null);
        }
        if (back != null) {
            back.onResponse(null);
        }
    }

    /**
     * Completes once no frame is in flight: a frame the codec thread had taken when the run failed is released on that
     * thread, after the framed writer has let go.
     */
    private SubscribableListener<Void> whenFramesBack() {
        synchronized (lock) {
            if (framesInFlight == 0) {
                return SubscribableListener.nullSuccess();
            }
            if (framesBack == null) {
                framesBack = new SubscribableListener<>();
            }
            return framesBack;
        }
    }

    /**
     * Whether the caller may append: fewer than {@link Options#maxFramesInFlight} frames wait for the codec thread, or
     * a failure is there to surface. A plain read, cheap enough to check per row.
     */
    public boolean mayAppend() {
        synchronized (lock) {
            return framesInFlight < options.maxFramesInFlight() || failure != null;
        }
    }

    /**
     * What the caller waits on while {@link #mayAppend} is false.
     */
    public IsBlockedResult blocked() {
        synchronized (lock) {
            if (framesInFlight < options.maxFramesInFlight() || failure != null) {
                return Operator.NOT_BLOCKED;
            }
            if (frameWait == null) {
                frameWait = new SubscribableListener<>();
            }
            return new IsBlockedResult(frameWait, "sorted run frames in flight");
        }
    }

    public void checkFailure() {
        Exception e = failure;
        if (e != null) {
            throw e instanceof RuntimeException runtime ? runtime : new ElasticsearchException("sorted run failed", e);
        }
    }

    /**
     * Ships the last frame and seals the run; the shard references go to the run, or are released if sealing fails.
     * Nothing may be appended afterwards.
     */
    public void finish(ActionListener<SortedRun> listener) {
        if (finishing) {
            listener.onFailure(new IllegalStateException("sorted run [" + writer.name() + "] finish already requested"));
            return;
        }
        finishing = true;
        if (frame != null) {
            if (frameRows > 0) {
                ship();
            } else {
                Releasables.close(frame);
                frame = null;
            }
        }
        List<RefCounted> handedOver = List.copyOf(pins);
        pinsHandedOver = true;
        BytesRef last = lastKey;
        long total = rows;
        writer.finish(ActionListener.wrap(run -> listener.onResponse(new SortedRun(run, total, last, handedOver)), e -> {
            for (RefCounted pin : handedOver) {
                pin.decRef();
            }
            listener.onFailure(e);
        }));
    }

    /**
     * Drops the frame being built and the shard references, and aborts the run; for a writer whose finish was not
     * requested. Idempotent; the listener completes once the backend has let go and every frame shipped is released.
     */
    public void abort(ActionListener<Void> listener) {
        finishing = true;
        Releasables.close(frame);
        frame = null;
        if (pinsHandedOver == false) {
            pinsHandedOver = true;
            for (RefCounted pin : pins) {
                pin.decRef();
            }
        }
        writer.abort(new ActionListener<>() {
            @Override
            public void onResponse(Void ignored) {
                whenFramesBack().addListener(listener);
            }

            @Override
            public void onFailure(Exception e) {
                whenFramesBack().addListener(ActionListener.running(() -> listener.onFailure(e)));
            }
        });
    }
}
