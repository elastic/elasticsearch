/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.spill;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.PriorityQueue;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

/**
 * Merges sorted runs, and at most one sorted source in memory, into one stream in ascending order of the key bytes,
 * stopping after {@code limit} rows: the output phase of a sort whose rows do not fit in memory, limited or not.
 * <p>
 * Runs whose count exceeds the fan-in are first merged in groups of consecutive runs into new runs, each truncated at
 * the limit, since a row behind {@code limit} others of a group is behind as many of the whole; the merged run takes
 * the place of its group, so that the final merge sees the sources in their order. Ties go to the source given first,
 * in every pass: the output is stable as to the order of the sources.
 * <p>
 * Memory, all of it on the breaker the scope's root view is: an open run holds one read window of at least a chunk,
 * three while it reloads (the one it moves off, the bytes read and their verified copy), one frame and the reader's
 * index cache, or the window its index is checked in while it opens, so a merge holds at most
 * {@code fanIn x (3 x window + frame + index)}; an intermediate merge also holds its writer's chunk buffers, frames and
 * index. {@link Options#bytesHeld} states the bound and
 * {@link Options#fitting} picks the fan-in a share of the budget allows; the breaker is the limit beyond it. Nothing is
 * read ahead: a run whose frame is used up is read again before the merge goes on, and the driver waits on that read
 * through {@link #blocked}.
 * <p>
 * The merger owns the runs and the source it is given: it deletes the runs, with their shard references, once the
 * merge is done or the merger is closed. Every method is the driver thread's.
 */
public final class SortedRunMerger implements Releasable {

    /**
     * @param fanIn the most sources one merge reads at once, the in-memory source included
     * @param windowBytes the read window of each open run; at least one chunk with its trailer is read regardless
     * @param writer the options of the runs intermediate merges write
     */
    public record Options(int fanIn, int windowBytes, SortedRunWriter.Options writer) {
        public static final Options DEFAULT = new Options(
            16,
            64 * 1024 + FramedRunLayout.CHUNK_TRAILER_BYTES,
            SortedRunWriter.Options.DEFAULT
        );

        public Options {
            if (fanIn < 2) {
                throw new IllegalArgumentException("fan-in [" + fanIn + "] must be at least 2");
            }
            if (windowBytes <= 0) {
                throw new IllegalArgumentException("window [" + windowBytes + "] must be positive");
            }
        }

        /**
         * The most one open run of a merge holds, for runs of at most {@code frames} frames: three read windows while it
         * reloads (the window it moves off is kept until the next one is verified, and the bytes read are copied before
         * they are released), the frame decoded and its reader's index, or the window the index is checked in while
         * the run opens, whichever is more. A frame past {@link SortedRunWriter.Options#frameBytes}, by a row that
         * crosses it, adds that row.
         */
        public long bytesPerRun(long frames) {
            long window = Math.max(windowBytes, writer.chunkBytes() + FramedRunLayout.CHUNK_TRAILER_BYTES);
            long index = Math.max(FramedRunReader.indexBytesHeld(frames), FramedRunReader.openBytesHeld(frames, windowBytes));
            return 3 * window + writer.frameBytes() + index;
        }

        /**
         * The most a merge holds at once, where {@code frames} is the sum of the frames of all the runs merged:
         * {@link #fanIn} open runs and an intermediate merge's writer with its index. A run an intermediate merge writes
         * may have more frames than the runs it merges: a frame closes at the row that fills it, so every frame of it
         * but the last holds at least a frame's bytes, while a frame of an input holds less than that before its last
         * row and that row may be of any size. Each input frame repacks into at most three, its rows before the last
         * into two and the last row alone, and one more frame ends the run.
         */
        public long bytesHeld(long frames) {
            long repacked = repacked(frames);
            return fanIn * bytesPerRun(repacked) + writerBytesHeld(repacked);
        }

        private static long repacked(long frames) {
            return 3 * frames + 1;
        }

        /**
         * An intermediate merge's writer, for a run of {@code frames} frames: its buffers and its index, whose arrays
         * double and so hold up to two entries per frame, and whose encoding at the finish holds one more.
         */
        private long writerBytesHeld(long frames) {
            return writer.bytesHeld() + 3 * frames * FramedRunLayout.INDEX_ENTRY_BYTES;
        }

        /**
         * These options with the largest fan-in, no larger than this one's, whose merge holds no more than {@code bytes},
         * for {@code frames} as {@link #bytesHeld} takes them; a fan-in of two when not even that fits, and then the
         * breaker is the limit.
         */
        public Options fitting(long bytes, long frames) {
            long repacked = repacked(frames);
            long perRun = bytesPerRun(repacked);
            long room = bytes - writerBytesHeld(repacked);
            int fits = room <= 0 ? 0 : (int) Math.min(fanIn, room / perRun);
            return fits == fanIn ? this : new Options(Math.max(2, fits), windowBytes, writer);
        }
    }

    /**
     * Rows already sorted in memory, ascending by key: the part of a sort's input that never went to a run.
     */
    public interface SortedSource extends Releasable {
        /**
         * Moves to the next row, the first on the first call; false at the end.
         */
        boolean advance();

        BytesRef key();

        BytesRef value();
    }

    /**
     * Takes one row of the output. The bytes are valid during the call only, and the consumer may move the references'
     * offsets as it decodes them.
     */
    @FunctionalInterface
    public interface RowConsumer {
        /**
         * @return whether the merge may go on in this call; false ends it after this row, as a page that is full does
         */
        boolean accept(BytesRef key, BytesRef value);
    }

    private final DriverContext driverContext;
    private final QueryScope scope;
    private final String name;
    private final long limit;
    private final Options options;
    /** The runs not in a merge, in the order of the sources; the merger owns them. */
    private final List<SortedRun> runs;
    @Nullable
    private SortedSource memory;
    /** Where the next intermediate merge's group starts, so that the passes go round the runs evenly. */
    private int mergeFrom;
    @Nullable
    private Merge merge;
    private boolean finalMerge;
    @Nullable
    private List<SortedRun> mergingRuns;
    @Nullable
    private DriverSpillOperation<SortedRunWriter> creating;
    @Nullable
    private SortedRunWriter writer;
    @Nullable
    private DriverSpillOperation<SortedRun> sealing;
    private final List<DriverSpillOperation<Void>> deletes = new ArrayList<>();
    private boolean done;
    private boolean closed;

    private int intermediateMerges;
    private long rowsEmitted;
    private long bytesRead;
    private long bytesWritten;

    /**
     * @param name the prefix of the runs intermediate merges write
     * @param runs the sorted runs, which the merger owns from here on, in the order ties are broken in
     * @param memory a sorted source after the runs, which the merger owns too; null if there is none
     * @param limit the rows to emit at most; {@link Long#MAX_VALUE} for all of them
     */
    public SortedRunMerger(
        DriverContext driverContext,
        QueryScope scope,
        String name,
        List<SortedRun> runs,
        @Nullable SortedSource memory,
        long limit,
        Options options
    ) {
        this.driverContext = driverContext;
        this.scope = scope;
        this.name = name;
        this.runs = new ArrayList<>(runs);
        this.memory = memory;
        this.limit = limit;
        this.options = options;
    }

    /**
     * Emits rows to {@code consumer} until it asks to stop, the limit is reached, a run must be read again, or the
     * merge is done. Returns the rows emitted; zero means waiting on {@link #blocked}, unless {@link #isDone}.
     */
    public int emit(RowConsumer consumer) {
        while (true) {
            if (done) {
                return 0;
            }
            if (finalMerge) {
                int emitted = merge.step(consumer);
                rowsEmitted += emitted;
                if (merge.done()) {
                    finishMerging();
                }
                return emitted;
            }
            if (merge == null) {
                int target = options.fanIn() - (memory == null ? 0 : 1);
                if (runs.size() <= target) {
                    merge = new Merge(runs, memory);
                    memory = null;
                    finalMerge = true;
                } else {
                    startIntermediate(target);
                }
                continue;
            }
            if (intermediateStep() == false) {
                return 0;
            }
        }
    }

    /**
     * Whether every row the merge emits was emitted.
     */
    public boolean isDone() {
        return done;
    }

    /**
     * Whether the merge is done and its runs are deleted.
     */
    public boolean isFinished() {
        if (done == false) {
            return false;
        }
        for (DriverSpillOperation<Void> delete : deletes) {
            if (delete.isDone() == false) {
                return false;
            }
        }
        return true;
    }

    public IsBlockedResult blocked() {
        if (creating != null && creating.isDone() == false) {
            return creating.blocked();
        }
        if (writer != null && writer.mayAppend() == false) {
            return writer.blocked();
        }
        if (sealing != null && sealing.isDone() == false) {
            return sealing.blocked();
        }
        if (merge != null && done == false) {
            IsBlockedResult reading = merge.blocked();
            if (reading != null) {
                return reading;
            }
        }
        for (DriverSpillOperation<Void> delete : deletes) {
            if (delete.isDone() == false) {
                return delete.blocked();
            }
        }
        return Operator.NOT_BLOCKED;
    }

    public long rowsEmitted() {
        return rowsEmitted;
    }

    /**
     * Payload bytes of the frames read back, in every pass.
     */
    public long bytesRead() {
        return bytesRead;
    }

    /**
     * Payload bytes the intermediate merges wrote.
     */
    public long bytesWritten() {
        return bytesWritten;
    }

    public int intermediateMerges() {
        return intermediateMerges;
    }

    // ---- intermediate merges

    /**
     * Takes the next group of consecutive runs, as many as bring the count to the fan-in and at most the fan-in, and
     * starts a writer for the run they merge into.
     */
    private void startIntermediate(int target) {
        int count = Math.min(options.fanIn(), runs.size() - target + 1);
        if (runs.size() - mergeFrom < 2) {
            mergeFrom = 0;
        }
        count = Math.min(count, runs.size() - mergeFrom);
        List<SortedRun> group = runs.subList(mergeFrom, mergeFrom + count);
        mergingRuns = new ArrayList<>(group);
        group.clear();
        merge = new Merge(mergingRuns, null);
        String runName = name + "-merge-" + intermediateMerges;
        creating = DriverSpillOperation.issue(
            driverContext,
            "sorted run writer",
            l -> SortedRunWriter.create(scope.spillScope(), runName, scope.rootView(), scope.codecExecutor(), options.writer(), l)
        );
    }

    /**
     * One step of an intermediate merge; false when waiting on the writer or a read.
     */
    private boolean intermediateStep() {
        if (writer == null) {
            if (creating.isDone() == false) {
                return false;
            }
            Exception failure = creating.failure();
            if (failure != null) {
                throw rethrow(failure);
            }
            writer = creating.result();
            creating = null;
            for (SortedRun run : mergingRuns) {
                for (RefCounted pin : run.pins()) {
                    writer.pin(pin);
                }
            }
        }
        if (sealing != null) {
            if (sealing.isDone() == false) {
                return false;
            }
            Exception failure = sealing.failure();
            if (failure != null) {
                throw rethrow(failure);
            }
            SortedRun merged = sealing.result();
            sealing = null;
            bytesWritten += merged.bytes();
            writer = null;
            runs.add(mergeFrom, merged);
            mergeFrom++;
            List<SortedRun> inputs = mergingRuns;
            mergingRuns = null;
            Releasables.close(merge);
            merge = null;
            intermediateMerges++;
            for (SortedRun input : inputs) {
                delete(input);
            }
            return true;
        }
        writer.checkFailure();
        if (writer.mayAppend() == false) {
            return false;
        }
        SortedRunWriter into = writer;
        int emitted = merge.step((key, value) -> {
            into.append(key, value);
            return into.mayAppend();
        });
        if (merge.done()) {
            sealing = DriverSpillOperation.issue(driverContext, "sorted run seal", into::finish);
            return true;
        }
        return emitted > 0;
    }

    // ---- the end

    private void finishMerging() {
        done = true;
        Releasables.close(merge);
        merge = null;
        finalMerge = false;
        for (SortedRun run : runs) {
            delete(run);
        }
        runs.clear();
    }

    private void delete(SortedRun run) {
        deletes.add(DriverSpillOperation.issue(driverContext, "sorted run delete", run::delete));
    }

    /**
     * Closes the merge and everything it holds, aborts a writer, and deletes every run, those in flight included once
     * they land. The driver waits for each operation still running.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        Releasables.closeExpectNoException(merge, memory);
        merge = null;
        memory = null;
        if (writer != null && sealing == null) {
            SortedRunWriter aborted = writer;
            driverContext.addAsyncAction();
            aborted.abort(ActionListener.running(driverContext::removeAsyncAction));
        }
        writer = null;
        if (creating != null) {
            driverContext.addAsyncAction();
            creating.completion()
                .addListener(
                    ActionListener.wrap(
                        created -> created.abort(ActionListener.running(driverContext::removeAsyncAction)),
                        e -> driverContext.removeAsyncAction()
                    )
                );
            creating = null;
        }
        if (sealing != null) {
            driverContext.addAsyncAction();
            sealing.completion()
                .addListener(
                    ActionListener.wrap(
                        sealed -> sealed.delete(ActionListener.running(driverContext::removeAsyncAction)),
                        e -> driverContext.removeAsyncAction()
                    )
                );
            sealing = null;
        }
        List<SortedRun> left = new ArrayList<>(runs);
        if (mergingRuns != null) {
            left.addAll(mergingRuns);
            mergingRuns = null;
        }
        runs.clear();
        for (SortedRun run : left) {
            driverContext.addAsyncAction();
            run.delete(ActionListener.running(driverContext::removeAsyncAction));
        }
    }

    private static RuntimeException rethrow(Exception e) {
        return e instanceof RuntimeException runtime ? runtime : new ElasticsearchException("sorted run merge failed", e);
    }

    // ---- one merge

    /**
     * A k-way merge over its inputs: a heap of the inputs with a row, ordered by key and then by input. An input whose
     * frame is used up leaves the heap and reads its next frame; the merge does not go on until it is back, since its
     * next row may be the smallest.
     */
    private final class Merge implements Releasable {
        private final Input[] inputs;
        private final PriorityQueue<Input> heap;
        private final BytesRef scratchKey = new BytesRef();
        private final BytesRef scratchValue = new BytesRef();
        private long emitted;

        Merge(List<SortedRun> runs, @Nullable SortedSource source) {
            int count = runs.size() + (source == null ? 0 : 1);
            inputs = new Input[count];
            for (int i = 0; i < runs.size(); i++) {
                inputs[i] = new RunInput(i, runs.get(i));
            }
            if (source != null) {
                inputs[count - 1] = new MemoryInput(count - 1, source);
            }
            heap = new PriorityQueue<>(Math.max(1, count)) {
                @Override
                protected boolean lessThan(Input a, Input b) {
                    int c = a.key.compareTo(b.key);
                    return c < 0 || (c == 0 && a.index < b.index);
                }
            };
        }

        int step(RowConsumer consumer) {
            boolean waiting = false;
            for (Input input : inputs) {
                if (input.queued == false && input.exhausted == false) {
                    if (input.settle()) {
                        input.queued = true;
                        heap.add(input);
                    } else if (input.exhausted == false) {
                        waiting = true;
                    }
                }
            }
            if (waiting) {
                return 0;
            }
            int n = 0;
            while (heap.size() > 0 && emitted < limit) {
                Input top = heap.top();
                scratchKey.bytes = top.key.bytes;
                scratchKey.offset = top.key.offset;
                scratchKey.length = top.key.length;
                scratchValue.bytes = top.value.bytes;
                scratchValue.offset = top.value.offset;
                scratchValue.length = top.value.length;
                boolean more = consumer.accept(scratchKey, scratchValue);
                emitted++;
                n++;
                if (top.next()) {
                    heap.updateTop();
                } else {
                    heap.pop();
                    top.queued = false;
                    if (top.exhausted == false) {
                        // its next frame is being read: nothing else may go before it
                        return n;
                    }
                }
                if (more == false) {
                    return n;
                }
            }
            return n;
        }

        boolean done() {
            if (emitted >= limit) {
                return true;
            }
            for (Input input : inputs) {
                if (input.exhausted == false) {
                    return false;
                }
            }
            return true;
        }

        @Nullable
        IsBlockedResult blocked() {
            for (Input input : inputs) {
                IsBlockedResult blocked = input.blocked();
                if (blocked != null) {
                    return blocked;
                }
            }
            return null;
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(inputs);
        }
    }

    private abstract static class Input implements Releasable {
        final int index;
        final BytesRef key = new BytesRef();
        final BytesRef value = new BytesRef();
        boolean queued;
        boolean exhausted;

        Input(int index) {
            this.index = index;
        }

        /**
         * Takes what landed; true when the input has a row, false when it is exhausted or waiting.
         */
        abstract boolean settle();

        /**
         * Moves to the next row; true when there is one now, false when the input is exhausted or waiting.
         */
        abstract boolean next();

        /**
         * What the input waits on, or null.
         */
        @Nullable
        abstract IsBlockedResult blocked();
    }

    private static final class MemoryInput extends Input {
        private final SortedSource source;
        private boolean started;

        MemoryInput(int index, SortedSource source) {
            super(index);
            this.source = source;
        }

        @Override
        boolean settle() {
            if (started) {
                return exhausted == false;
            }
            started = true;
            return next();
        }

        @Override
        boolean next() {
            if (source.advance() == false) {
                exhausted = true;
                return false;
            }
            BytesRef k = source.key();
            BytesRef v = source.value();
            key.bytes = k.bytes;
            key.offset = k.offset;
            key.length = k.length;
            value.bytes = v.bytes;
            value.offset = v.offset;
            value.length = v.length;
            return true;
        }

        @Override
        IsBlockedResult blocked() {
            return null;
        }

        @Override
        public void close() {
            source.close();
        }
    }

    /**
     * One run: opened, then read a frame at a time; the frame's rows are slices of the frame, which is one charged
     * buffer.
     */
    private final class RunInput extends Input {
        private final SortedRun run;
        @Nullable
        private DriverSpillOperation<FramedRunReader> opening;
        @Nullable
        private FramedRunReader reader;
        @Nullable
        private FramedRunReader.RecordCursor cursor;
        @Nullable
        private DriverSpillOperation<FramedRunReader.Record> reading;
        @Nullable
        private FramedRunReader.Record frame;
        private byte[] bytes;
        private int position;
        private int end;
        private int rowsLeft;
        private boolean closed;

        RunInput(int index, SortedRun run) {
            super(index);
            this.run = run;
            FramedRun framed = run.run();
            opening = DriverSpillOperation.issue(
                driverContext,
                "sorted run open",
                l -> FramedRunReader.open(
                    framed.name(),
                    framed.object(),
                    scope.rootView(),
                    FramedRunMaxima.DEFAULT,
                    options.windowBytes(),
                    l
                )
            );
        }

        @Override
        boolean settle() {
            while (true) {
                if (rowsLeft > 0) {
                    decodeRow();
                    return true;
                }
                if (exhausted) {
                    return false;
                }
                if (opening != null) {
                    if (opening.isDone() == false) {
                        return false;
                    }
                    Exception failure = opening.failure();
                    if (failure != null) {
                        opening = null;
                        throw rethrow(failure);
                    }
                    reader = opening.result();
                    opening = null;
                    if (reader.header().kind() != FramedRunLayout.KIND_SORTED) {
                        throw new IllegalStateException("run [" + run.name() + "] is of kind [" + reader.header().kind() + "]");
                    }
                    cursor = reader.cursor(0);
                    read();
                    continue;
                }
                if (reading == null) {
                    // a frame used up and its successor not asked for yet
                    read();
                    continue;
                }
                if (reading.isDone() == false) {
                    return false;
                }
                Exception failure = reading.failure();
                if (failure != null) {
                    reading = null;
                    throw rethrow(failure);
                }
                FramedRunReader.Record record = reading.result();
                reading = null;
                if (record == null) {
                    exhausted = true;
                    return false;
                }
                load(record);
            }
        }

        private void read() {
            if (cursor.hasNext() == false) {
                exhausted = true;
                return;
            }
            FramedRunReader.RecordCursor from = cursor;
            reading = DriverSpillOperation.issue(driverContext, "sorted run read", from::next);
        }

        private void load(FramedRunReader.Record record) {
            frame = record;
            bytesRead += record.payload().length();
            BytesRef payload = record.payload().toBytesRef();
            if (payload.length < SortedRunWriter.FRAME_HEADER_BYTES) {
                throw new IllegalStateException("run [" + run.name() + "] has a frame of [" + payload.length + "] bytes");
            }
            bytes = payload.bytes;
            rowsLeft = ByteUtils.readIntLE(bytes, payload.offset);
            position = payload.offset + SortedRunWriter.FRAME_HEADER_BYTES;
            end = payload.offset + payload.length;
            if (rowsLeft < 0) {
                throw new IllegalStateException("run [" + run.name() + "] has a frame of [" + rowsLeft + "] rows");
            }
        }

        private void decodeRow() {
            int keyLength = readVInt();
            key.bytes = bytes;
            key.offset = position;
            key.length = keyLength;
            position += keyLength;
            int valueLength = readVInt();
            value.bytes = bytes;
            value.offset = position;
            value.length = valueLength;
            position += valueLength;
            if (position > end) {
                throw new IllegalStateException("run [" + run.name() + "] has a row past the end of its frame");
            }
            rowsLeft--;
        }

        private int readVInt() {
            int result = 0;
            for (int shift = 0; shift < 32; shift += 7) {
                if (position >= end) {
                    throw new IllegalStateException("run [" + run.name() + "] has a length past the end of its frame");
                }
                byte b = bytes[position++];
                result |= (b & 0x7F) << shift;
                if ((b & 0x80) == 0) {
                    if (result < 0) {
                        throw new IllegalStateException("run [" + run.name() + "] has a negative length");
                    }
                    return result;
                }
            }
            throw new IllegalStateException("run [" + run.name() + "] has a malformed length");
        }

        @Override
        boolean next() {
            if (rowsLeft > 0) {
                decodeRow();
                return true;
            }
            Releasables.close(frame);
            frame = null;
            bytes = null;
            return settle();
        }

        @Override
        IsBlockedResult blocked() {
            if (opening != null && opening.isDone() == false) {
                return opening.blocked();
            }
            if (reading != null && reading.isDone() == false) {
                return reading.blocked();
            }
            return null;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            Releasables.closeExpectNoException(frame, cursor, reader);
            frame = null;
            bytes = null;
            if (opening != null) {
                opening.completion().addListener(ActionListener.wrap(FramedRunReader::close, e -> {}));
                opening = null;
            }
            if (reading != null) {
                reading.completion().addListener(ActionListener.wrap(record -> Releasables.close(record), e -> {}));
                reading = null;
            }
        }
    }
}
