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
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.escf.EscfBatchScatterer;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Indexes rows into one index as pre-built ESCF batches, for one task. Each thread that writes has its own {@link Producer},
 * which fills a batch without a shared lock. A batch goes to the writer when it reaches the target size, or right away when no
 * bulk is in flight. So batches only grow while the destination is slower than the producers. The writer sends the batches in
 * order, as bulk slots free up. The writers of one {@link EscfBulkService} that have batches to send or in flight share the
 * policy's slots evenly, so a writer that starts late takes slots as the others' bulks settle.
 * <p>
 * Bulks and callbacks run in the thread context of the thread that created the writer. The memory of the batches is charged to
 * the task's breaker and to the node's coordinating {@link IndexingPressure} until their bulk is acknowledged, except that
 * indexing pressure stops counting a batch once the bulk scattered it, since it counts the shard requests from then on. When
 * either trips, the writer sends every batch it holds and the producers wait for those rows to be sent. If the writer holds no
 * rows, the trip fails it. Its {@link ResponseHandler} chooses which failed items fail the writer. A failure, or {@link #close()},
 * drops the rows not sent yet.
 * <p>
 * Items that a bulk's response rejects with {@link RestStatus#TOO_MANY_REQUESTS} are sent again as a smaller bulk, and so is a bulk
 * that fails as a whole with that status, with exponential backoff for up to {@link #RETRY_BUDGET_MILLIS}. A retry keeps the
 * slot and the charge of its bulk. The handler reads the items that were not rejected as they come, and a rejection only once the
 * budget is used up. The batch of a bulk is kept until the bulk is acknowledged for good, and only the breaker counts it after the
 * bulk scattered it.
 * <p>
 * The bulks fail while the cluster does not support batch indexing, so callers check
 * {@link ShardBatchIndexer#isBatchIndexingSupported} before they create a writer.
 */
public final class EscfBulkWriter implements Releasable {

    /**
     * @param maxBulksInFlight how many bulks may wait for an acknowledgement; with {@code 1} and one producer, rows are indexed
     *                         in order
     * @param targetBulkBytes  the size at which a batch takes no more rows, at most {@link #MAX_TARGET_BULK_BYTES}
     * @param maxNodeBytes     the node's indexing pressure usage from which the writer takes no rows while one of its bulks is in
     *                         flight, so that it leaves the rest of the node's budget to other bulks
     */
    public record Policy(int maxBulksInFlight, long targetBulkBytes, long maxNodeBytes) {
        public static final long MAX_TARGET_BULK_BYTES = ByteSizeValue.ofMb(64).getBytes();
        /** The bulks in flight of a {@link #fromIndexingPressure default} writer when the caller does not size them. */
        public static final int DEFAULT_BULKS_IN_FLIGHT = 8;

        /** The pages of a bulk that INTO aims for, so that the batches a writer holds stay small next to the node's budget. */
        public static final int TARGET_BULK_PAGES = 4;

        /** A policy that does not look at the node's indexing pressure usage. */
        public Policy(int maxBulksInFlight, long targetBulkBytes) {
            this(maxBulksInFlight, targetBulkBytes, Long.MAX_VALUE);
        }

        public Policy {
            if (maxNodeBytes < 1) {
                throw new IllegalArgumentException("maxNodeBytes must be at least 1 but was [" + maxNodeBytes + "]");
            }
            if (maxBulksInFlight < 1) {
                throw new IllegalArgumentException("maxBulksInFlight must be at least 1 but was [" + maxBulksInFlight + "]");
            }
            if (targetBulkBytes < 1 || targetBulkBytes > MAX_TARGET_BULK_BYTES) {
                throw new IllegalArgumentException(
                    "targetBulkBytes must be between 1 and [" + MAX_TARGET_BULK_BYTES + "] but was [" + targetBulkBytes + "]"
                );
            }
        }

        /**
         * A policy for writers that do not need their rows in order. A writer slows down to one bulk once the node's usage reaches
         * the low watermark, or half the coordinating limit if lower, so that other bulks keep the rest. Batches take at most an
         * even share of that budget for the bulks in flight and the open batches of the producers, which are about as many, and at
         * most {@link #MAX_TARGET_BULK_BYTES}. At most {@code maxBulksInFlight} bulks are in flight, which callers size to the
         * threads that index them.
         */
        public static Policy fromIndexingPressure(IndexingPressure indexingPressure, int maxBulksInFlight) {
            long maxNodeBytes = Math.max(1, Math.min(indexingPressure.splitBulkLowWatermark(), indexingPressure.coordinatingLimit() / 2));
            int slots = Math.max(1, maxBulksInFlight);
            long targetBulkBytes = Math.clamp(maxNodeBytes / (2L * slots), 1, MAX_TARGET_BULK_BYTES);
            int bulksInFlight = Math.clamp(maxNodeBytes / targetBulkBytes, 1, slots);
            return new Policy(bulksInFlight, targetBulkBytes, maxNodeBytes);
        }

        /**
         * This policy with a target of whole pages of {@code pageBytes}: {@link #TARGET_BULK_PAGES}, or fewer if the target is
         * smaller, but at least one. A batch of whole pages goes at most one page over it.
         */
        public Policy alignedToPages(long pageBytes) {
            if (pageBytes < 1) {
                throw new IllegalArgumentException("pageBytes must be at least 1 but was [" + pageBytes + "]");
            }
            long pages = Math.clamp(targetBulkBytes / pageBytes, 1, TARGET_BULK_PAGES);
            return new Policy(maxBulksInFlight, Math.min(pages * pageBytes, MAX_TARGET_BULK_BYTES), maxNodeBytes);
        }
    }

    /**
     * Rows added at once, such as the rows of a page.
     */
    public interface Rows {
        int count();

        /**
         * Appends the rows to {@code batch}.
         */
        void append(Batch batch) throws IOException;

        /**
         * The request that indexes row {@code row}. The writer sets its source.
         */
        IndexRequest request(int row);

        /**
         * Whether the bulk that carries these rows refreshes the index when it is acknowledged. Rows added to the same batch
         * share that bulk, so they are refreshed with them. The bulk is sent when it normally would be.
         */
        default boolean refresh() {
            return false;
        }
    }

    /**
     * The batch of one bulk. Its rows are written either row by row, to partition {@code 0} of {@link #byRow()}, or column by
     * column, to {@link #byColumn()}, but not both.
     */
    public static final class Batch implements Releasable {
        private final Recycler<BytesRef> recycler;
        @Nullable
        private EscfBatchBuilder byRow;
        @Nullable
        private EscfColumnBatchBuilder byColumn;

        Batch(Recycler<BytesRef> recycler) {
            this.recycler = recycler;
        }

        /**
         * The builder for rows that are written one at a time, which keeps the shape of their {@code _source}.
         */
        public EscfBatchBuilder byRow() {
            if (byColumn != null) {
                throw new IllegalStateException("rows written by row to a batch written by column");
            }
            if (byRow == null) {
                byRow = new EscfBatchBuilder(recycler);
            }
            return byRow;
        }

        /**
         * The builder for rows that are held by column, which only keeps their values, see {@link EscfColumnBatchBuilder}.
         */
        public EscfColumnBatchBuilder byColumn() {
            if (byRow != null) {
                throw new IllegalStateException("rows written by column to a batch written by row");
            }
            if (byColumn == null) {
                byColumn = new EscfColumnBatchBuilder(recycler);
            }
            return byColumn;
        }

        long ramBytesUsed() {
            if (byRow != null) {
                return byRow.ramBytesUsed();
            }
            return byColumn == null ? 0 : byColumn.ramBytesUsed();
        }

        EscfBatch build() {
            return build(() -> {});
        }

        EscfBatch build(Releasable afterClose) {
            if (byRow != null) {
                return byRow.buildPartition(0, afterClose);
            }
            if (byColumn != null) {
                return byColumn.build(afterClose);
            }
            throw new IllegalStateException("no rows written");
        }

        @Override
        public void close() {
            Releasables.close(byRow, byColumn);
        }
    }

    /**
     * Reads the response of each bulk, to count its items or to choose which failed items fail the writer.
     */
    @FunctionalInterface
    public interface ResponseHandler {
        /**
         * Fails the writer on the first failed item.
         */
        ResponseHandler FAIL_ON_FAILED_ITEM = EscfBulkWriter::firstFailure;

        /**
         * Called on the service's executor for each bulk that is acknowledged, maybe for several bulks at once. A bulk that fails
         * as a whole fails the writer without a call.
         *
         * @return the failure that fails the writer, or {@code null} to go on
         */
        @Nullable
        Exception onResponse(BulkResponse response);
    }

    /**
     * The rows of one bulk and the memory charged for them.
     */
    private final class Chunk implements Releasable {
        private final Batch builder = new Batch(recycler);
        private final List<IndexRequest> requests = new ArrayList<>();
        private final IndexingPressure.Coordinating pressure = service.indexingPressure().createCoordinatingOperation(false);
        // the rows counted after indexing pressure rejected them
        @Nullable
        private IndexingPressure.Coordinating forcedPressure;
        private long builderBytes;
        private long requestBytes;
        // the bytes counted by each of the two operations
        private long countedBytes;
        private long forcedCountedBytes;
        // the context its bulk carries is counted in indexing pressure
        private boolean contextCounted;
        // its rows tripped the breaker or indexing pressure
        private boolean tripped;
        private boolean refresh;

        long bytes() {
            return builderBytes + requestBytes;
        }

        IndexingPressure.Coordinating forcedPressure() {
            if (forcedPressure == null) {
                forcedPressure = service.indexingPressure().createCoordinatingOperation(true);
            }
            return forcedPressure;
        }

        /**
         * Gives back what indexing pressure counts for the batch, once the bulk closed it after scattering it into shard requests.
         * Called at most once, before {@link #releasePressure()}.
         */
        void releaseBuilderPressure() {
            long fromPressure = Math.min(builderBytes, countedBytes);
            pressure.reduceBytes(fromPressure);
            if (builderBytes > fromPressure) {
                assert forcedPressure != null && forcedCountedBytes >= builderBytes - fromPressure;
                forcedPressure.reduceBytes(builderBytes - fromPressure);
            }
        }

        /**
         * Gives back what indexing pressure counts for these rows. Called once, when they are acknowledged or dropped.
         */
        Releasable releasePressure() {
            return () -> Releasables.close(pressure, forcedPressure);
        }

        @Override
        public void close() {
            builder.close();
        }
    }

    /**
     * Adds rows from one thread at a time. Must be closed once it adds no more rows.
     */
    public final class Producer implements Releasable {
        // Guarded by this. The writer takes it to take back or drop the batch.
        @Nullable
        private Chunk open;
        private boolean closed;

        private Producer() {}

        /**
         * Adds {@code rows} and sends what may go. With {@code newBulk} they start a new batch, so that a bulk never holds the
         * same document twice. Callers check {@link #hasCapacity()} first, so that a producer goes at most one page over a limit.
         */
        public void add(Rows rows, boolean newBulk) {
            boolean tripped;
            try {
                tripped = append(rows, newBulk);
            } catch (Exception e) {
                // outside this producer's monitor, since failing and sending take other monitors
                fail(e);
                return;
            }
            if (tripped) {
                takeBack();
            } else if (nodeBelowLimit() == false) {
                // the others give theirs on their next rows, or when the writer is idle
                giveBack();
            } else {
                giveBackIfIdle();
            }
            flush();
        }

        /**
         * Appends {@code rows} and returns whether they tripped the breaker or indexing pressure.
         */
        private synchronized boolean append(Rows rows, boolean newBulk) throws IOException {
            assert closed == false : "rows added to a closed producer";
            if (abandoned()) {
                drop();
                return false;
            }
            if (rows.count() == 0) {
                return false;
            }
            if (newBulk) {
                giveBack();
            }
            if (open == null) {
                open = new Chunk();
            }
            Chunk chunk = open;
            List<IndexRequest> requests = new ArrayList<>(rows.count());
            long requestBytes = 0;
            boolean tripped;
            try {
                rows.append(chunk.builder);
                for (int i = 0; i < rows.count(); i++) {
                    IndexRequest request = rows.request(i);
                    assert index.equals(request.index()) : "row for [" + request.index() + "] added to a writer of [" + index + "]";
                    requests.add(request);
                    requestBytes += request.ramBytesUsed();
                }
                // promoting a column can shrink the builder: the chunk keeps what it charged until its bulk is acknowledged
                long builderBytes = Math.max(chunk.builderBytes, chunk.builder.ramBytesUsed());
                tripped = charge(chunk, requests.size(), builderBytes - chunk.builderBytes + requestBytes);
                chunk.builderBytes = builderBytes;
            } catch (Exception e) {
                // the rows may be partly in the batch, so it goes with them
                drop();
                throw e;
            }
            chunk.requests.addAll(requests);
            chunk.requestBytes += requestBytes;
            chunk.tripped |= tripped;
            chunk.refresh |= rows.refresh();
            if (chunk.tripped || chunk.bytes() >= policy.targetBulkBytes()) {
                giveBack();
            }
            return tripped;
        }

        /**
         * Whether this producer may add rows. If not, {@code onCapacity} is called when that may have changed. It may not while
         * a full batch waits for a free slot, while rows that tripped the breaker or indexing pressure are not acknowledged, or
         * while a bulk is in flight and the node's usage is at the policy's {@link Policy#maxNodeBytes()}.
         * Once the writer failed it always may, since the rows are dropped. It only takes short locks.
         */
        public boolean hasCapacity() {
            return EscfBulkWriter.this.hasCapacity();
        }

        @Override
        public void close() {
            synchronized (this) {
                if (closed) {
                    return;
                }
                closed = true;
                giveBack();
            }
            producerClosed(this);
        }

        private synchronized void giveBackIfIdle() {
            boolean idle;
            synchronized (EscfBulkWriter.this) {
                idle = bulksInFlight == 0;
            }
            if (idle) {
                giveBack();
            }
        }

        private synchronized void giveBack() {
            if (open != null) {
                handOver(open);
                open = null;
            }
        }

        private synchronized void drop() {
            if (open != null) {
                long bytes = open.bytes();
                Releasable pressure = open.releasePressure();
                open.close();
                open = null;
                release(bytes, pressure);
            }
        }
    }

    private static final String BREAKER_LABEL = "escf_bulk_writer";
    /** How long a bulk is sent again, from its first rejection. */
    static final long RETRY_BUDGET_MILLIS = TimeValue.timeValueMinutes(5).millis();
    /** The first wait, which doubles up to {@link #RETRY_MAX_DELAY_MILLIS} and is jittered. */
    static final long RETRY_INITIAL_DELAY_MILLIS = 50;
    static final long RETRY_MAX_DELAY_MILLIS = TimeValue.timeValueSeconds(10).millis();

    private final EscfBulkService service;
    private final Client client;
    private final Supplier<ThreadContext.StoredContext> context;
    // what indexing pressure counts for the context each bulk carries
    private final long contextBytes;
    private final CircuitBreaker breaker;
    private final Recycler<BytesRef> recycler;
    private final String index;
    private final boolean createMissingTargets;
    private final Policy policy;
    private final ResponseHandler onResponse;
    private final Runnable onCapacity;
    // the bytes charged for the rows this writer holds
    private final AtomicLong charged = new AtomicLong();

    // Guarded by this
    private final List<Producer> producers = new ArrayList<>();
    // the batches given by the producers, in order
    private final ArrayDeque<Chunk> chunks = new ArrayDeque<>();
    private int bulksInFlight;
    // the bulks that wait for a retry
    private final Set<Bulk> waiting = new HashSet<>();
    // the batches whose rows tripped the breaker or indexing pressure, given to the writer and not settled
    private int tripped;
    @Nullable
    private ActionListener<Void> onDone;
    private boolean done;

    private volatile Exception failure;
    // set by stop(): the rows not sent are dropped as for a failure, but the writer finishes without one
    private volatile boolean stopped;

    EscfBulkWriter(
        EscfBulkService service,
        Client client,
        CircuitBreaker breaker,
        Recycler<BytesRef> recycler,
        String index,
        boolean createMissingTargets,
        Policy policy,
        ResponseHandler onResponse,
        Runnable onCapacity
    ) {
        this.service = service;
        this.client = client;
        this.context = client.threadPool().getThreadContext().newRestorableContext(false);
        this.contextBytes = client.threadPool().getThreadContext().estimatedRequestContextBytes();
        this.breaker = breaker;
        this.recycler = recycler;
        this.index = index;
        this.createMissingTargets = createMissingTargets;
        this.policy = policy;
        this.onResponse = onResponse;
        this.onCapacity = onCapacity;
    }

    public synchronized Producer newProducer() {
        assert done == false : "producer created after the writer is done";
        Producer producer = new Producer();
        producers.add(producer);
        return producer;
    }

    /**
     * Completes {@code listener} once every producer is closed and every bulk has settled, with the first failure if any. Create
     * the producers first: a writer with none completes right away.
     */
    public void finish(ActionListener<Void> listener) {
        synchronized (this) {
            if (onDone != null || done) {
                throw new IllegalStateException("writer for [" + index + "] already finished");
            }
            onDone = listener;
        }
        maybeDone();
    }

    /**
     * Drops the rows not sent yet, for a task that failed or was cancelled. The bulks already sent still index their rows, and a
     * pending {@link #finish} waits for them and for every producer to close. Does nothing once the writer is done.
     */
    @Override
    public void close() {
        fail(new IllegalStateException("writer of [" + index + "] closed"));
        maybeDone();
    }

    /**
     * See {@link Producer#hasCapacity()}.
     */
    synchronized boolean hasCapacity() {
        if (abandoned()) {
            return true;
        }
        // otherwise a bulk of this writer settles first
        return tripped == 0 && (chunks.isEmpty() || bulksInFlight < allowedBulksInFlight()) && (bulksInFlight == 0 || nodeBelowLimit());
    }

    /**
     * The bulks this writer may have in flight: its share of the policy's, among the writers of the service that have bulks to
     * send or in flight, and at least one so that it makes progress.
     */
    int allowedBulksInFlight() {
        int demanding = Math.max(1, service.demandingWriters());
        return Math.max(1, Math.ceilDiv(policy.maxBulksInFlight(), demanding));
    }

    /**
     * Looks at what the rest of the node holds, leaving out the writers, whose bytes are bounded by their bulks in flight.
     */
    private boolean nodeBelowLimit() {
        return service.indexingPressure().currentUsageInBytes() - service.writerBytes() < policy.maxNodeBytes();
    }

    /**
     * Counts this writer in the service while it has bulks to send or in flight. Called under the lock, after either changes.
     *
     * @return whether the writer stopped having any, so that {@link #wakeOthers} should follow once the lock is released
     */
    private boolean updateDemand() {
        return service.setDemand(this, bulksInFlight > 0 || chunks.isEmpty() == false);
    }

    private void wakeOthers(boolean demandEnded) {
        if (demandEnded) {
            service.wakeDemandingWritersBut(this);
        }
    }

    @Nullable
    public Exception failure() {
        return failure;
    }

    /**
     * Charges {@code bytes} for {@code operations} rows of {@code chunk} to the breaker and to indexing pressure, and returns
     * whether either tripped. The rows are in memory already, so a trip still charges them while the writer holds other rows,
     * since their bulks free memory when they settle. A trip while it holds none throws: waiting would free nothing.
     */
    private boolean charge(Chunk chunk, int operations, long bytes) {
        // first, so that a producer that trips on these bytes sees that the writer holds rows
        addCharged(bytes);
        boolean tripped;
        try {
            tripped = chargeOrForce(
                bytes,
                CircuitBreakingException.class,
                () -> breaker.addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL),
                () -> breaker.addWithoutBreaking(bytes)
            );
        } catch (RuntimeException e) {
            addCharged(-bytes);
            throw e;
        }
        long pressureBytes = chunk.contextCounted ? bytes : bytes + contextBytes;
        try {
            tripped |= chargeOrForce(bytes, EsRejectedExecutionException.class, () -> {
                chunk.pressure.increment(operations, pressureBytes);
                chunk.countedBytes += pressureBytes;
            }, () -> {
                chunk.forcedPressure().increment(operations, pressureBytes);
                chunk.forcedCountedBytes += pressureBytes;
            });
        } catch (RuntimeException e) {
            breaker.addWithoutBreaking(-bytes);
            addCharged(-bytes);
            throw e;
        }
        chunk.contextCounted = true;
        return tripped;
    }

    /**
     * Runs {@code charge} and returns whether it tripped with {@code trip}, in which case {@code force} runs while the writer
     * holds other rows. A trip that finds none retries once, since it may have been on rows released since: a release frees its
     * memory before the writer's count drops.
     */
    private boolean chargeOrForce(long bytes, Class<? extends RuntimeException> trip, Runnable charge, Runnable force) {
        for (boolean retried = false;; retried = true) {
            try {
                charge.run();
                return false;
            } catch (RuntimeException e) {
                if (trip.isInstance(e) == false) {
                    throw e;
                }
                if (holdsOtherRows(bytes)) {
                    force.run();
                    return true;
                }
                if (retried) {
                    throw e;
                }
            }
        }
    }

    private void addCharged(long bytes) {
        charged.addAndGet(bytes);
        service.addWriterBytes(bytes);
    }

    private boolean holdsOtherRows(long bytes) {
        return charged.get() - bytes > 0;
    }

    private void release(long bytes, Releasable pressure) {
        // the memory first, so that a producer that sees the count drop finds it free
        pressure.close();
        if (bytes > 0) {
            breaker.addWithoutBreaking(-bytes);
            addCharged(-bytes);
        }
    }

    private void handOver(Chunk chunk) {
        boolean dropped;
        synchronized (this) {
            dropped = abandoned();
            if (dropped == false) {
                chunks.add(chunk);
                if (chunk.tripped) {
                    tripped++;
                }
                updateDemand();
            }
        }
        if (dropped) {
            long bytes = chunk.bytes();
            Releasable pressure = chunk.releasePressure();
            chunk.close();
            release(bytes, pressure);
        }
    }

    private void producerClosed(Producer producer) {
        synchronized (this) {
            producers.remove(producer);
        }
        flush();
        maybeDone();
    }

    /**
     * Sends the batches that may go.
     */
    private void flush() {
        while (true) {
            Chunk chunk;
            synchronized (this) {
                int slots = nodeBelowLimit() ? allowedBulksInFlight() : 1;
                if (chunks.isEmpty() || abandoned() || bulksInFlight >= slots) {
                    return;
                }
                chunk = chunks.poll();
                bulksInFlight++;
            }
            send(chunk);
        }
    }

    /** A bulk from its first attempt until it is acknowledged for good. Keeps its batch, to send the rejected items again. */
    private final class Bulk {
        private final long bytes;
        private final Releasable pressure;
        private final boolean tripped;
        private final boolean refresh;
        // when the first attempt was rejected, in ThreadPool#relativeTimeInMillis: it has no fixed origin, only differences mean anything
        private long firstRejectedAtMillis;
        // how many attempts were sent again
        private int rejections;
        // guarded by the writer
        @Nullable
        private Scheduler.ScheduledCancellable timer;
        // the rows of the current attempt and their requests
        private EscfBatch rows;
        private List<IndexRequest> requests;
        // what each request held before the first attempt, which routing changes
        @Nullable
        private List<Original> originals;

        Bulk(Chunk chunk) {
            this.bytes = chunk.bytes();
            this.pressure = chunk.releasePressure();
            this.tripped = chunk.tripped;
            this.refresh = chunk.refresh;
            this.requests = chunk.requests;
        }

        /**
         * Takes the items that {@code response} rejects with 429 out of it and keeps their rows to send again.
         *
         * @return the rest of the response and the wait, which is {@code null} once stopped; {@code null} if nothing is sent again
         */
        @Nullable
        Retry retryRejected(BulkResponse response) {
            if (response.hasFailures() == false || failure != null) {
                return null;
            }
            BulkItemResponse[] items = response.getItems();
            if (items.length != requests.size()) {
                throw new IllegalStateException("[" + items.length + "] items answered [" + requests.size() + "] rows");
            }
            // the first partition holds the rows to send again, the second the others
            int[] partitions = new int[items.length];
            List<IndexRequest> again = new ArrayList<>();
            List<Original> againOriginals = new ArrayList<>();
            List<BulkItemResponse> settled = new ArrayList<>();
            for (int i = 0; i < items.length; i++) {
                if (items[i].isFailed() && items[i].getFailure().getStatus() == RestStatus.TOO_MANY_REQUESTS) {
                    again.add(requests.get(i));
                    againOriginals.add(originals.get(i));
                } else {
                    partitions[i] = 1;
                    settled.add(items[i]);
                }
            }
            if (again.isEmpty()) {
                return null;
            }
            BulkResponse rest = new BulkResponse(settled.toArray(BulkItemResponse[]::new), response.getTookInMillis());
            if (stopped) {
                // dropped, like the rows not sent yet
                return new Retry(null, rest);
            }
            if (budgetLeft() == false) {
                return null;
            }
            if (settled.isEmpty() == false) {
                try (EscfBatchScatterer scatterer = new EscfBatchScatterer(recycler)) {
                    EscfBatch[] parts = scatterer.scatter(rows, partitions, 2);
                    parts[1].close();
                    rows.close();
                    rows = parts[0];
                }
            }
            requests = again;
            originals = againOriginals;
            return new Retry(nextDelay(), rest);
        }

        /** The wait before sending all the rows again after a bulk failed as a whole with 429, or {@code null} if it is not sent. */
        @Nullable
        TimeValue retryAll() {
            return abandoned() || budgetLeft() == false ? null : nextDelay();
        }

        private boolean budgetLeft() {
            long now = client.threadPool().relativeTimeInMillis();
            if (rejections == 0) {
                firstRejectedAtMillis = now;
            }
            return now - firstRejectedAtMillis < RETRY_BUDGET_MILLIS;
        }

        /** Doubles from the initial wait up to the largest, in the upper half of the step at random. */
        private TimeValue nextDelay() {
            long ceiling = Math.min(RETRY_MAX_DELAY_MILLIS, RETRY_INITIAL_DELAY_MILLIS << Math.min(rejections++, 20));
            return TimeValue.timeValueMillis(Randomness.get().nextLong(ceiling / 2, ceiling + 1));
        }
    }

    /** The id and routing of a request before the first attempt. */
    private record Original(@Nullable String id, @Nullable String routing) {}

    /** The wait, {@code null} to drop the rows, and the response to the items that were not rejected, {@code null} for a whole bulk. */
    private record Retry(@Nullable TimeValue delay, @Nullable BulkResponse settled) {}

    private void send(Chunk chunk) {
        Bulk bulk = new Bulk(chunk);
        try (chunk) {
            bulk.rows = chunk.builder.build();
        } catch (Exception e) {
            onBulkDone(bulk, null, e);
            return;
        }
        // indexing pressure stops counting the batch once the bulk scattered it
        sendAttempt(bulk, chunk::releaseBuilderPressure);
    }

    /** Sends the rows of {@code bulk}. {@code afterScatter} runs when the bulk is done with its batch. */
    private void sendAttempt(Bulk bulk, Releasable afterScatter) {
        ActionListener<BulkResponse> listener = ActionListener.notifyOnce(new ActionListener<>() {
            @Override
            public void onResponse(BulkResponse response) {
                onBulkDone(bulk, response, null);
            }

            @Override
            public void onFailure(Exception e) {
                onBulkDone(bulk, null, e);
            }
        });
        BulkRequest request = new BulkRequest().createMissingTargets(createMissingTargets);
        if (bulk.refresh) {
            request.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        }
        // the rows are counted in indexing pressure already
        request.incrementalState(new BulkRequest.IncrementalState(Map.of(), true));
        try {
            // the bulk owns the view from here on, the writer keeps the batch
            EscfBatch view = bulk.rows.view(afterScatter);
            request.setPreBuiltBatches(Map.of(index, view));
            if (bulk.originals == null) {
                bulk.originals = new ArrayList<>(bulk.requests.size());
                for (IndexRequest item : bulk.requests) {
                    bulk.originals.add(new Original(item.id(), item.routing()));
                }
            }
            for (int i = 0; i < bulk.requests.size(); i++) {
                IndexRequest item = bulk.requests.get(i);
                // back to what it was, as routing changes it
                item.reset();
                Original original = bulk.originals.get(i);
                item.id(original.id());
                item.routing(original.routing());
                item.tsid(null);
                item.indexSource().setSourceRow(view, i, XContentType.JSON);
                request.add(item);
            }
        } catch (Exception e) {
            request.releasePreBuiltBatches();
            listener.onFailure(e);
            return;
        }
        try (var ignored = context.get()) {
            // the bulk action does not release the batch of a bulk it rejects before taking it
            ActionListener.run(ActionListener.runBefore(listener, request::releasePreBuiltBatches), l -> client.bulk(request, l));
        }
    }

    /** Handles the response of an attempt on the service's executor: the bulk settles, or its rejected rows wait for a retry. */
    private void onBulkDone(Bulk bulk, @Nullable BulkResponse response, @Nullable Exception e) {
        service.executeOrRun(() -> {
            Retry retry = null;
            try (var ignored = context.get()) {
                Exception failure = e;
                if (failure != null) {
                    if (ExceptionsHelper.status(failure) == RestStatus.TOO_MANY_REQUESTS) {
                        // stopped: the rows are dropped
                        TimeValue delay = bulk.retryAll();
                        if (delay != null || (stopped && this.failure == null)) {
                            retry = new Retry(delay, null);
                            failure = null;
                        } else {
                            failure = new ElasticsearchStatusException(
                                "writes to [{}] were rejected through the retries: {}",
                                RestStatus.TOO_MANY_REQUESTS,
                                failure,
                                index,
                                failure.getMessage()
                            );
                        }
                    }
                } else {
                    try {
                        retry = bulk.retryRejected(response);
                    } catch (Exception retryFailure) {
                        failure = retryFailure;
                    }
                }
                if (failure == null) {
                    BulkResponse handled = retry == null ? response : retry.settled();
                    // nothing to read when the bulk failed as a whole or every item was rejected
                    failure = handled == null || handled.getItems().length == 0 ? null : readResponse(handled);
                }
                if (failure != null) {
                    fail(failure);
                    retry = null;
                }
            }
            if (retry == null || retry.delay() == null) {
                finish(bulk);
            } else {
                sendRejectedAfter(bulk, retry.delay());
            }
        });
    }

    /** Sends the rows of {@code bulk} again after {@code delay}, in its slot. */
    private void sendRejectedAfter(Bulk bulk, TimeValue delay) {
        try {
            synchronized (this) {
                bulk.timer = client.threadPool().schedule(() -> service.executeOrRun(() -> {
                    synchronized (this) {
                        if (waiting.remove(bulk) == false) {
                            // cancelWaiting() took it, and settles it
                            return;
                        }
                    }
                    if (abandoned()) {
                        finish(bulk);
                        return;
                    }
                    try (var ignored = context.get()) {
                        sendAttempt(bulk, () -> {});
                    }
                }), delay, EsExecutors.DIRECT_EXECUTOR_SERVICE);
                waiting.add(bulk);
            }
        } catch (RuntimeException e) {
            // the thread pool is shutting down
            fail(e);
            finish(bulk);
            return;
        }
        if (abandoned()) {
            // abandon() may have run before this bulk waited
            cancelWaiting();
        }
    }

    /** Settles the bulks that wait for a retry. Whoever removes a bulk from {@link #waiting} settles it. */
    private void cancelWaiting() {
        List<Bulk> taken;
        synchronized (this) {
            if (waiting.isEmpty()) {
                return;
            }
            taken = new ArrayList<>(waiting);
            waiting.clear();
        }
        for (Bulk bulk : taken) {
            bulk.timer.cancel();
            finish(bulk);
        }
    }

    /** Releases what a bulk holds and gives back its slot. */
    private void finish(Bulk bulk) {
        try (var ignored = context.get()) {
            release(bulk.bytes, bulk.pressure);
            Releasables.close(bulk.rows);
        } finally {
            settle(bulk);
        }
    }

    /** Gives back the slot of a bulk, after it released what it held so that {@link #finish(ActionListener)} sees nothing charged. */
    private void settle(Bulk bulk) {
        boolean demandEnded;
        synchronized (this) {
            bulksInFlight--;
            if (bulk.tripped) {
                tripped--;
            }
            demandEnded = updateDemand();
        }
        wakeOthers(demandEnded);
        wake();
    }

    /**
     * Calls the producers back, takes their batches back if nothing is in flight, and sends what may go.
     */
    void wake() {
        synchronized (this) {
            if (done) {
                return;
            }
        }
        try (var ignored = context.get()) {
            try {
                onCapacity.run();
            } catch (Exception e) {
                fail(e);
            }
            takeBackIfIdle();
            flush();
        } catch (Exception e) {
            fail(e);
        }
        maybeDone();
    }

    /**
     * Takes back the producers' batches when nothing is in flight, so that a producer that stopped adding holds no memory.
     */
    private void takeBackIfIdle() {
        synchronized (this) {
            if (chunks.isEmpty() == false || bulksInFlight > 0) {
                return;
            }
        }
        takeBack();
    }

    /**
     * Takes back the producers' batches, to send them as slots free up.
     */
    private void takeBack() {
        List<Producer> holding;
        synchronized (this) {
            if (abandoned()) {
                return;
            }
            holding = new ArrayList<>(producers);
        }
        for (Producer producer : holding) {
            producer.giveBack();
        }
    }

    private void maybeDone() {
        ActionListener<Void> listener;
        Exception e;
        synchronized (this) {
            if (onDone == null || producers.isEmpty() == false || bulksInFlight > 0 || chunks.isEmpty() == false) {
                return;
            }
            listener = onDone;
            onDone = null;
            done = true;
            e = failure;
        }
        try (var ignored = context.get()) {
            if (e == null) {
                listener.onResponse(null);
            } else {
                listener.onFailure(e);
            }
        }
    }

    /**
     * Records the failure, drops every batch not sent and calls the producers back, so that those waiting go on. Must not be
     * called under a producer's monitor.
     */
    private void fail(Exception e) {
        abandon(e);
    }

    /**
     * Drops the rows not sent yet and takes no more, for a task that was asked to stop and return what it has. Unlike
     * {@link #close}, this is not a failure: the bulks already sent still index their rows, and {@link #finish} completes
     * normally once they settle. Rows rejected with 429 are dropped, not sent again. Does nothing once the writer is done or has
     * failed.
     */
    public void stop() {
        abandon(null);
    }

    private boolean abandoned() {
        return failure != null || stopped;
    }

    /**
     * Drops every batch not sent, with the failure {@code e} or, if that is {@code null}, without one.
     */
    private void abandon(@Nullable Exception e) {
        long dropped = 0;
        List<Releasable> pressure = new ArrayList<>();
        List<Producer> holding;
        boolean demandEnded;
        synchronized (this) {
            if (done || failure != null || (e == null && stopped)) {
                return;
            }
            if (e == null) {
                stopped = true;
            } else {
                failure = e;
            }
            for (Chunk chunk : chunks) {
                dropped += chunk.bytes();
                pressure.add(chunk.releasePressure());
                if (chunk.tripped) {
                    tripped--;
                }
                chunk.close();
            }
            chunks.clear();
            demandEnded = updateDemand();
            // under the lock that maybeDone checks, so that finish never completes while these rows are still charged
            release(dropped, () -> Releasables.close(pressure));
            holding = new ArrayList<>(producers);
        }
        for (Producer producer : holding) {
            producer.drop();
        }
        wakeOthers(demandEnded);
        cancelWaiting();
        service.execute(this::wake);
    }

    @Nullable
    private Exception readResponse(BulkResponse response) {
        try {
            return onResponse.onResponse(response);
        } catch (Exception e) {
            return e;
        }
    }

    @Nullable
    private static Exception firstFailure(BulkResponse response) {
        if (response.hasFailures() == false) {
            return null;
        }
        for (BulkItemResponse item : response.getItems()) {
            if (item.isFailed()) {
                return item.getFailure().getCause();
            }
        }
        return null;
    }
}
