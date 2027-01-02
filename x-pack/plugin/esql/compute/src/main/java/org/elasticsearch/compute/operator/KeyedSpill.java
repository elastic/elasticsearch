/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.PagedBytesBuilder;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * The spilling side of an operator that keeps state per group key and, when memory runs short, freezes its key set:
 * from the freeze on, a row of a group the operator holds is handled in memory as before, and a row of any other group
 * goes to one of {@link SpillReplay#PARTITIONS} runs chosen by a hash of its key. After the input ends each run is
 * replayed through a fresh operator of the same kind. The groups in the runs are disjoint from the held ones by
 * construction, so an operator whose result is a function of each group's rows alone gives the same rows, in another
 * order.
 * <p>
 * What stays with the operator: when to freeze, which groups it holds, what it does with a row it holds, and its replay
 * operators. What is here: the headroom, the routing of rows to the runs, and the replay. Every method is called by the
 * driver thread only.
 * <p>
 * The headroom is {@link #ROUTING_RESERVE_BYTES} held on the driver's breaker and the run writer, both taken once the
 * scope arms the operator, see {@link QueryScope#mayArm}, the reserve first, and with it the key encoder routing
 * takes. Once the writer has landed the operator may freeze, on the budget or on a trip, and the freeze gives the
 * reserve back to the breaker: what routing allocates after a trip, the lookup of a page's keys, its parts, the rows
 * gathered for records, comes out of that, for pages up to {@link Operator#TARGET_PAGE_SIZE}. Between the pages that
 * follow, the operator holds again what the rows gathered have left of {@link #GATHERED_BYTES}, so that no other
 * driver of the node takes the room they grow into, see {@link #route}. Until it is armed the operator stays in
 * memory, and a trip fails the query as it does without spilling. From the arming to the writer's landing it takes no
 * page, see {@link #needsInput}: the page after the arming can freeze, however short the input, where a page taken in
 * between could only grow the operator or trip. A reserve or an encoder the breaker refuses, or a writer the store
 * does, leaves the operator in memory for good, holding nothing it would not hold without spilling: the reserve goes
 * back when the refusal is seen, and no writer is asked for before the breaker has given both.
 * <p>
 * The rows a page routes to a partition gather with those of the pages before until they make a record of
 * {@link #RECORD_BYTES}, or until the partitions hold {@link #GATHERED_BYTES} together and the largest goes, so a
 * record is at least {@code GATHERED_BYTES / PARTITIONS}, 16 KB, but for the last of each partition and those of pages
 * whose rows cannot be copied into another page. A record per page and partition would make a record of a few rows,
 * an index entry for each, and a replay page as small. The run's index takes 16 bytes per record, and the writer
 * counts it on the breaker without a check up to its allowance of 2^20 records, see
 * {@code FramedRunWriter.Options#uncheckedIndexEntries}: at most 16 MiB of index per open run past the limit, and as
 * much again for the copy at the seal; past the allowance the index is a checked charge, and a refusal fails the
 * query with the breaker's exception. With records of 16 KB or more, a run reaches the allowance only past 16 GB.
 * <p>
 * The freeze covers the input on a node where the reserve's page part is still free when a page comes: the page
 * that froze finds all of the reserve, and a later one the room kept for its gathered rows. What routing a page takes
 * for the moment on top of that, the lookup of its keys, the copy of its rows past that room and the copy a record
 * is made of, about the page and {@link #RECORD_BYTES} together, comes from the breaker at every page and goes back
 * to it: on a node whose other drivers leave less than that free between two pages, the frozen path trips and the
 * query fails with the breaker's exception, as it does without spilling. To hold that part between pages too would
 * keep the source from its next page on a node that has just said no.
 * <p>
 * The replay is not covered: it reads the run back and fills operators of its own, and a trip there fails
 * the query with the breaker's exception, with everything released. A replay operator that holds the own-state
 * minimum arms and takes headroom of its own, so where that minimum is below what arming costs, set so or lowered
 * to an operator's share of a small budget, see {@link QueryScope#minSpillBytes}, a replay of a partition of a few
 * MB may take its headroom from a node that the replay's next read then finds full; at the production minimum,
 * {@code SpillSettings.MIN_SPILL_BYTES}, 16 MB, under a budget that leaves it in force, a replay under it does not
 * arm.
 */
public abstract class KeyedSpill implements Releasable {
    /** A partition's rows make a record once they hold this much. */
    public static final long RECORD_BYTES = 64 * 1024;
    /** The most the partitions hold together between records: past it the largest makes a record. */
    static final long GATHERED_BYTES = 1024 * 1024;
    /**
     * Held from the arming to the freeze, for what routing allocates: the rows gathered, and, per page, its keys'
     * lookup, its parts, a record made of them and the pages an operator makes of rows it gives up. After the freeze
     * the first part stays held between pages, less the rows gathered, and the second is the breaker's again.
     */
    public static final long ROUTING_RESERVE_BYTES = GATHERED_BYTES + 4L * Operator.TARGET_PAGE_SIZE;
    /** The depth of the last level of replays, whose operators stay in memory. */
    public static final int MAX_DEPTH = SpillReplay.MAX_DEPTH;

    protected final DriverContext driverContext;
    protected final QueryScope scope;
    private final int[] groupChannels;
    private final List<ElementType> elementTypes;
    private final SpillReplay replay;
    /** Encodes the key of a row routed to a partition; created with the reserve, so that the freeze allocates nothing. */
    @Nullable
    private GroupKeyEncoder encoder;
    /** Whether the operator is armed and not frozen yet: from the arming to the freeze it holds the whole reserve. */
    private boolean reserved;
    /**
     * The bytes of the reserve held on the driver's breaker now: all of it while {@link #reserved}; after the freeze,
     * between two pages, the room the rows gathered have left; nothing once the input has ended. See {@link #route}.
     */
    private long heldReserve;
    /** How deep {@link #route} is nested: an operator sends rows of its own to the runs while a page is routed. */
    private int routing;
    /** Whether the input has ended: nothing is gathered from then on. */
    private boolean inputEnded;
    /** Whether the writer landed, with the reserve held and the encoder made: the operator may freeze. */
    private boolean ready;
    /**
     * Whether the operator stays in memory for good: the breaker refused the reserve or the store the writer, or it
     * replays at {@link #MAX_DEPTH}, where nothing spills and so nothing is asked for.
     */
    private boolean unarmable;
    /** Whether rows of every type the operator holds can be copied into another page, as gathering them takes. */
    private final boolean gathers;
    /** The rows routed to each partition and not yet in a record; created as rows come. */
    private final Gathered[] gathered = new Gathered[SpillReplay.PARTITIONS];
    private long gatheredBytes;
    private long gatheredRows;

    /**
     * Whether an operator under {@code driverContext} spills at all: only in a query whose scope spills.
     */
    public static boolean applies(@Nullable DriverContext driverContext) {
        return driverContext != null && SpillReplay.applies(driverContext.queryScope());
    }

    /**
     * @param name names the runs, with the depth and the seed
     * @param depth how many freezes the operator's input went through already; zero for a planned operator
     * @param seed changes the partition routing at each depth, so a partition that freezes again splits differently
     */
    @SuppressWarnings("this-escape")
    protected KeyedSpill(
        DriverContext driverContext,
        int[] groupChannels,
        List<ElementType> elementTypes,
        String name,
        int depth,
        int seed
    ) {
        this.driverContext = driverContext;
        this.scope = driverContext.queryScope();
        this.groupChannels = groupChannels;
        this.elementTypes = elementTypes;
        this.gathers = elementTypes.stream().noneMatch(type -> type == ElementType.COMPOSITE || type == ElementType.UNKNOWN);
        this.unarmable = depth >= MAX_DEPTH;
        // the replay reads nothing of its host before the host's constructor is done
        this.replay = new SpillReplay(driverContext, scope, new SpillReplay.Host() {
            @Override
            public long ownBytes() {
                return KeyedSpill.this.ownBytes();
            }

            @Override
            public Operator newReplay(int depth, int seed) {
                return KeyedSpill.this.newReplay(depth, seed);
            }

            @Override
            public void releaseFrozenState() {
                KeyedSpill.this.releaseFrozenState();
                Releasables.close(encoder);
                encoder = null;
            }

            @Override
            public SpillStatus spillStatusOf(Operator replay) {
                return KeyedSpill.this.spillStatusOf(replay);
            }
        }, name, depth, seed);
    }

    // ---- what the operator provides

    /**
     * The operator's own state size: what decides when headroom is acquired, and whether a crossing is the operator's
     * to spill. Asked before the freeze only, at most once per page: until armed only while the query is under
     * pressure and holds the own-state minimum on this node, and then at every page. So a page pays for one answer,
     * which must not cost more with the rows the operator holds: an estimate from a bounded sample will do.
     */
    protected abstract long ownBytes();

    /** A fresh operator of the same kind for one partition's rows, one level deeper, routing with another seed. */
    protected abstract Operator newReplay(int depth, int seed);

    /** Releases the frozen state once the run is published, so that the replay runs with the whole budget. */
    protected abstract void releaseFrozenState();

    /** The spill counters of a replay operator this operator created. */
    protected abstract SpillStatus spillStatusOf(Operator replay);

    /** The group of each row of {@code page} among those the operator holds, and {@code -1} for any other row. */
    protected abstract int[] lookup(Page page);

    /** Called once before the rows of a routed page are offered to {@link #keep}. */
    protected abstract void beginRoute(Page page);

    /**
     * Whether the row at {@code position} stays with the operator, which handles it here; {@code false} sends it to the
     * runs. Called once per routed row.
     */
    protected abstract boolean keep(Page page, int position, int groupId);

    /** Called once after every row of a routed page was offered to {@link #keep}, before its rows go to the runs. */
    protected abstract void endRoute(Page page);

    // ---- the freeze

    public final boolean frozen() {
        return replay.frozen();
    }

    /** The name of the operator's runs: its kind, with the depth and the seed, which tell the levels of replay apart. */
    protected final String runName() {
        return replay.runName();
    }

    /**
     * Whether the operator may take a page: not while the appends are queued, and not between the arming and the
     * landing of the writer, or its refusal.
     */
    public final boolean needsInput() {
        if (replay.frozen()) {
            // appends exist only after the freeze, so the monitor is taken only then
            return replay.appendsBlocked().listener().isDone();
        }
        return awaitsWriter() == false;
    }

    /**
     * Whether the operator is armed and its writer in flight: neither landed nor refused. A refusal is acted on here,
     * where the driver looks first once the creation has answered: the reserve goes back at once, not at a next page
     * that may be long in coming.
     */
    private boolean awaitsWriter() {
        if (reserved == false || ready || replay.writerReady()) {
            return false;
        }
        if (replay.mayFreeze()) {
            return true;
        }
        disarm();
        unarmable = true;
        return false;
    }

    /** Throws the failure of an append, if one failed, as the driver's own, see {@link #asDriverFailure}. */
    public final void checkSpillFailure() {
        replay.checkSpillFailure();
    }

    /**
     * A spill failure as the driver's own: what under it says by itself how the query failed, the breaker's refusal,
     * the store's limit or a pool with no room for the codec, is thrown as itself, so that the query fails with its
     * status, however the run writer wrapped it for the records queued after the one it refused. Any other failure is
     * thrown as it came. This is the replay's mapping, which it applies to every failure of the partition runs; it is
     * here for the writers and reads an operator drives itself, as the sorted stage of grouped Top-N does.
     */
    public static RuntimeException asDriverFailure(RuntimeException e) {
        RuntimeException own = SpillReplay.ownFailure(e);
        return own == null ? e : own;
    }

    /**
     * What the blocks of {@code page} hold, summed without the stream {@link Page#ramBytesUsedByBlocks} builds with
     * every call: the replay's sum, here for an operator that puts a page to the scope's policy itself, as Top-N does.
     */
    public static long blockBytes(Page page) {
        return SpillReplay.blockBytes(page);
    }

    /**
     * Takes the reserve, makes the key encoder and asks for the writer once the scope says the operator may arm, see
     * {@link QueryScope#mayArm}, and returns whether the operator may freeze: once the writer landed. Called once per
     * page; until armed it costs one {@code mayArm} with what the query holds on this node in place of the operator's
     * size, which is asked for only once the query is under pressure and holds the minimum, and the operator holds
     * nothing it would not hold without spilling, so a trip fails the query as it does then. An operator the breaker
     * or the store refused gives back all it took to arm and holds that little again.
     */
    public final boolean acquireHeadroom() {
        if (ready) {
            return true;
        }
        if (unarmable) {
            return false;
        }
        if (reserved == false) {
            // first with all the query holds on this node, which the operator's state is a part of: a query that holds
            // less than an operator has to, or is under no pressure, answers with a comparison and a read or two, and
            // only then the operator's own size, which may take a sample to work out
            if (scope.mayArm(scope.usedBytes()) == false || ownBytes() < scope.minSpillBytes()) {
                return false;
            }
            try {
                driverContext.breaker().addEstimateBytesAndMaybeBreak(ROUTING_RESERVE_BYTES, "spill routing reserve");
            } catch (CircuitBreakingException e) {
                // asked again at each page, a refusal would trip the breaker at each page: a node this full fails the
                // query on the operator's next trip either way
                unarmable = true;
                return false;
            }
            reserved = true;
            heldReserve = ROUTING_RESERVE_BYTES;
            try {
                // before the writer is asked for: a trip here leaves nothing to give back but the reserve
                CircuitBreaker breaker = driverContext.breaker();
                BlockFactory blockFactory = driverContext.blockFactory();
                PagedBytesBuilder row = new PagedBytesBuilder(blockFactory.bigArrays().recycler(), breaker, "group-key-encoder", 64);
                encoder = new GroupKeyEncoder(groupChannels, elementTypes, row);
            } catch (CircuitBreakingException e) {
                disarm();
                unarmable = true;
                return false;
            }
            replay.maybeAcquireHeadroom();
            if (replay.mayFreeze() == false) {
                // the scope answered no on its second look; ask again at the next page
                disarm();
                return false;
            }
        }
        if (replay.writerReady() == false) {
            if (replay.mayFreeze() == false) {
                // the store refused the writer
                disarm();
                unarmable = true;
            }
            return false;
        }
        ready = true;
        return true;
    }

    /** Gives back what an armed operator holds for a freeze that will not come now: the reserve and the encoder. */
    private void disarm() {
        releaseReserve();
        Releasables.close(encoder);
        encoder = null;
    }

    private void releaseReserve() {
        reserved = false;
        holdReserve(0);
    }

    /** Holds {@code bytes} of the reserve: gives the difference back or takes it, without a check either way. */
    private void holdReserve(long bytes) {
        if (bytes != heldReserve) {
            driverContext.breaker().addWithoutBreaking(bytes - heldReserve);
            heldReserve = bytes;
        }
    }

    /** Whether the operator may freeze: the writer landed and the reserve is held. */
    public final boolean mayFreeze() {
        return ready;
    }

    /**
     * Whether the operator, armed, spills at this page: it holds the own-state minimum, and the query would cross its
     * budget with what the page may add. That is bounded by the operator's state doubling, its keys and its output,
     * the page's keys and at most a copy of the page, so twice the page; the page is sized only once the own size
     * passed the minimum, in one indexed loop over its blocks.
     */
    public final boolean shouldSpill(Page page) {
        long own = ownBytes();
        if (own < scope.minSpillBytes()) {
            return false;
        }
        return scope.shouldSpill(own, own + 2 * SpillReplay.blockBytes(page));
    }

    /**
     * Freezes the key set, which only {@link #mayFreeze} allows, and gives the reserve back to the breaker for the
     * page that froze. From here on every page goes through {@link #route}, which keeps a part of it between pages.
     * @param heldGroups the number of groups the operator holds, for the log
     */
    public final void freeze(String reason, long heldGroups) {
        assert ready && reserved : "freezing without the reserve";
        ready = false;
        releaseReserve();
        replay.freeze(reason, heldGroups);
    }

    /** Routes {@code page}, which this takes: the operator keeps the rows it holds, the others go to the runs. */
    public final void route(Page page) {
        route(page, true);
    }

    /**
     * Sends every row of {@code page}, which this takes, to the runs: rows the operator held in memory and gives up.
     */
    public final void spill(Page page) {
        route(page, false);
    }

    /**
     * The frozen loop: the operator keeps the rows it holds, any other row goes to its partition's run.
     * <p>
     * Between two pages the operator holds, of the reserve, the room the rows gathered have left of
     * {@link #GATHERED_BYTES}: another driver of the node cannot take what the next page's rows will gather into. It
     * goes back to the breaker for the page, and what the page's rows left of it is taken back after, without a
     * check: it was the operator's a moment ago. The rest of the reserve, what routing a page takes for the moment,
     * stays with the breaker from the freeze on: held between pages, it would keep the source from its next page on a
     * node that has just said no.
     */
    private void route(Page page, boolean offer) {
        if (routing++ == 0) {
            holdReserve(0);
        }
        try {
            int positionCount = page.getPositionCount();
            int[] groupIds = offer ? lookup(page) : null;
            if (offer) {
                beginRoute(page);
            }
            int keptCount = 0;
            int[][] byPartition = new int[SpillReplay.PARTITIONS][];
            int[] partitionCounts = new int[SpillReplay.PARTITIONS];
            for (int pos = 0; pos < positionCount; pos++) {
                if (offer && keep(page, pos, groupIds[pos])) {
                    keptCount++;
                    continue;
                }
                int partition = replay.partitionOf(encoder.encode(page, pos));
                int[] positions = byPartition[partition];
                if (positions == null) {
                    positions = new int[8];
                    byPartition[partition] = positions;
                } else if (partitionCounts[partition] == positions.length) {
                    positions = Arrays.copyOf(positions, positions.length * 2);
                    byPartition[partition] = positions;
                }
                positions[partitionCounts[partition]++] = pos;
            }
            if (offer) {
                endRoute(page);
            }
            if (keptCount == positionCount) {
                return;
            }
            for (int partition = 0; partition < SpillReplay.PARTITIONS; partition++) {
                if (partitionCounts[partition] == 0) {
                    continue;
                }
                gather(partition, page.filter(false, byPartition[partition], 0, partitionCounts[partition]));
            }
            writeFullPartitions();
        } finally {
            page.releaseBlocks();
            if (--routing == 0 && inputEnded == false) {
                holdReserve(Math.max(0, GATHERED_BYTES - gatheredBytes));
            }
        }
    }

    // ---- the records

    /**
     * Adds {@code part}, which this takes, to its partition's rows. A part whose rows cannot be copied, or whose documents
     * are referenced apart from the rows gathered, makes the records it needs at once, after the rows before it.
     */
    private void gather(int partition, Page part) {
        try {
            IndexedByShardId<? extends RefCounted> documents = null;
            boolean copies = gathers;
            int docBlocks = 0;
            for (int b = 0; b < part.getBlockCount(); b++) {
                if (part.getBlock(b) instanceof DocBlock docBlock) {
                    docBlocks++;
                    documents = docBlock.asVector().refCounteds();
                    // rows read through origins of their own number them in tables apart
                    copies &= docBlock.asVector().origins() == null;
                }
            }
            copies &= docBlocks <= 1;
            Gathered rows = gathered[partition];
            if (copies == false || (rows != null && rows.rows > 0 && rows.documents != documents)) {
                writeRecord(partition);
            }
            if (copies == false) {
                Page record = part;
                part = null;
                append(partition, record);
                return;
            }
            if (rows == null) {
                rows = new Gathered();
                gathered[partition] = rows;
            }
            long bytes = SpillReplay.blockBytes(part);
            rows.parts.add(part);
            rows.rows += part.getPositionCount();
            rows.bytes += bytes;
            rows.documents = documents;
            gatheredRows += part.getPositionCount();
            gatheredBytes += bytes;
            part = null;
        } finally {
            if (part != null) {
                part.releaseBlocks();
            }
        }
    }

    /** Makes a record of every partition that holds {@link #RECORD_BYTES}, then of the largest while all hold too much. */
    private void writeFullPartitions() {
        for (int partition = 0; partition < SpillReplay.PARTITIONS; partition++) {
            Gathered rows = gathered[partition];
            if (rows != null && rows.bytes >= RECORD_BYTES) {
                writeRecord(partition);
            }
        }
        while (gatheredBytes > GATHERED_BYTES) {
            int largest = 0;
            for (int partition = 1; partition < SpillReplay.PARTITIONS; partition++) {
                if (gathered[partition] != null && (gathered[largest] == null || gathered[partition].bytes > gathered[largest].bytes)) {
                    largest = partition;
                }
            }
            writeRecord(largest);
        }
    }

    /** Makes a record of every partition's rows: before the run is finished. */
    private void writeAllRecords() {
        if (gatheredRows == 0) {
            return;
        }
        for (int partition = 0; partition < SpillReplay.PARTITIONS; partition++) {
            writeRecord(partition);
        }
    }

    /** Makes one record of the rows {@code partition} gathered, if any. */
    private void writeRecord(int partition) {
        Gathered rows = gathered[partition];
        if (rows == null || rows.rows == 0) {
            return;
        }
        Page record = rows.concat(driverContext.blockFactory());
        gatheredRows -= rows.rows;
        gatheredBytes -= rows.bytes;
        rows.clear();
        append(partition, record);
    }

    /** Queues {@code record}, which this takes, at the writer. */
    private void append(int partition, Page record) {
        try {
            replay.append(partition, record);
        } finally {
            record.releaseBlocks();
        }
    }

    /** The parts routed to one partition and not yet in a record, in the order they came. */
    private static final class Gathered implements Releasable {
        private final List<Page> parts = new ArrayList<>();
        private int rows;
        private long bytes;
        /** The shard references of the parts' documents, which a record's documents take; null without documents. */
        @Nullable
        private IndexedByShardId<? extends RefCounted> documents;

        /**
         * One page of every part, the parts' own when there is one; the parts stay here if the copy fails, for the close
         * to release them.
         */
        Page concat(BlockFactory blockFactory) {
            if (parts.size() == 1) {
                Page only = parts.getFirst();
                parts.clear();
                return only;
            }
            Page first = parts.getFirst();
            Block[] blocks = new Block[first.getBlockCount()];
            boolean success = false;
            try {
                for (int b = 0; b < blocks.length; b++) {
                    try (Block.Builder builder = builderFor(b, blockFactory)) {
                        for (Page part : parts) {
                            builder.copyFrom(part.getBlock(b), 0, part.getPositionCount());
                        }
                        blocks[b] = builder.build();
                    }
                }
                Page record = new Page(rows, blocks);
                success = true;
                close();
                return record;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
        }

        /** A builder of the type of the parts' blocks at {@code b}: a block of nulls goes into a builder of any type. */
        private Block.Builder builderFor(int b, BlockFactory blockFactory) {
            ElementType type = ElementType.NULL;
            for (Page part : parts) {
                ElementType partType = part.getBlock(b).elementType();
                if (partType != ElementType.NULL) {
                    type = partType;
                    break;
                }
            }
            Block.Builder builder = type.newBlockBuilder(rows, blockFactory);
            if (type == ElementType.DOC) {
                ((DocBlock.Builder) builder).shardRefCounters(documents);
            }
            return builder;
        }

        void clear() {
            rows = 0;
            bytes = 0;
            documents = null;
        }

        @Override
        public void close() {
            for (Page part : parts) {
                part.releaseBlocks();
            }
            parts.clear();
        }
    }

    // ---- the end of the input and the replay

    /** Starts finishing the run once the input has ended, after the last records. */
    public final void maybeStartFinishing(boolean inputFinished) {
        if (inputFinished && replay.frozen()) {
            // no page comes any more: the room kept for gathered rows goes back, for their records and the replay
            inputEnded = true;
            holdReserve(0);
            writeAllRecords();
        }
        replay.maybeStartFinishing(inputFinished, false);
    }

    /** The next page of the replay, or {@code null} when waiting or done. Publishes the run first, if not yet done. */
    public final Page replayOutput() {
        return replay.advanceReplay();
    }

    public final boolean replayDone() {
        return replay.replayDone();
    }

    /** What the operator waits on: armed, the writer's landing; frozen, the appends, the finish, the replay. */
    public final IsBlockedResult blocked() {
        if (replay.frozen()) {
            return replay.blocked(false);
        }
        // not armed, this is two reads: no monitor before the freeze
        return awaitsWriter() ? replay.blocked(true) : Operator.NOT_BLOCKED;
    }

    /** The rows routed to the runs, those gathered for a record included. */
    public final long rowsSpilled() {
        return replay.rowsSpilled() + gatheredRows;
    }

    public final int partitionsReplayed() {
        return replay.partitionsReplayed();
    }

    /** This operator's spill counters with those of its replay operators, gone and current. */
    public final SpillStatus spillStatus() {
        return replay.spillStatus();
    }

    /** What the spill side holds: the key encoder, the rows gathered for records and the replay. */
    public final long ramBytesUsed() {
        return (encoder == null ? 0 : encoder.ramBytesUsed()) + gatheredBytes + replay.replayBytes();
    }

    @Override
    public void close() {
        ready = false;
        releaseReserve();
        Releasables.closeExpectNoException(() -> Releasables.close(gathered), replay, encoder);
        encoder = null;
        Arrays.fill(gathered, null);
        gatheredBytes = 0;
        gatheredRows = 0;
    }
}
