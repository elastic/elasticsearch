/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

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
 * operators. What is here: the headroom, the routing of rows to the runs, a page held while the run writer is being
 * created, and the replay. Every method is called by the driver thread only.
 * <p>
 * The rows a page routes to a partition gather with those of the pages before until they make a record of
 * {@link #RECORD_BYTES}, or until the partitions hold {@link #GATHERED_BYTES} together and the largest goes, so a
 * record is at least {@code GATHERED_BYTES / PARTITIONS}, 16 KB, but for the last of each partition and those of pages
 * whose rows cannot be copied into another page. A record per page and partition would make a record of a few rows,
 * an index entry for each, and a replay page as small. The run's index takes 16 bytes per record and its arrays grow
 * by doubling, and it is counted on the breaker without being refused: at most 48 bytes per 16 KB written, about 3 MB
 * per GB a run holds, by which its index may take the breaker past its limit.
 */
public abstract class KeyedSpill implements Releasable {
    /** A partition's rows make a record once they hold this much. */
    static final long RECORD_BYTES = 64 * 1024;
    /** The most the partitions hold together between records: past it the largest makes a record. */
    static final long GATHERED_BYTES = 1024 * 1024;

    protected final DriverContext driverContext;
    protected final QueryScope scope;
    private final int[] groupChannels;
    private final List<ElementType> elementTypes;
    private final SpillReplay replay;
    /** Encodes the key of a row routed to a partition; created at the freeze, since only routing needs it. */
    @Nullable
    private GroupKeyEncoder encoder;
    /** A page admitted after the freeze while the writer was still being created; routed when it exists. */
    @Nullable
    private Page pending;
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

    /** The operator's own state size: what decides when headroom is acquired. Called once per page before the freeze. */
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

    /**
     * Whether the operator may take a page: not while it holds one for the writer, nor while the appends are queued.
     */
    public final boolean needsInput() {
        if (pending != null) {
            return false;
        }
        // appends exist only after the freeze, so the monitor is taken only then
        return replay.frozen() == false || replay.appendsBlocked().listener().isDone();
    }

    /** Whether appends may be queued now; what an operator checks before it routes rows of its own. */
    public final boolean appendsReady() {
        return replay.appendsBlocked().listener().isDone();
    }

    /** Throws the failure of an append, if one failed. */
    public final void checkSpillFailure() {
        replay.checkSpillFailure();
    }

    /**
     * Asks for the headroom once the scope says the operator may arm, see {@link QueryScope#mayArm}, takes it when it
     * landed, and returns whether the operator may freeze. Called once per page; until armed it costs what
     * {@code mayArm} costs and the operator holds nothing it would not hold without spilling, so a trip fails the
     * query as it does then.
     */
    public final boolean acquireHeadroom() {
        replay.maybeAcquireHeadroom();
        replay.resolveHeadroom();
        return replay.mayFreeze();
    }

    /** Whether the operator may freeze: headroom was asked for and not refused. */
    public final boolean mayFreeze() {
        return replay.mayFreeze();
    }

    /** Whether the query would cross its budget with {@code estimate} more, and {@code own} is enough to be the one to spill. */
    public final boolean shouldSpill(long own, long estimate) {
        return scope.shouldSpill(own, estimate);
    }

    /**
     * Freezes the key set. From here on every page goes through {@link #routeOrHold}.
     * @param heldGroups the number of groups the operator holds, for the log
     */
    public final void freeze(String reason, long heldGroups) {
        BlockFactory blockFactory = driverContext.blockFactory();
        PagedBytesBuilder row = new PagedBytesBuilder(blockFactory.bigArrays().recycler(), blockFactory.breaker(), "group-key-encoder", 64);
        encoder = new GroupKeyEncoder(groupChannels, elementTypes, row);
        replay.freeze(reason, heldGroups);
    }

    /** Routes {@code page}, which this takes, or holds it until the writer exists. */
    public final void routeOrHold(Page page) {
        boolean ready;
        try {
            ready = replay.writerReady();
        } catch (RuntimeException e) {
            page.releaseBlocks();
            throw e;
        }
        if (ready) {
            route(page, true);
        } else {
            pending = page;
        }
    }

    /**
     * Sends every row of {@code page}, which this takes, to the runs: rows the operator held in memory and gives up.
     * Only once the writer exists.
     */
    public final void spill(Page page) {
        assert pending == null && replay.writerReady() : "spilling a page before the writer exists";
        route(page, false);
    }

    /**
     * The frozen loop: the operator keeps the rows it holds, any other row goes to its partition's run.
     */
    private void route(Page page, boolean offer) {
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
            long bytes = part.ramBytesUsedByBlocks();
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

    /** Whether a page is held for the writer. */
    public final boolean holdsPage() {
        return pending != null;
    }

    /**
     * Routes the held page once the writer exists.
     * @return {@code false} while the writer is still being created
     */
    public final boolean routeHeldPage() {
        if (pending == null) {
            return true;
        }
        if (replay.writerReady() == false) {
            return false;
        }
        Page page = pending;
        pending = null;
        route(page, true);
        return true;
    }

    /**
     * Starts finishing the run once the input has ended and no page is held, after the last records; called whenever one
     * of those changes.
     */
    public final void maybeStartFinishing(boolean inputFinished) {
        if (inputFinished && pending == null && replay.frozen()) {
            writeAllRecords();
        }
        replay.maybeStartFinishing(inputFinished, pending != null);
    }

    /** The next page of the replay, or {@code null} when waiting or done. Publishes the run first, if not yet done. */
    public final Page replayOutput() {
        return replay.advanceReplay();
    }

    public final boolean replayDone() {
        return replay.replayDone();
    }

    /** What the frozen operator waits on: the headroom for a held page, the appends, the finish, the replay. */
    public final IsBlockedResult blocked() {
        return replay.blocked(pending != null);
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
        Releasables.closeExpectNoException(
            pending == null ? () -> {} : pending::releaseBlocks,
            () -> Releasables.close(gathered),
            replay,
            encoder
        );
        pending = null;
        encoder = null;
        Arrays.fill(gathered, null);
        gatheredBytes = 0;
        gatheredRows = 0;
    }
}
