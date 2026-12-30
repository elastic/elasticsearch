/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.common.bytes.PagedBytesBuilder;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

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
 */
public abstract class KeyedSpill implements Releasable {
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
                Page part = page.filter(false, byPartition[partition], 0, partitionCounts[partition]);
                try {
                    replay.append(partition, part);
                } finally {
                    part.releaseBlocks();
                }
            }
        } finally {
            page.releaseBlocks();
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

    /** Starts finishing the run once the input has ended and no page is held; called whenever one of those changes. */
    public final void maybeStartFinishing(boolean inputFinished) {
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

    public final long rowsSpilled() {
        return replay.rowsSpilled();
    }

    public final int partitionsReplayed() {
        return replay.partitionsReplayed();
    }

    /** This operator's spill counters with those of its replay operators, gone and current. */
    public final SpillStatus spillStatus() {
        return replay.spillStatus();
    }

    /** What the spill side holds: the key encoder and the replay. */
    public final long ramBytesUsed() {
        return (encoder == null ? 0 : encoder.ramBytesUsed()) + replay.replayBytes();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(pending == null ? () -> {} : pending::releaseBlocks, replay, encoder);
        pending = null;
        encoder = null;
    }
}
