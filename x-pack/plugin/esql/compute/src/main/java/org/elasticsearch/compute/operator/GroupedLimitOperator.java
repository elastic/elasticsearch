/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.PagedBytesBuilder;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.compute.aggregation.blockhash.RowKeyHash;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * An operator that limits the number of rows emitted per group.
 * For {@code LIMIT N BY x}, this accepts up to N rows for each distinct value of x.
 * Group keys use list semantics for multivalues: {@code [1,2]} and {@code [2,1]} are different groups.
 * The keys are hashed by a {@link RowKeyHash}.
 * <p>
 * Spilling, when the driver's query has a scope that spills: the operator acquires its headroom, a run writer with its
 * buffers, once its own state reaches the query's own-state minimum or the query is half way to its budget, and from
 * then on it freezes its key set when the query would cross its budget, or when the breaker trips while the keys of a
 * page are added or their counts grow. From the freeze on, a row of a key counted before keeps streaming in arrival
 * order, counted as before, and a row of any other key goes to one of {@link SpillReplay#PARTITIONS} runs chosen by a
 * hash of its key, so memory stops growing at that moment. After the input ends the frozen set is released and each
 * partition is replayed, in arrival order, through a fresh operator with the whole budget, which may freeze and
 * partition again with another seed, up to {@link SpillReplay#MAX_DEPTH}. Nothing of the key set is ever serialized:
 * the keys in the runs are disjoint from the frozen keys by construction, so no emitted row is emitted twice and no
 * count travels to disk. Output order changes for the keys first seen after the freeze only, which {@code LIMIT BY} and
 * {@code DEDUP} allow without {@code SORT}.
 * <p>
 * Nothing is reserved before a page. A trip while the keys are added leaves the key hash whole, holding the keys added
 * before it, but no row of that page is counted yet: the frozen set is the groups counted before the page, so the
 * page's keys, those added and those not, go to the runs with every later row of theirs, and no row is counted twice or
 * lost. Before the operator holds headroom it cannot freeze, and a trip fails the query as it does without spilling.
 */
public class GroupedLimitOperator implements Operator, Accountable {
    public static final class Factory implements Operator.OperatorFactory {
        private final int limitPerGroup;
        private final int[] groupChannels;
        private final List<ElementType> elementTypes;

        public Factory(int limitPerGroup, List<Integer> groupChannels, List<ElementType> elementTypes) {
            this.limitPerGroup = limitPerGroup;
            this.groupChannels = groupChannels.stream().mapToInt(Integer::intValue).toArray();
            this.elementTypes = elementTypes;
        }

        @Override
        public GroupedLimitOperator get(DriverContext driverContext) {
            return new GroupedLimitOperator(limitPerGroup, groupChannels, elementTypes, driverContext.blockFactory(), driverContext, 0, 0);
        }

        @Override
        public String describe() {
            return "GroupedLimitOperator[limitPerGroup = " + limitPerGroup + "]";
        }
    }

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(GroupedLimitOperator.class);

    private final int limitPerGroup;
    private final int[] groupChannels;
    /**
     * The keys seen, released at the end of the input once frozen, since the replay doesn't need them.
     */
    private RowKeyHash keys;
    private final BigArrays bigArrays;
    /**
     * The number of rows kept for each group. Only the first {@link #countedGroups} entries are set. Released with
     * {@link #keys}.
     */
    private IntArray counts;
    private long countedGroups;

    private int pagesProcessed;
    private long rowsReceived;
    private long rowsEmitted;

    private Page lastOutput;
    private boolean finished;

    /**
     * Everything spilling needs, present only when the driver's query has a scope that spills: without it every path is
     * the resident one.
     */
    @Nullable
    private final Spill spill;

    /**
     * An operator outside any query scope: nothing spills.
     * @param elementTypes the element type of every channel of the input, indexed by channel
     */
    public GroupedLimitOperator(int limitPerGroup, int[] groupChannels, List<ElementType> elementTypes, BlockFactory blockFactory) {
        this(limitPerGroup, groupChannels, elementTypes, blockFactory, null, 0, 0);
    }

    /**
     * @param elementTypes the element type of every channel of the input, indexed by channel
     * @param driverContext the driver's context, whose query scope decides whether this operator may spill
     * @param depth how many freezes this operator's input went through already; zero for the planned operator
     * @param seed changes the partition routing at each depth, so a partition that freezes again splits differently
     */
    @SuppressWarnings("this-escape")
    GroupedLimitOperator(
        int limitPerGroup,
        int[] groupChannels,
        List<ElementType> elementTypes,
        BlockFactory blockFactory,
        @Nullable DriverContext driverContext,
        int depth,
        int seed
    ) {
        this.limitPerGroup = limitPerGroup;
        this.groupChannels = groupChannels;
        this.bigArrays = blockFactory.bigArrays();
        this.keys = new RowKeyHash(groupChannels, elementTypes, blockFactory);
        boolean success = false;
        try {
            this.counts = bigArrays.newIntArray(16, false);
            QueryScope scope = driverContext == null ? null : driverContext.queryScope();
            // the replay's host is this operator; it reads nothing of it before the constructor is done
            this.spill = SpillReplay.applies(scope) ? new Spill(driverContext, scope, elementTypes, depth, seed) : null;
            success = true;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(keys, counts);
            }
        }
    }

    @Override
    public boolean needsInput() {
        return finished == false && lastOutput == null && (spill == null || spill.needsInput());
    }

    @Override
    public void addInput(Page page) {
        if (spill != null) {
            spill.addInput(page);
            return;
        }
        admit(page);
    }

    /**
     * The resident path: every key is added and counted, and the accepted rows become the output.
     */
    private void admit(Page page) {
        try {
            assert lastOutput == null : "has pending output page";
            int positionCount = page.getPositionCount();
            rowsReceived += positionCount;

            if (limitPerGroup == 0) {
                page.releaseBlocks();
                return;
            }

            int[] groupIds = keys.add(page);
            int[] accepted = new int[positionCount];
            int acceptedCount = 0;
            for (int position = 0; position < positionCount; position++) {
                if (accept(groupIds[position])) {
                    accepted[acceptedCount++] = position;
                }
            }

            if (acceptedCount == 0) {
                return;
            }

            /*
             * When all rows in a page are accepted the operator returns the
             * original page instance rather than a filtered copy.
             */
            if (acceptedCount == positionCount) {
                lastOutput = page.shallowCopy();
            } else {
                lastOutput = page.filter(false, accepted, 0, acceptedCount);
            }
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * Counts a row in its group and returns whether it's one of the first {@link #limitPerGroup} rows of it.
     */
    private boolean accept(int groupId) {
        if (groupId >= countedGroups) {
            counts = bigArrays.grow(counts, groupId + 1);
            counts.fill(countedGroups, groupId + 1, 0);
            countedGroups = groupId + 1;
        }
        int count = counts.get(groupId);
        if (count < limitPerGroup) {
            counts.set(groupId, count + 1);
            return true;
        }
        return false;
    }

    @Override
    public void finish() {
        finished = true;
        if (spill != null) {
            spill.replay.maybeStartFinishing(true, spill.pending != null);
        }
    }

    @Override
    public boolean isFinished() {
        if (spill == null || spill.replay.frozen() == false) {
            return lastOutput == null && finished;
        }
        return finished && lastOutput == null && spill.pending == null && spill.replay.replayDone();
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        return lastOutput != null || (spill != null && spill.replay.frozen() && (spill.pending != null || finished));
    }

    @Override
    public IsBlockedResult isBlocked() {
        // nothing to wait for before the freeze: no append, no held page and no replay exist yet
        if (spill == null || lastOutput != null || spill.replay.frozen() == false) {
            return NOT_BLOCKED;
        }
        return spill.replay.blocked(spill.pending != null);
    }

    @Override
    public Page getOutput() {
        if (spill != null && spill.replay.frozen()) {
            return spill.getOutput();
        }
        return takeLastOutput();
    }

    private Page takeLastOutput() {
        if (lastOutput == null) {
            return null;
        }
        Page result = lastOutput;
        lastOutput = null;
        pagesProcessed++;
        rowsEmitted += result.getPositionCount();
        return result;
    }

    @Override
    public long ramBytesUsed() {
        long size = SHALLOW_SIZE;
        if (keys != null) {
            size += keys.ramBytesUsed();
            size += counts.ramBytesUsed();
        }
        if (spill != null) {
            size += spill.ramBytesUsed();
        }
        return size;
    }

    private int groupCount() {
        // once frozen the keys may hold more than the groups: those of the page that tripped the breaker
        return spill != null && spill.replay.frozen() ? spill.frozenGroupCount : keys.numKeys();
    }

    /**
     * This operator's spill counters with those of its replay operators, gone and current.
     */
    SpillStatus spillStatus() {
        return spill == null ? SpillStatus.NONE : spill.replay.spillStatus();
    }

    @Override
    public Status status() {
        if (spill == null) {
            return new Status(limitPerGroup, keys.numKeys(), pagesProcessed, rowsReceived, rowsEmitted, ramBytesUsed());
        }
        return new Status(
            limitPerGroup,
            groupCount(),
            pagesProcessed,
            rowsReceived,
            rowsEmitted,
            ramBytesUsed(),
            spill.replay.rowsSpilled(),
            spill.replay.partitionsReplayed(),
            spillStatus()
        );
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(lastOutput == null ? () -> {} : lastOutput::releaseBlocks, spill, keys, counts);
    }

    @Override
    public String toString() {
        return "GroupedLimitOperator[limitPerGroup = "
            + limitPerGroup
            + ", groupKeys = "
            + Arrays.toString(groupChannels)
            + ", groups = "
            + groupCount()
            + "]";
    }

    /**
     * The spilling side of the operator: the freeze, the routing of the rows of new keys, and the replay's host. Every
     * field is touched by the driver thread only.
     */
    private final class Spill implements SpillReplay.Host, Releasable {
        private final DriverContext driverContext;
        private final QueryScope scope;
        private final List<ElementType> elementTypes;
        /** The overflow and the replay. */
        private final SpillReplay replay;
        /** Encodes the key of a row routed to a partition; created at the freeze, since only routing needs it. */
        @Nullable
        private GroupKeyEncoder encoder;
        /** A page admitted after the freeze while the writer was still being created; routed when it exists. */
        @Nullable
        private Page pending;
        private int frozenGroupCount;

        Spill(DriverContext driverContext, QueryScope scope, List<ElementType> elementTypes, int depth, int seed) {
            this.driverContext = driverContext;
            this.scope = scope;
            this.elementTypes = elementTypes;
            this.replay = new SpillReplay(driverContext, scope, this, "grouped-limit", depth, seed);
        }

        boolean needsInput() {
            if (pending != null) {
                return false;
            }
            // appends exist only after the freeze, so the monitor is taken only then
            return replay.frozen() == false || replay.appendsBlocked().listener().isDone();
        }

        void addInput(Page page) {
            // the page is the operator's from here on: a throw before it was admitted, routed or held releases it
            boolean handedOver = false;
            try {
                assert lastOutput == null : "has pending output page";
                assert pending == null : "has a page held";
                if (limitPerGroup == 0) {
                    handedOver = true;
                    admit(page);
                    return;
                }
                if (replay.frozen()) {
                    // only an append fails spilling, and appends start at the freeze
                    replay.checkSpillFailure();
                    rowsReceived += page.getPositionCount();
                    handedOver = true;
                    routeOrHold(page);
                    return;
                }
                replay.maybeAcquireHeadroom();
                replay.resolveHeadroom();
                if (replay.mayFreeze()) {
                    long own = keys.ramBytesUsed() + counts.ramBytesUsed();
                    if (scope.shouldSpill(own, estimateFor(own, page))) {
                        freeze("the query would cross its budget");
                        rowsReceived += page.getPositionCount();
                        handedOver = true;
                        routeOrHold(page);
                        return;
                    }
                }
                handedOver = true;
                admitOrFreeze(page);
            } catch (RuntimeException e) {
                if (handedOver == false) {
                    page.releaseBlocks();
                }
                throw e;
            }
        }

        /**
         * The resident path, except that the counts grow before any row is counted, and that a breaker trip while the
         * keys are added or the counts grow is the freeze when the headroom is in hand. Either way the trip comes before
         * any row of the page is counted, and the page goes through the frozen path whole.
         */
        private void admitOrFreeze(Page page) {
            boolean routed = false;
            try {
                int positionCount = page.getPositionCount();
                rowsReceived += positionCount;
                int[] groupIds;
                try {
                    groupIds = keys.add(page);
                    growCounts();
                } catch (CircuitBreakingException e) {
                    if (replay.mayFreeze() == false) {
                        throw e;
                    }
                    freeze("the breaker tripped while adding the keys of a page");
                    routed = true;
                    routeOrHold(page);
                    return;
                }
                int[] accepted = new int[positionCount];
                int acceptedCount = 0;
                for (int position = 0; position < positionCount; position++) {
                    if (accept(groupIds[position])) {
                        accepted[acceptedCount++] = position;
                    }
                }
                if (acceptedCount == 0) {
                    return;
                }
                if (acceptedCount == positionCount) {
                    lastOutput = page.shallowCopy();
                } else {
                    lastOutput = page.filter(false, accepted, 0, acceptedCount);
                }
            } finally {
                if (routed == false) {
                    page.releaseBlocks();
                }
            }
        }

        /**
         * Grows the counts to every group the keys hold, so that counting the rows of a page allocates nothing.
         */
        private void growCounts() {
            int groups = keys.numKeys();
            if (groups > countedGroups) {
                counts = bigArrays.grow(counts, groups);
                counts.fill(countedGroups, groups, 0);
                countedGroups = groups;
            }
        }

        /**
         * An upper bound of what the page may add to the operator's state: a doubling of the keys and the counts, the
         * key bytes of the page, and the filtered output page, which is at most a copy of the input.
         */
        private long estimateFor(long own, Page page) {
            long keyBytes = 0;
            for (int channel : groupChannels) {
                keyBytes += page.getBlock(channel).ramBytesUsed();
            }
            return own + keyBytes + page.ramBytesUsedByBlocks();
        }

        /**
         * Freezes the groups counted so far. The key hash may hold more, added by a page whose add tripped the breaker,
         * but none of their rows was counted, so they're left out and go to the runs like any key seen later.
         */
        private void freeze(String reason) {
            frozenGroupCount = Math.toIntExact(countedGroups);
            BlockFactory blockFactory = driverContext.blockFactory();
            PagedBytesBuilder row = new PagedBytesBuilder(
                blockFactory.bigArrays().recycler(),
                blockFactory.breaker(),
                "group-key-encoder",
                64
            );
            encoder = new GroupKeyEncoder(groupChannels, elementTypes, row);
            replay.freeze(reason, frozenGroupCount);
        }

        private void routeOrHold(Page page) {
            boolean ready;
            try {
                ready = replay.writerReady();
            } catch (RuntimeException e) {
                page.releaseBlocks();
                throw e;
            }
            if (ready) {
                route(page);
            } else {
                pending = page;
            }
        }

        /**
         * The frozen loop: a row of a key seen before keeps its count and streams, a row of any other key goes to its
         * partition's run.
         */
        private void route(Page page) {
            try {
                int positionCount = page.getPositionCount();
                int[] groupIds = keys.lookup(page);
                int acceptedCount = 0;
                int[] accepted = new int[positionCount];
                int[][] byPartition = new int[SpillReplay.PARTITIONS][];
                int[] partitionCounts = new int[SpillReplay.PARTITIONS];
                for (int pos = 0; pos < positionCount; pos++) {
                    int groupId = groupIds[pos];
                    if (groupId >= 0 && groupId < frozenGroupCount) {
                        if (accept(groupId)) {
                            accepted[acceptedCount++] = pos;
                        }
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
                if (acceptedCount == positionCount) {
                    lastOutput = page.shallowCopy();
                    return;
                }
                if (acceptedCount > 0) {
                    lastOutput = page.filter(false, accepted, 0, acceptedCount);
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

        /**
         * The output once frozen: a page that streamed, then the held page once the writer exists, then, after the
         * input ended, the replay.
         */
        Page getOutput() {
            replay.checkSpillFailure();
            if (lastOutput != null) {
                return takeLastOutput();
            }
            if (pending != null) {
                if (replay.writerReady() == false) {
                    return null;
                }
                Page page = pending;
                pending = null;
                route(page);
                replay.maybeStartFinishing(finished, false);
                if (lastOutput != null) {
                    return takeLastOutput();
                }
            }
            if (finished == false) {
                return null;
            }
            Page out = replay.advanceReplay();
            if (out != null) {
                pagesProcessed++;
                rowsEmitted += out.getPositionCount();
            }
            return out;
        }

        long ramBytesUsed() {
            return (encoder == null ? 0 : encoder.ramBytesUsed()) + replay.replayBytes();
        }

        @Override
        public long ownBytes() {
            return GroupedLimitOperator.this.ramBytesUsed();
        }

        @Override
        public Operator newReplay(int depth, int seed) {
            return new GroupedLimitOperator(
                limitPerGroup,
                groupChannels,
                elementTypes,
                driverContext.blockFactory(),
                driverContext,
                depth,
                seed
            );
        }

        @Override
        public void releaseFrozenState() {
            Releasables.close(keys, counts, encoder);
            keys = null;
            counts = null;
            encoder = null;
        }

        @Override
        public SpillStatus spillStatusOf(Operator replayOperator) {
            return ((GroupedLimitOperator) replayOperator).spillStatus();
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(pending == null ? () -> {} : pending::releaseBlocks, replay, encoder);
            pending = null;
            encoder = null;
        }
    }

    public static class Status implements Operator.Status {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "grouped_limit",
            Status::new
        );
        public static final ProfileSchema<Status> PROFILE_SCHEMA = SpillStatus.addTo(
            ProfileSchema.of(Status.class, (builder, status, params) -> status.writeProfile(builder))
                .required("limit_per_group", ProfileSchema.integer())
                .required("group_count", ProfileSchema.integer())
                .required("pages_processed", ProfileSchema.integer())
                .required("rows_received", ProfileSchema.integer())
                .required("rows_emitted", ProfileSchema.integer())
                .required("ram_bytes_used", ProfileSchema.integer())
                .required("ram_used", ProfileSchema.string())
                .optional("rows_spilled", ProfileSchema.integer())
                .optional("partitions_replayed", ProfileSchema.integer())
        ).build();

        private final int limitPerGroup;
        private final int groupCount;
        private final int pagesProcessed;
        private final long rowsReceived;
        private final long rowsEmitted;
        private final long ramBytesUsed;
        private final long rowsSpilled;
        private final int partitionsReplayed;
        private final SpillStatus spill;

        protected Status(int limitPerGroup, int groupCount, int pagesProcessed, long rowsReceived, long rowsEmitted, long ramBytesUsed) {
            this(limitPerGroup, groupCount, pagesProcessed, rowsReceived, rowsEmitted, ramBytesUsed, 0, 0, SpillStatus.NONE);
        }

        /**
         * @param rowsSpilled rows routed to a partition run after the freeze, at every depth
         * @param partitionsReplayed partitions replayed through a child operator, at every depth
         * @param spill the shared spill counters, this operator's and its replay operators' together
         */
        protected Status(
            int limitPerGroup,
            int groupCount,
            int pagesProcessed,
            long rowsReceived,
            long rowsEmitted,
            long ramBytesUsed,
            long rowsSpilled,
            int partitionsReplayed,
            SpillStatus spill
        ) {
            this.limitPerGroup = limitPerGroup;
            this.groupCount = groupCount;
            this.pagesProcessed = pagesProcessed;
            this.rowsReceived = rowsReceived;
            this.rowsEmitted = rowsEmitted;
            this.ramBytesUsed = ramBytesUsed;
            this.rowsSpilled = rowsSpilled;
            this.partitionsReplayed = partitionsReplayed;
            this.spill = spill;
        }

        protected Status(StreamInput in) throws IOException {
            limitPerGroup = in.readVInt();
            groupCount = in.readVInt();
            pagesProcessed = in.readVInt();
            rowsReceived = in.readVLong();
            rowsEmitted = in.readVLong();
            ramBytesUsed = in.readVLong();
            if (in.getTransportVersion().supports(SpillStatus.ESQL_SPILL_STATUS)) {
                rowsSpilled = in.readVLong();
                partitionsReplayed = in.readVInt();
            } else {
                rowsSpilled = 0;
                partitionsReplayed = 0;
            }
            spill = SpillStatus.readFrom(in);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(limitPerGroup);
            out.writeVInt(groupCount);
            out.writeVInt(pagesProcessed);
            out.writeVLong(rowsReceived);
            out.writeVLong(rowsEmitted);
            out.writeVLong(ramBytesUsed);
            if (out.getTransportVersion().supports(SpillStatus.ESQL_SPILL_STATUS)) {
                out.writeVLong(rowsSpilled);
                out.writeVInt(partitionsReplayed);
            }
            spill.writeTo(out);
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        public int limitPerGroup() {
            return limitPerGroup;
        }

        public int groupCount() {
            return groupCount;
        }

        public int pagesProcessed() {
            return pagesProcessed;
        }

        public long rowsReceived() {
            return rowsReceived;
        }

        public long rowsEmitted() {
            return rowsEmitted;
        }

        public long ramBytesUsed() {
            return ramBytesUsed;
        }

        public long rowsSpilled() {
            return rowsSpilled;
        }

        public int partitionsReplayed() {
            return partitionsReplayed;
        }

        public SpillStatus spill() {
            return spill;
        }

        private XContentBuilder writeProfile(XContentBuilder builder) throws IOException {
            builder.startObject();
            builder.field("limit_per_group", limitPerGroup);
            builder.field("group_count", groupCount);
            builder.field("pages_processed", pagesProcessed);
            builder.field("rows_received", rowsReceived);
            builder.field("rows_emitted", rowsEmitted);
            builder.field("ram_bytes_used", ramBytesUsed);
            builder.field("ram_used", ByteSizeValue.ofBytes(ramBytesUsed));
            // present by value: an operator that never froze writes none of these
            if (rowsSpilled > 0 || partitionsReplayed > 0 || spill.isNone() == false) {
                builder.field("rows_spilled", rowsSpilled);
                builder.field("partitions_replayed", partitionsReplayed);
                spill.toXContent(builder, ToXContent.EMPTY_PARAMS);
            }
            return builder.endObject();
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Status status = (Status) o;
            return limitPerGroup == status.limitPerGroup
                && groupCount == status.groupCount
                && pagesProcessed == status.pagesProcessed
                && rowsReceived == status.rowsReceived
                && rowsEmitted == status.rowsEmitted
                && ramBytesUsed == status.ramBytesUsed
                && rowsSpilled == status.rowsSpilled
                && partitionsReplayed == status.partitionsReplayed
                && spill.equals(status.spill);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                limitPerGroup,
                groupCount,
                pagesProcessed,
                rowsReceived,
                rowsEmitted,
                ramBytesUsed,
                rowsSpilled,
                partitionsReplayed,
                spill
            );
        }

        @Override
        public String toString() {
            return Strings.toString(this);
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.minimumCompatible();
        }
    }
}
