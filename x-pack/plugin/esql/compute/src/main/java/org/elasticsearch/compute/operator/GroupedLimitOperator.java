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
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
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
 * hash of its key, so memory stops growing at that moment, but for the rows gathered into the runs' records, at most
 * {@link KeyedSpill#GATHERED_BYTES}, and the runs' index, see {@link KeyedSpill}. After the input ends the frozen set is released and each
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
            // the replay's host is this operator; it reads nothing of it before the constructor is done
            this.spill = KeyedSpill.applies(driverContext) ? new Spill(driverContext, elementTypes, depth, seed) : null;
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
        // A switch and no more: the two are compiled apart, and an operator that is not armed runs the second.
        if (spill == null || spill.addInput(page) == false) {
            admit(page);
        }
    }

    /**
     * The resident path: every key is added and counted, and the accepted rows become the output. It is all an
     * operator outside any query scope does for a page, and the one an operator runs whose query may spill for as
     * long as it is not armed: the rows of a query that never comes under pressure go through the loop they go
     * through without spilling, the same compiled method, with nothing of spilling to grow it.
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
            spill.maybeStartFinishing(true);
        }
    }

    @Override
    public boolean isFinished() {
        if (spill == null || spill.frozen() == false) {
            return lastOutput == null && finished;
        }
        return finished && lastOutput == null && spill.replayDone();
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        return lastOutput != null || (spill != null && spill.frozen() && finished);
    }

    @Override
    public IsBlockedResult isBlocked() {
        // before the freeze there is the writer to wait for, once armed, and only while pages come
        if (spill == null || lastOutput != null || (finished && spill.frozen() == false)) {
            return NOT_BLOCKED;
        }
        return spill.blocked();
    }

    @Override
    public Page getOutput() {
        if (spill != null && spill.frozen()) {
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
        return spill != null && spill.frozen() ? spill.frozenGroupCount : keys.numKeys();
    }

    /**
     * This operator's spill counters with those of its replay operators, gone and current.
     */
    SpillStatus spillStatus() {
        return spill == null ? SpillStatus.NONE : spill.spillStatus();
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
            spill.rowsSpilled(),
            spill.partitionsReplayed(),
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
     * The spilling side of the operator: when to freeze, which groups it holds, and its replay operators; the routing and
     * the replay are {@link KeyedSpill}'s. Every field is touched by the driver thread only.
     */
    private final class Spill extends KeyedSpill {
        private final List<ElementType> elementTypes;
        private int frozenGroupCount;
        /** The rows of the page being routed that stream, between {@link #beginRoute} and {@link #endRoute}. */
        private int[] routeAccepted;
        private int routeAcceptedCount;

        Spill(DriverContext driverContext, List<ElementType> elementTypes, int depth, int seed) {
            super(driverContext, groupChannels, elementTypes, "grouped-limit", depth, seed);
            this.elementTypes = elementTypes;
        }

        /**
         * Takes {@code page} if the operator is frozen or armed, and returns whether it did. One that is neither has
         * nothing to do for a page that the resident path does not do, since a trip fails the query as it does
         * without spilling: it asks its one question, see {@link #acquireHeadroom}, and leaves the page untouched to
         * {@link #admit}, so that no row loop of its own stands in for that one.
         */
        boolean addInput(Page page) {
            boolean takes;
            try {
                takes = limitPerGroup > 0 && (frozen() || acquireHeadroom());
            } catch (RuntimeException e) {
                page.releaseBlocks();
                throw e;
            }
            if (takes == false) {
                return false;
            }
            // the page is the operator's from here on: a throw before it was admitted or routed releases it
            boolean handedOver = false;
            try {
                assert lastOutput == null : "has pending output page";
                if (frozen()) {
                    // only an append fails spilling, and appends start at the freeze
                    checkSpillFailure();
                    rowsReceived += page.getPositionCount();
                    handedOver = true;
                    route(page);
                    return true;
                }
                if (shouldSpill(page)) {
                    freeze("the query would cross its budget");
                    rowsReceived += page.getPositionCount();
                    handedOver = true;
                    route(page);
                    return true;
                }
                handedOver = true;
                admitOrFreeze(page);
                return true;
            } catch (RuntimeException e) {
                if (handedOver == false) {
                    page.releaseBlocks();
                }
                throw e;
            }
        }

        /**
         * The path of an armed operator: the resident one, except that the counts grow before any row is counted, and
         * that a breaker trip while the keys are added or the counts grow is the freeze, the headroom being in hand.
         * Either way the trip comes before any row of the page is counted, and the page goes through the frozen path
         * whole.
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
                    if (mayFreeze() == false) {
                        throw e;
                    }
                    freeze("the breaker tripped while adding the keys of a page");
                    routed = true;
                    route(page);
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
         * Freezes the groups counted so far. The key hash may hold more, added by a page whose add tripped the breaker,
         * but none of their rows was counted, so they're left out and go to the runs like any key seen later.
         */
        private void freeze(String reason) {
            frozenGroupCount = Math.toIntExact(countedGroups);
            freeze(reason, frozenGroupCount);
        }

        @Override
        protected int[] lookup(Page page) {
            return keys.lookup(page);
        }

        @Override
        protected void beginRoute(Page page) {
            routeAccepted = new int[page.getPositionCount()];
            routeAcceptedCount = 0;
        }

        /** A row of a key counted before keeps its count and streams, up to the limit; past it, it's dropped. */
        @Override
        protected boolean keep(Page page, int position, int groupId) {
            if (groupId >= 0 && groupId < frozenGroupCount) {
                if (accept(groupId)) {
                    routeAccepted[routeAcceptedCount++] = position;
                }
                return true;
            }
            return false;
        }

        @Override
        protected void endRoute(Page page) {
            int[] accepted = routeAccepted;
            routeAccepted = null;
            if (routeAcceptedCount == page.getPositionCount()) {
                lastOutput = page.shallowCopy();
            } else if (routeAcceptedCount > 0) {
                lastOutput = page.filter(false, accepted, 0, routeAcceptedCount);
            }
        }

        /**
         * The output once frozen: a page that streamed, then, after the input ended, the replay.
         */
        Page getOutput() {
            checkSpillFailure();
            if (lastOutput != null) {
                return takeLastOutput();
            }
            if (finished == false) {
                return null;
            }
            Page out = replayOutput();
            if (out != null) {
                pagesProcessed++;
                rowsEmitted += out.getPositionCount();
            }
            return out;
        }

        /** The keys and the counts: the state that grows with the input, each sized without a walk. */
        @Override
        protected long ownBytes() {
            return keys.ramBytesUsed() + counts.ramBytesUsed();
        }

        @Override
        protected Operator newReplay(int depth, int seed) {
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
        protected void releaseFrozenState() {
            Releasables.close(keys, counts);
            keys = null;
            counts = null;
        }

        @Override
        protected SpillStatus spillStatusOf(Operator replayOperator) {
            return ((GroupedLimitOperator) replayOperator).spillStatus();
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
