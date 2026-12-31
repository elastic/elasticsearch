/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Hashes the keys of each row to one group, keeping a multivalue whole as a list: {@code [1, 2]}, {@code [2, 1]} and
 * {@code [1, 1, 2]} are three keys, none of them the key of {@code 1}. This is what {@code LIMIT ... BY} needs, where
 * {@link BlockHash} gives a row one group per value of a multivalue. Rows whose keys hold at most one value are hashed
 * by the same {@link BlockHash}es as {@code STATS ... BY}.
 * <p>
 *     With one key column of a type that has a specialized hash, those rows go through the hash {@link BlockHash#build}
 *     picks for the column, and the rows with a multivalue through a {@link PackedValuesBlockHash} with whole multivalues,
 *     created on the first one. The ids of both are mapped to one range. Otherwise the packed hash takes every row.
 * </p>
 */
public final class RowKeyHash implements Releasable, Accountable {
    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(RowKeyHash.class);

    /**
     * The number of group ids a hash hands back at once, as for {@code STATS ... BY}.
     */
    private static final int EMIT_BATCH_SIZE = Operator.TARGET_PAGE_SIZE / Long.SIZE;
    /**
     * The size of each block of ids a hash hands back to {@link #lookup}.
     */
    private static final ByteSizeValue LOOKUP_BLOCK_SIZE = ByteSizeValue.ofKb(64);

    private final BlockFactory blockFactory;
    private final List<BlockHash.GroupSpec> multivalueSpecs;
    /**
     * Reads the single key column, {@code -1} with several key columns.
     */
    private final int singleKeyChannel;
    @Nullable
    private final BlockHash singleValues;
    @Nullable
    private final GroupMap singleValueGroups;
    @Nullable
    private PackedValuesBlockHash multivalues;
    /**
     * Maps the ids of {@link #multivalues} when {@link #singleValues} is used, {@code null} otherwise.
     */
    @Nullable
    private GroupMap multivalueGroups;
    private int groupCount;

    /**
     * @param elementTypes the element type of every channel of the input, indexed by channel
     */
    public RowKeyHash(int[] keyChannels, List<ElementType> elementTypes, BlockFactory blockFactory) {
        this.blockFactory = blockFactory;
        if (keyChannels.length == 1 && hasSpecializedHash(elementTypes.get(keyChannels[0]))) {
            // Both hashes read a page that holds only the key column.
            List<BlockHash.GroupSpec> specs = List.of(new BlockHash.GroupSpec(0, elementTypes.get(keyChannels[0])));
            this.multivalueSpecs = specs;
            this.singleKeyChannel = keyChannels[0];
            BlockHash singleValues = BlockHash.build(specs, blockFactory, EMIT_BATCH_SIZE, false, false);
            boolean success = false;
            try {
                this.singleValueGroups = new GroupMap();
                success = true;
            } finally {
                if (success == false) {
                    singleValues.close();
                }
            }
            this.singleValues = singleValues;
        } else {
            List<BlockHash.GroupSpec> specs = new ArrayList<>(keyChannels.length);
            for (int channel : keyChannels) {
                specs.add(new BlockHash.GroupSpec(channel, elementTypes.get(channel)));
            }
            this.multivalueSpecs = specs;
            this.singleKeyChannel = -1;
            this.singleValues = null;
            this.singleValueGroups = null;
            this.multivalues = newMultivalues();
        }
    }

    private static boolean hasSpecializedHash(ElementType type) {
        return switch (type) {
            case BOOLEAN, INT, LONG, BYTES_REF -> true;
            // The specialized hash for doubles maps every NaN to one key. The packed hash keeps the raw bits, so one double
            // key groups the same way as several.
            case DOUBLE, FLOAT, NULL, DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE,
                DOUBLE_RANGE -> false;
        };
    }

    private PackedValuesBlockHash newMultivalues() {
        return new PackedValuesBlockHash(multivalueSpecs, blockFactory, EMIT_BATCH_SIZE, true, false);
    }

    /**
     * Adds the keys of every row of {@code page} and returns the group of each row.
     */
    public int[] add(Page page) {
        int[] groupIds = new int[page.getPositionCount()];
        if (singleValues == null) {
            hash(multivalues, page, null, groupIds);
            groupCount = multivalues.numKeys();
            return groupIds;
        }
        Block keys = page.getBlock(singleKeyChannel);
        int[] multivalued = multivaluedPositions(keys);
        if (multivalued.length == 0) {
            keys.incRef();
            add(singleValues, singleValueGroups, keys, null, groupIds);
            return groupIds;
        }
        if (multivalues == null) {
            // both or neither: a hash without its groups would answer a lookup with its own ids
            PackedValuesBlockHash hash = newMultivalues();
            boolean success = false;
            try {
                multivalueGroups = new GroupMap();
                success = true;
            } finally {
                if (success) {
                    multivalues = hash;
                } else {
                    hash.close();
                }
            }
        }
        if (multivalued.length == groupIds.length) {
            // Every row holds a multivalue, so there's nothing to split.
            keys.incRef();
            add(multivalues, multivalueGroups, keys, null, groupIds);
            return groupIds;
        }
        int[] singleValued = complement(multivalued, groupIds.length);
        add(singleValues, singleValueGroups, keys.filter(false, singleValued), singleValued, groupIds);
        add(multivalues, multivalueGroups, keys.filter(false, multivalued), multivalued, groupIds);
        return groupIds;
    }

    /**
     * Hashes {@code keys}, releases them, and writes the group of each at its row in {@code groupIds}.
     * @param positions the row of each key, or {@code null} if the keys are every row
     */
    private static void add(BlockHash hash, GroupMap groups, Block keys, @Nullable int[] positions, int[] groupIds) {
        Page page = new Page(keys);
        try {
            hash(hash, page, positions, groupIds);
        } finally {
            page.releaseBlocks();
        }
        int count = positions == null ? groupIds.length : positions.length;
        for (int i = 0; i < count; i++) {
            int p = positions == null ? i : positions[i];
            groupIds[p] = groups.group(groupIds[p]);
        }
    }

    /**
     * Adds {@code page} to {@code hash} and writes the id of each of its rows into {@code groupIds}, failing if the
     * hash doesn't give one to every row.
     */
    private static void hash(BlockHash hash, Page page, @Nullable int[] positions, int[] groupIds) {
        int count = page.getPositionCount();
        for (int i = 0; i < count; i++) {
            groupIds[positions == null ? i : positions[i]] = -1;
        }
        hash.add(page, new PositionGroupIds(groupIds, positions));
        for (int i = 0; i < count; i++) {
            if (groupIds[positions == null ? i : positions[i]] < 0) {
                throw new IllegalStateException("row [" + i + "] has no group in " + hash);
            }
        }
    }

    /**
     * The group of each row of {@code page} whose key was added before, and {@code -1} for every other row. Adds nothing,
     * so neither the groups nor {@link #numKeys} change: for a caller that, from some point on, only needs to know which
     * rows belong to the groups it already has. Allocates per page, not per row.
     */
    public int[] lookup(Page page) {
        int[] groupIds = new int[page.getPositionCount()];
        if (singleValues == null) {
            find(multivalues, null, page, null, groupIds);
            return groupIds;
        }
        Block keys = page.getBlock(singleKeyChannel);
        int[] multivalued = multivaluedPositions(keys);
        if (multivalued.length < groupIds.length) {
            int[] singleValued = multivalued.length == 0 ? null : complement(multivalued, groupIds.length);
            findKeys(singleValues, singleValueGroups, keys, singleValued, groupIds);
        }
        if (multivalued.length == 0) {
            return groupIds;
        }
        if (multivalues == null) {
            // No multivalue was ever added, so none of these rows has a group.
            for (int p : multivalued) {
                groupIds[p] = -1;
            }
        } else {
            findKeys(multivalues, multivalueGroups, keys, multivalued.length == groupIds.length ? null : multivalued, groupIds);
        }
        return groupIds;
    }

    /**
     * Looks up the rows {@code positions} of {@code keys} in {@code hash} and writes the group of each at its row in
     * {@code groupIds}, {@code -1} if it has none.
     * @param groups maps the ids of {@code hash} to groups, or {@code null} if its ids are the groups
     * @param positions the rows to look up, or {@code null} for every row
     */
    private static void findKeys(BlockHash hash, @Nullable GroupMap groups, Block keys, @Nullable int[] positions, int[] groupIds) {
        if (positions == null) {
            keys.incRef();
        }
        Page page = new Page(positions == null ? keys : keys.filter(false, positions));
        try {
            find(hash, groups, page, positions, groupIds);
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * Looks up every row of {@code page} in {@code hash}, see {@link #findKeys}.
     */
    private static void find(BlockHash hash, @Nullable GroupMap groups, Page page, @Nullable int[] positions, int[] groupIds) {
        int i = 0;
        try (ReleasableIterator<IntBlock> lookup = hash.lookup(page, LOOKUP_BLOCK_SIZE)) {
            while (lookup.hasNext()) {
                try (IntBlock ids = lookup.next()) {
                    for (int p = 0; p < ids.getPositionCount(); p++) {
                        int group = -1;
                        if (ids.isNull(p) == false) {
                            // These rows hold one key each: at most one value per column, or a whole multivalue.
                            assert ids.getValueCount(p) == 1 : "expected one id per row but got [" + ids.getValueCount(p) + "]";
                            int id = ids.getInt(ids.getFirstValueIndex(p));
                            group = groups == null ? id : groups.find(id);
                        }
                        groupIds[positions == null ? i : positions[i]] = group;
                        i++;
                    }
                }
            }
        }
        if (i != page.getPositionCount()) {
            throw new IllegalStateException("looked up [" + i + "] rows of [" + page.getPositionCount() + "] in " + hash);
        }
    }

    private static int[] multivaluedPositions(Block keys) {
        if (keys.mayHaveMultivaluedFields() == false) {
            return new int[0];
        }
        int[] positions = new int[keys.getPositionCount()];
        int count = 0;
        for (int p = 0; p < keys.getPositionCount(); p++) {
            if (keys.getValueCount(p) > 1) {
                positions[count++] = p;
            }
        }
        return Arrays.copyOf(positions, count);
    }

    /**
     * The positions below {@code positionCount} that aren't in {@code sorted}.
     */
    private static int[] complement(int[] sorted, int positionCount) {
        int[] result = new int[positionCount - sorted.length];
        int next = 0;
        int count = 0;
        for (int p = 0; p < positionCount; p++) {
            if (next < sorted.length && sorted[next] == p) {
                next++;
            } else {
                result[count++] = p;
            }
        }
        return result;
    }

    /**
     * The number of groups.
     */
    public int numKeys() {
        return groupCount;
    }

    /**
     * The bytes the hashes and group maps hold on the breaker. Doesn't walk the tables, so it's cheap enough for a status.
     */
    @Override
    public long ramBytesUsed() {
        long size = SHALLOW_SIZE;
        if (singleValues != null) {
            size += tableBytes(singleValues) + singleValueGroups.groups.ramBytesUsed();
        }
        if (multivalues != null) {
            size += multivalues.ramBytesUsed();
        }
        if (multivalueGroups != null) {
            size += multivalueGroups.groups.ramBytesUsed();
        }
        return size;
    }

    /**
     * The table of a hash {@link BlockHash#build} picks for a single key with a specialized hash.
     */
    private static long tableBytes(BlockHash hash) {
        return switch (hash) {
            case LongBlockHash h -> h.hash.ramBytesUsed();
            case IntBlockHash h -> h.hash.ramBytesUsed();
            case BytesRefBlockHash h -> h.hash.ramBytesUsed();
            // Its three ids need no table.
            case BooleanBlockHash h -> 0;
            default -> throw new IllegalStateException("unexpected hash [" + hash + "]");
        };
    }

    @Override
    public void close() {
        Releasables.close(singleValues, singleValueGroups, multivalues, multivalueGroups);
    }

    @Override
    public String toString() {
        return "RowKeyHash{singleValues=" + singleValues + ", multivalues=" + multivalues + ", groups=" + groupCount + "}";
    }

    /**
     * Gives each id of one hash the next group the first time it's seen.
     */
    private final class GroupMap implements Releasable {
        private IntArray groups = blockFactory.bigArrays().newIntArray(16, false);
        /**
         * Entries up to here are set: a group, or {@code -1} for an id not seen yet.
         */
        private long size;

        /**
         * The group of {@code id}, or {@code -1} if it was never seen. Adds nothing. A hash can hand back an id it has
         * no key for, like the id it reserves for {@code null}, and this is where that id finds no group.
         */
        int find(int id) {
            return id < size ? groups.get(id) : -1;
        }

        int group(int id) {
            if (id >= size) {
                groups = blockFactory.bigArrays().grow(groups, id + 1);
                groups.fill(size, id + 1, -1);
                size = id + 1;
            }
            int group = groups.get(id);
            if (group < 0) {
                group = groupCount++;
                groups.set(id, group);
            }
            return group;
        }

        @Override
        public void close() {
            groups.close();
        }
    }
}
