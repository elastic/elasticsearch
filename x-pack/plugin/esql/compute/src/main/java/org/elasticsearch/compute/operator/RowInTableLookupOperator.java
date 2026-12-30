/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.aggregation.table.RowInTableLookup;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Looks up each row of an input {@link Page} in a pre-built table and appends
 * the matching row indices as a new {@link IntBlock}.
 * <p>
 *     The table is supplied at construction time as an array of {@link Key}s,
 *     each holding one key column. Input pages may have more columns than just
 *     the key columns; {@code blockMapping} selects which blocks in the input
 *     correspond to each key, in order.
 * </p>
 * <p>
 *     For example, given a lookup table keyed on {@code class} with a
 *     non-key column {@code meaning}:
 * </p>
 * {@snippet lang="txt" :
 * ┌──────────┬───────────────────────────┐
 * │ class    │ meaning                   │
 * ├──────────┼───────────────────────────┤
 * │ Euclid   │ unpredictable behavior    │
 * │ Keter    │ extremely hard to contain │
 * │ Safe     │ safely contained          │
 * └──────────┴───────────────────────────┘
 * }
 * <p>
 *     The {@link Key} passed to this operator contains only the {@code class}
 *     column — {@code meaning} is stored separately and fetched by a downstream
 *     operator using the row index this operator emits. Given an input page:
 * </p>
 * {@snippet lang="txt" :
 * ┌─────┬─────┬──────────┐
 * │ doc │ ref │ class    │
 * ├─────┼─────┼──────────┤
 * │   0 │ 049 │ Euclid   │
 * │   1 │ 682 │ Keter    │
 * │   2 │ 179 │ Thaumiel │
 * └─────┴─────┴──────────┘
 * }
 * <p>
 *     With {@code blockMapping = [2]} ({@code class} at block 2 is the only
 *     key), the operator produces:
 * </p>
 * {@snippet lang="txt" :
 * ┌─────┬─────┬──────────┬───────────┐
 * │ doc │ ref │ class    │ row index │
 * ├─────┼─────┼──────────┼───────────┤
 * │   0 │ 049 │ Euclid   │         0 │  ← meaning: unpredictable behavior
 * │   1 │ 682 │ Keter    │         1 │  ← meaning: extremely hard to contain
 * │   2 │ 179 │ Thaumiel │      null │  ← no match: Thaumiel not in table
 * └─────┴─────┴──────────┴───────────┘
 * }
 * <p>
 *     With {@code dropMisses}, as for an inner join, the operator drops the
 *     rows that match nothing instead, so the operators after it never expand
 *     them or load their values: the {@code Thaumiel} row isn't in the output.
 * </p>
 * <p>
 *     The {@link Factory} holds the key {@link Block}s and is shared across
 *     all drivers. The table is built directly from those blocks, and this
 *     operator never releases them. Every operator the factory
 *     creates probes one shared table. The first {@link Factory#get} builds it,
 *     and a later one builds a fresh table once every operator using the old
 *     one has closed.
 * </p>
 */
public class RowInTableLookupOperator extends AbstractPageMappingToIteratorOperator {
    /**
     * The warning for a multivalued key on either side of a repeated-key join, which matches nothing. It names no join
     * command, because the warning's first line already quotes the join's own text.
     */
    private static final String MULTIVALUED_KEY_WARNING = "JOIN encountered multi-value";

    /**
     * A single key column of the lookup table: its field name and the block
     * of values (one value per table row).
     */
    public record Key(String name, Block block) {
        @Override
        public String toString() {
            return "{name="
                + name
                + ", type="
                + block.elementType()
                + ", positions="
                + block.getPositionCount()
                + ", size="
                + ByteSizeValue.ofBytes(block.ramBytesUsed())
                + "}";
        }
    }

    /**
     * Factory for {@link RowInTableLookupOperator}. The {@link Block}s inside
     * the {@link Key}s are never closed by this factory. Every operator it creates
     * shares one table: the first {@link #get} builds it and the last operator to
     * close releases it. A table per driver would multiply the build time and the
     * memory by the number of drivers, which matters once the table holds hundreds
     * of thousands of keys.
     */
    public static final class Factory implements Operator.OperatorFactory {
        private final Key[] keys;
        private final int[] blockMapping;
        private final boolean repeatedKeys;
        private final boolean dropMisses;
        private final WarningSourceLocation warningSource;
        /**
         * Whether a repeated-key table has a multivalued build key. The table skips such rows, and every operator warns
         * once, even if no probe key would have matched them. This deliberately differs from {@code LOOKUP JOIN}, which
         * warns only on a match because its Lucene index can find one. Finding one here would need an index of those rows'
         * values: hashing them adds an entry per combination of values, exponential in the multivalued key columns, and
         * indexing each column on its own still copies every value. Either costs the most when most rows are multivalued,
         * only to warn.
         */
        private final boolean multivaluedBuildKeys;
        /**
         * The table shared by the operators this factory created, or {@code null} when no operator holds one.
         * Guarded by {@code this}.
         */
        private SharedLookup shared;

        public Factory(Key[] keys, int[] blockMapping) {
            this(keys, blockMapping, false, null);
        }

        /**
         * Opt in to returning all build-side matches and reporting multivalued keys, on either side, at the join's source.
         */
        public Factory(Key[] keys, int[] blockMapping, boolean repeatedKeys, @Nullable WarningSourceLocation warningSource) {
            this(keys, blockMapping, repeatedKeys, false, warningSource);
        }

        /**
         * With {@code dropMisses}, as for an inner join, a probe row that matches nothing is left out of the output rather than
         * given a null row index.
         */
        public Factory(
            Key[] keys,
            int[] blockMapping,
            boolean repeatedKeys,
            boolean dropMisses,
            @Nullable WarningSourceLocation warningSource
        ) {
            if (keys.length < 1) {
                throw new IllegalArgumentException("expected [keys] to be non-empty");
            }
            if (repeatedKeys && warningSource == null) {
                throw new IllegalArgumentException("expected [warningSource] when [repeatedKeys] is true");
            }
            this.keys = keys;
            this.blockMapping = blockMapping;
            this.repeatedKeys = repeatedKeys;
            this.dropMisses = dropMisses;
            this.warningSource = warningSource;
            this.multivaluedBuildKeys = repeatedKeys && Arrays.stream(keys).anyMatch(key -> key.block.doesHaveMultivaluedFields());
        }

        @Override
        public Operator get(DriverContext driverContext) {
            Warnings warnings = repeatedKeys ? driverContext.createWarnings(warningSource) : Warnings.NOOP_WARNINGS;
            if (multivaluedBuildKeys) {
                warnings.registerException(IllegalArgumentException.class, MULTIVALUED_KEY_WARNING);
            }
            /*
             * Build with the node-wide parent factory, which charges the request breaker, rather than this driver's:
             * the table outlives any single driver and is released from whichever driver closes last, so it must not
             * be charged to a driver-local breaker.
             */
            SharedLookup lookup = acquire(driverContext.blockFactory().parent());
            return new RowInTableLookupOperator(driverContext.blockFactory(), keyNames(keys), lookup, blockMapping, dropMisses, warnings);
        }

        /**
         * Returns the shared table with a reference taken for the caller, building it if no live one exists.
         */
        private synchronized SharedLookup acquire(BlockFactory blockFactory) {
            // A released table stays here until its forget call gets the lock, so check it is still live.
            if (shared == null || shared.tryIncRef() == false) {
                shared = new SharedLookup(buildLookup(blockFactory, keys, repeatedKeys), this);
            }
            return shared;
        }

        private synchronized void forget(SharedLookup released) {
            if (shared == released) {
                shared = null;
            }
        }

        @Override
        public String describe() {
            return "RowInTableLookup[keys="
                + Arrays.toString(keys)
                + ", mapping="
                + Arrays.toString(blockMapping)
                + ", dropMisses="
                + dropMisses
                + "]";
        }
    }

    /**
     * A table and the count of operators using it. The last of them to release it closes the table.
     */
    private static final class SharedLookup extends AbstractRefCounted {
        private final RowInTableLookup table;
        /**
         * The factory that hands out this table. Drivers keep their factories reachable after closing their
         * operators, so a released table must be cleared from the factory to become unreachable.
         */
        private final Factory factory;

        private SharedLookup(RowInTableLookup table, Factory factory) {
            this.table = table;
            this.factory = factory;
        }

        @Override
        protected void closeInternal() {
            factory.forget(this);
            table.close();
        }
    }

    /**
     * Builds the table straight from the key blocks, which belong to the plan. Building may incRef and decRef them
     * (see BatchEncoder.DirectEncoder). Plans sent to this node's own data-node handler are not serialized, so
     * concurrently planned plans can share these blocks. Whoever publishes a key page into a plan must call
     * {@link Block#allowPassingToDifferentDriver} on it first so those ref counts are thread-safe.
     */
    static RowInTableLookup buildLookup(BlockFactory blockFactory, Key[] keys, boolean repeatedKeys) {
        Block[] blocks = new Block[keys.length];
        for (int k = 0; k < keys.length; k++) {
            blocks[k] = keys[k].block;
        }
        return RowInTableLookup.build(blockFactory, blocks, repeatedKeys);
    }

    private static List<String> keyNames(Key[] keys) {
        List<String> names = new ArrayList<>(keys.length);
        for (Key key : keys) {
            names.add(key.name);
        }
        return names;
    }

    /**
     * The driver's factory, for the results of each lookup.
     */
    private final BlockFactory blockFactory;
    private final List<String> keys;
    private final SharedLookup shared;
    private final Releasable releaseShared;
    private final int[] blockMapping;
    private final boolean dropMisses;
    private final Warnings warnings;
    /**
     * Time spent finding the next page with a match, which {@link MatchesOnly} does in {@code hasNext()}, outside the time
     * the base class measures in {@code next()}.
     */
    private long dropMissesNanos;

    /**
     * Takes ownership of one reference to {@code shared}.
     */
    private RowInTableLookupOperator(
        BlockFactory blockFactory,
        List<String> keys,
        SharedLookup shared,
        int[] blockMapping,
        boolean dropMisses,
        Warnings warnings
    ) {
        this.blockFactory = blockFactory;
        this.keys = keys;
        this.shared = shared;
        this.releaseShared = Releasables.releaseOnce(shared::decRef);
        this.blockMapping = blockMapping;
        this.dropMisses = dropMisses;
        this.warnings = warnings;
    }

    @Override
    protected ReleasableIterator<Page> receive(Page page) {
        Page mapped = page.projectBlocks(blockMapping);
        try {
            warnOnMultivaluedKeys(mapped);
            int rowIndexChannel = page.getBlockCount();
            // lookup increments any references we need to keep for the iterator
            ReleasableIterator<Page> withRowIndices = appendBlocks(
                page,
                shared.table.lookup(mapped, blockFactory, BlockFactory.DEFAULT_MAX_BLOCK_PRIMITIVE_ARRAY_SIZE)
            );
            return dropMisses ? new MatchesOnly(withRowIndices, rowIndexChannel) : withRowIndices;
        } finally {
            mapped.releaseBlocks();
        }
    }

    /**
     * A repeated-key table returns a miss for a multivalued key, so warn once for each page that has one, whatever the
     * table holds. Only repeated-key operators get real {@link Warnings}, which spares the other operators the scan.
     */
    private void warnOnMultivaluedKeys(Page keys) {
        if (warnings == Warnings.NOOP_WARNINGS) {
            return;
        }
        for (int k = 0; k < keys.getBlockCount(); k++) {
            if (keys.getBlock(k).doesHaveMultivaluedFields()) {
                warnings.registerException(IllegalArgumentException.class, MULTIVALUED_KEY_WARNING);
                return;
            }
        }
    }

    /**
     * Keeps the rows of each page that matched something. Drops a page in which no row did, rather than emit an empty page.
     */
    private final class MatchesOnly implements ReleasableIterator<Page> {
        private final ReleasableIterator<Page> pages;
        private final int rowIndexChannel;
        private Page next;

        private MatchesOnly(ReleasableIterator<Page> pages, int rowIndexChannel) {
            this.pages = pages;
            this.rowIndexChannel = rowIndexChannel;
        }

        @Override
        public boolean hasNext() {
            if (next == null && pages.hasNext()) {
                // The lookup itself runs lazily in pages.next(), so time it here.
                long start = System.nanoTime();
                while (next == null && pages.hasNext()) {
                    next = keepMatches(pages.next(), rowIndexChannel);
                }
                dropMissesNanos += System.nanoTime() - start;
            }
            return next != null;
        }

        @Override
        public Page next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            Page result = next;
            next = null;
            return result;
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(next == null ? null : next::releaseBlocks, pages);
        }
    }

    /**
     * The rows of {@code page} whose row index isn't null, or {@code null} if there are none. Takes ownership of {@code page}.
     */
    @Nullable
    private static Page keepMatches(Page page, int rowIndexChannel) {
        IntBlock rowIndices = page.getBlock(rowIndexChannel);
        if (rowIndices.mayHaveNulls() == false) {
            // Every row matched, so there's nothing to check row by row.
            return page;
        }
        if (rowIndices.areAllValuesNull()) {
            // Nothing matched, as with an empty build side.
            page.releaseBlocks();
            return null;
        }
        int[] matches = new int[page.getPositionCount()];
        int matchCount = 0;
        for (int p = 0; p < page.getPositionCount(); p++) {
            if (rowIndices.isNull(p) == false) {
                matches[matchCount++] = p;
            }
        }
        if (matchCount == page.getPositionCount()) {
            return page;
        }
        try {
            return matchCount == 0 ? null : page.filter(false, matches, 0, matchCount);
        } finally {
            page.releaseBlocks();
        }
    }

    @Override
    protected AbstractPageMappingToIteratorOperator.Status status(
        long processNanos,
        int pagesReceived,
        int pagesEmitted,
        long rowsReceived,
        long rowsEmitted
    ) {
        return super.status(processNanos + dropMissesNanos, pagesReceived, pagesEmitted, rowsReceived, rowsEmitted);
    }

    @Override
    public String toString() {
        return "RowInTableLookup["
            + shared.table
            + ", keys="
            + keys
            + ", mapping="
            + Arrays.toString(blockMapping)
            + ", dropMisses="
            + dropMisses
            + "]";
    }

    @Override
    public void close() {
        Releasables.close(super::close, releaseShared);
    }
}
