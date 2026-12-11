/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

/**
 * {@link Block#lookup Looks up} values from a provided {@link Block} and
 * merged them into each {@link Page}.
 */
public class ColumnLoadOperator extends AbstractPageMappingToIteratorOperator {
    public record Values(String name, Block block) {
        @Override
        public String toString() {
            return name + ":" + block.elementType();
        }
    }

    /**
     * Factory for {@link ColumnLoadOperator}. The {@link Block} inside {@link Values}
     * is never closed by this factory; each operator instance deep-copies it into its
     * own {@link BlockFactory} on construction.
     */
    public record Factory(Values values, int positionsOrd) implements OperatorFactory {
        @Override
        public Operator get(DriverContext driverContext) {
            return new ColumnLoadOperator(new Values(values.name, values.block.deepCopy(driverContext.blockFactory())), positionsOrd);
        }

        @Override
        public String describe() {
            return "ColumnLoad[values=" + values + ", positions=" + positionsOrd + "]";
        }
    }

    private final Values values;
    private final int positionsOrd;

    public ColumnLoadOperator(Values values, int positionsOrd) {
        this.positionsOrd = positionsOrd;
        this.values = values;
    }

    /**
     * The target size of each loaded block. Upstream row-size estimation already budgets
     * the loaded columns into the input page, so ordinary pages stay whole and only pages
     * whose looked-up values blow up (e.g., multivalued aggregates) are split. The target bounds
     * each loaded column separately, so a page that loads N columns can reach the input page
     * plus about N times this size.
     * TODO target the size more intelligently
     */
    static final ByteSizeValue TARGET_BLOCK_SIZE = ByteSizeValue.ofBytes(Operator.TARGET_PAGE_SIZE);

    @Override
    protected ReleasableIterator<Page> receive(Page page) {
        IntBlock positions = page.getBlock(positionsOrd);
        BytesRefBlock dictionary = lookupDictionary(positions);
        if (dictionary != null) {
            return appendBlocks(page, ReleasableIterator.single(dictionary));
        }
        return appendBlocks(page, values.block.lookup(positions, TARGET_BLOCK_SIZE));
    }

    /*
     * A bytes column of the table, such as the labels of the one side of a vector match, repeats one value on every row of a
     * series (one row per step). Its distinct values are found once, and each page loads ordinals into them, so later
     * functions of the column run per value rather than per row.
     */
    private int[] valueIds;
    private BytesRefVector distinctValues;
    private boolean noDictionary;

    private void dedupeTable() {
        BytesRefVector table = ((BytesRefBlock) values.block).asVector();
        int rows = table.getPositionCount();
        valueIds = new int[rows];
        BytesRef scratch = new BytesRef();
        try (
            org.elasticsearch.common.util.BytesRefHash hash = new org.elasticsearch.common.util.BytesRefHash(
                Math.max(16, rows / 4),
                org.elasticsearch.common.util.BigArrays.NON_RECYCLING_INSTANCE
            )
        ) {
            for (int r = 0; r < rows; r++) {
                long id = hash.add(table.getBytesRef(r, scratch));
                valueIds[r] = Math.toIntExact(id < 0 ? -1 - id : id);
            }
            try (BytesRefVector.Builder b = table.blockFactory().newBytesRefVectorBuilder(Math.toIntExact(hash.size()))) {
                for (int i = 0; i < hash.size(); i++) {
                    b.appendBytesRef(hash.get(i, scratch));
                }
                distinctValues = b.build();
            }
        }
    }

    private BytesRefBlock lookupDictionary(IntBlock positions) {
        if (noDictionary) {
            return null;
        }
        if (distinctValues == null) {
            if (values.block instanceof BytesRefBlock == false || ((BytesRefBlock) values.block).asVector() == null) {
                noDictionary = true;
                return null;
            }
            dedupeTable();
            if (OrdinalBytesRefBlock.isDense(valueIds.length, distinctValues.getPositionCount()) == false
                || OrdinalBytesRefBlock.hasLargeEntries(distinctValues) == false) {
                noDictionary = true;
                return null;
            }
        }
        IntVector rows = positions.asVector();
        if (rows == null) {
            return null;
        }
        int n = rows.getPositionCount();
        int[] renumbered = new int[distinctValues.getPositionCount()];
        int[] referenced = new int[Math.min(renumbered.length, n)];
        int distinct = 0;
        IntVector ords;
        try (IntVector.FixedBuilder builder = rows.blockFactory().newIntVectorFixedBuilder(n)) {
            for (int p = 0; p < n; p++) {
                int value = valueIds[rows.getInt(p)];
                int id = renumbered[value];
                if (id == 0) {
                    referenced[distinct] = value;
                    id = ++distinct;
                    renumbered[value] = id;
                }
                builder.appendInt(id - 1);
            }
            ords = builder.build();
        }
        if (OrdinalBytesRefBlock.isDense(n, distinct) == false) {
            ords.close();
            return null;
        }
        BytesRefVector dict = null;
        try {
            dict = distinctValues.filter(false, referenced, 0, distinct);
            var result = new OrdinalBytesRefVector(ords, dict).asBlock();
            ords = null;
            dict = null;
            return result;
        } finally {
            Releasables.closeExpectNoException(ords, dict);
        }
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(values.block, distinctValues, super::close);
    }

    @Override
    public String toString() {
        return "ColumnLoad[values=" + values + ", positions=" + positionsOrd + "]";
    }
}
