/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.function.Supplier;

/**
 * Opens the {@link NestedExpansion}s of one source of children, one at a time, and keeps the buffers they share. Each driver needs
 * its own instance.
 */
final class NestedExpander implements Releasable {
    private final DriverContext context;
    private final String breakerLabel;
    private final ElementType[] types;
    /** Ints the cursor records for each child it takes. */
    private final int handleInts;
    @Nullable
    private Buffers buffers;
    private boolean expanding;

    /**
     * Expands into the child fields {@code types}, charging its buffers to the breaker as {@code breakerLabel}. The cursor records
     * {@code handleInts} ints for each child.
     */
    NestedExpander(DriverContext context, String breakerLabel, ElementType[] types, int handleInts) {
        this.context = context;
        this.breakerLabel = breakerLabel;
        this.types = types;
        this.handleInts = handleInts;
    }

    /**
     * Expands {@code parents} parents into at most {@code maxRows} rows per call, one row per child in parent order, and one row of
     * nulls for a parent without children. Only one expansion is open at a time, and its buffers are reused by the next one.
     * {@code open} gives the cursor, and may refuse to with an exception; it is asked only once the expansion is allowed to start
     * and before any buffer is allocated.
     */
    NestedExpansion expand(int parents, int maxRows, Supplier<NestedChildCursor> open) {
        if (maxRows < 1) {
            throw new IllegalArgumentException("maxRows must be positive but was [" + maxRows + "]");
        }
        if (expanding) {
            throw new IllegalStateException("the previous expansion is still open");
        }
        NestedChildCursor cursor = open.get();
        if (buffers == null) {
            buffers = new Buffers(context, breakerLabel, handleInts);
        }
        expanding = true;
        return new NestedExpansion(context, types, cursor, parents, maxRows, buffers, () -> expanding = false);
    }

    @Override
    public void close() {
        Releasables.close(buffers);
    }

    /**
     * The arrays a {@link NestedExpansion} fills, which grow with the rows it takes and stay reserved on the breaker until the
     * expander is closed: the parent and the child of each row, and the ints the cursor records for each child.
     */
    static final class Buffers implements Releasable {
        private final DriverContext context;
        private final String breakerLabel;
        private final int arrays;

        private long reserved;
        /** Parent position of each row of the batch. */
        int[] rowParents = new int[0];
        /** Number in the batch of the child each row holds, or -1 for the row of a parent without children. */
        int[] rowChildren = new int[0];
        /** The ints the cursor records for each child, one array per int. */
        final int[][] handles;

        Buffers(DriverContext context, String breakerLabel, int handleInts) {
            this.context = context;
            this.breakerLabel = breakerLabel;
            this.arrays = 2 + handleInts;
            this.handles = new int[handleInts][];
            Arrays.fill(handles, new int[0]);
        }

        int capacity() {
            return rowParents.length;
        }

        void grow(int rows) {
            long replacement = (long) arrays * rows * Integer.BYTES;
            long replaced = (long) arrays * capacity() * Integer.BYTES;
            context.breaker().addEstimateBytesAndMaybeBreak(replacement, breakerLabel);
            boolean grown = false;
            try {
                int[] grownParents = Arrays.copyOf(rowParents, rows);
                int[] grownChildren = Arrays.copyOf(rowChildren, rows);
                int[][] grownHandles = new int[handles.length][];
                for (int h = 0; h < handles.length; h++) {
                    grownHandles[h] = Arrays.copyOf(handles[h], rows);
                }
                rowParents = grownParents;
                rowChildren = grownChildren;
                System.arraycopy(grownHandles, 0, handles, 0, handles.length);
                grown = true;
            } finally {
                if (grown) {
                    context.breaker().addWithoutBreaking(-replaced);
                    reserved += replacement - replaced;
                } else {
                    context.breaker().addWithoutBreaking(-replacement);
                }
            }
        }

        @Override
        public void close() {
            context.breaker().addWithoutBreaking(-reserved);
            reserved = 0;
        }
    }
}
