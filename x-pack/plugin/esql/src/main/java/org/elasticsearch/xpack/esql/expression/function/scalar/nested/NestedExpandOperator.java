/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingToIteratorOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;

/**
 * Emits one row per object of a mapped nested field. Parent blocks are repeated once per object; one block per child
 * field is appended. A parent without objects keeps one row with null child values. An input page is given back as pages
 * of at most {@code pageSize} rows, so a parent with many objects does not need all of them in one page.
 */
public final class NestedExpandOperator extends AbstractPageMappingToIteratorOperator {
    public record Factory(int docChannel, NestedChildren.Factory children, String path, int pageSize) implements Operator.OperatorFactory {
        public Factory {
            if (pageSize < 1) {
                throw new IllegalArgumentException("pageSize must be positive but was [" + pageSize + "]");
            }
        }

        @Override
        public Operator get(DriverContext context) {
            return new NestedExpandOperator(describe(), children.get(context).at(docChannel), pageSize);
        }

        @Override
        public String describe() {
            return "NestedExpandOperator[path=" + path + "]";
        }
    }

    /**
     * Expands the elements a dataset reader packed into the column at {@code collectionChannel}, named {@code path}
     * ({@link NestedElements}). Requested field {@code i} is packed field {@code fieldSlots[i]}, of element type {@code types[i]}.
     * The column stays in the output, all null. An all-null column reads as rows with no elements, so the plan must not read the
     * column again after this operator: a second expand of it would give one null row per parent, not an error.
     */
    public record DatasetFactory(int collectionChannel, String path, int[] fieldSlots, ElementType[] types, int pageSize)
        implements
            Operator.OperatorFactory {
        public DatasetFactory {
            if (pageSize < 1) {
                throw new IllegalArgumentException("pageSize must be positive but was [" + pageSize + "]");
            }
            DatasetNestedChildren.checkFields(path, fieldSlots, types);
        }

        @Override
        public Operator get(DriverContext context) {
            return new NestedExpandOperator(
                describe(),
                new DatasetNestedChildren(context, collectionChannel, path, fieldSlots, types),
                pageSize
            );
        }

        @Override
        public String describe() {
            return "NestedExpandOperator[path=" + path + "]";
        }
    }

    private final String description;
    private final NestedChildSource source;
    private final int pageSize;

    NestedExpandOperator(String description, NestedChildSource source, int pageSize) {
        this.description = description;
        this.source = source;
        this.pageSize = pageSize;
    }

    @Override
    protected ReleasableIterator<Page> receive(Page page) {
        NestedExpansion expansion = source.expand(page, pageSize);
        Page repeated = null;
        try {
            repeated = source.repeated(page);
        } finally {
            if (repeated == null) {
                // The source did not take the page, which the caller releases when this throws; the expansion is ours to close,
                // or every later page would find it still open.
                expansion.close();
            }
        }
        return new Expanded(repeated, expansion);
    }

    /** Pages of the rows of {@code page} with its objects. Owns {@code page} until the last rows are given or it is closed. */
    private static final class Expanded implements ReleasableIterator<Page> {
        @Nullable
        private Page page;
        @Nullable
        private NestedExpansion expansion;

        private Expanded(Page page, NestedExpansion expansion) {
            this.page = page;
            this.expansion = expansion;
        }

        @Override
        public boolean hasNext() {
            return expansion != null && expansion.hasNext();
        }

        @Override
        public Page next() {
            NestedExpansion.Rows rows = expansion.next();
            Page parents = null;
            Page result = null;
            try {
                parents = page.filter(true, rows.positions(), rows.offset(), rows.count());
                result = parents.appendBlocks(rows.fields());
                parents = null;
            } finally {
                if (result == null) {
                    Releasables.closeExpectNoException(rows.fields());
                    if (parents != null) {
                        parents.releaseBlocks();
                    }
                }
            }
            if (expansion.hasNext() == false) {
                close();
            }
            return result;
        }

        @Override
        public void close() {
            if (expansion != null) {
                Page input = page;
                NestedExpansion open = expansion;
                page = null;
                expansion = null;
                Releasables.closeExpectNoException(input::releaseBlocks, open);
            }
        }
    }

    @Override
    public String toString() {
        return description;
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(source, super::close);
    }
}
