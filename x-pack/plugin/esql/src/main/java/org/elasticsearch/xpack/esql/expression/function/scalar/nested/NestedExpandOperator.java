/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingToIteratorOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

/**
 * Emits one row per object of a nested field. Parent blocks are repeated once per object; one block per child field is
 * appended. A parent without objects keeps one row with null child values. An input page is given back as pages of at most
 * {@code pageSize} rows, so a parent with many objects does not need all of them in one page. {@link Factory} reads the objects
 * from the child documents of each parent, and {@link ValueFactory} from the value of its nested column.
 */
public final class NestedExpandOperator extends AbstractPageMappingToIteratorOperator {
    public record Factory(int docChannel, NestedChildren.Factory children, String path, int pageSize, boolean appendChildDocs)
        implements
            Operator.OperatorFactory {
        public Factory {
            checkPageSize(pageSize);
        }

        @Override
        public Operator get(DriverContext context) {
            NestedChildren reader = children.get(context);
            return new NestedExpandOperator(context.blockFactory(), describe(), reader, page -> {
                DocVector docs = ((DocBlock) page.getBlock(docChannel)).asVector();
                return reader.expand(docs, pageSize, appendChildDocs);
            }, -1);
        }

        @Override
        public String describe() {
            return "NestedExpandOperator[path=" + path + "]";
        }
    }

    /**
     * Reads the child fields {@code names} of {@code types} from the value of the nested column at {@code valueChannel}. Each row
     * keeps its parent's value, held once per output page however many objects it holds.
     */
    public record ValueFactory(int valueChannel, List<String> names, List<DataType> types, String path, int pageSize)
        implements
            Operator.OperatorFactory {
        public ValueFactory {
            checkPageSize(pageSize);
            names = List.copyOf(names);
            types = List.copyOf(types);
        }

        @Override
        public Operator get(DriverContext context) {
            return new NestedExpandOperator(
                context.blockFactory(),
                describe(),
                null,
                page -> new ValueChildRows(context, page.getBlock(valueChannel), path, names, types, pageSize),
                valueChannel
            );
        }

        @Override
        public String describe() {
            return "NestedExpandOperator[path=" + path + ", from=value]";
        }
    }

    private static void checkPageSize(int pageSize) {
        if (pageSize < 1) {
            throw new IllegalArgumentException("pageSize must be positive but was [" + pageSize + "]");
        }
    }

    /** The rows of the parents of a page with their objects. */
    private interface Reader {
        ChildRows expand(Page page);
    }

    private final BlockFactory blockFactory;
    private final String description;
    @Nullable
    private final NestedChildren children;
    private final Reader reader;
    /** The channel of the nested column the objects are read from, or -1 when they are read from the child documents. */
    private final int valueChannel;

    private NestedExpandOperator(
        BlockFactory blockFactory,
        String description,
        @Nullable NestedChildren children,
        Reader reader,
        int valueChannel
    ) {
        this.blockFactory = blockFactory;
        this.description = description;
        this.children = children;
        this.reader = reader;
        this.valueChannel = valueChannel;
    }

    @Override
    protected ReleasableIterator<Page> receive(Page page) {
        return new Expanded(page, reader.expand(page));
    }

    /** Pages of the rows of {@code page} with its objects. Owns {@code page} until the last rows are given or it is closed. */
    private final class Expanded implements ReleasableIterator<Page> {
        @Nullable
        private Page page;
        @Nullable
        private ChildRows rows;

        private Expanded(Page page, ChildRows rows) {
            this.page = page;
            this.rows = rows;
        }

        @Override
        public boolean hasNext() {
            return rows != null && rows.hasNext();
        }

        @Override
        public Page next() {
            NestedChildren.Rows next = rows.next();
            Page parents = null;
            Page result = null;
            try {
                parents = parents(next);
                result = parents.appendBlocks(next.fields());
                parents = null;
                if (next.childDocs() != null) {
                    result = result.appendBlock(next.childDocs());
                }
            } finally {
                if (result == null) {
                    Releasables.closeExpectNoException(next.fields());
                    Releasables.closeExpectNoException(next.childDocs());
                    if (parents != null) {
                        parents.releaseBlocks();
                    }
                }
            }
            if (rows.hasNext() == false) {
                close();
            }
            return result;
        }

        /** The parent columns of each row; the nested column the objects are read from holds each value once. */
        private Page parents(NestedChildren.Rows next) {
            if (valueChannel < 0) {
                return page.filter(true, next.positions(), next.offset(), next.count());
            }
            Block[] blocks = new Block[page.getBlockCount()];
            boolean built = false;
            try {
                for (int b = 0; b < blocks.length; b++) {
                    blocks[b] = b == valueChannel
                        ? valuesOfTheRows(page.getBlock(b), next.positions(), next.offset(), next.count())
                        : page.getBlock(b).filter(true, next.positions(), next.offset(), next.count());
                }
                Page parents = new Page(next.count(), blocks);
                built = true;
                return parents;
            } finally {
                if (built == false) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
        }

        @Override
        public void close() {
            if (rows != null) {
                Page input = page;
                ChildRows open = rows;
                page = null;
                rows = null;
                Releasables.closeExpectNoException(input::releaseBlocks, open);
            }
        }
    }

    /**
     * The values of the parents at {@code positions}, which are in order: each parent's value is copied once into a dictionary that
     * its rows point to, so a parent with many objects does not copy its value for each of them.
     */
    private Block valuesOfTheRows(Block values, int[] positions, int offset, int count) {
        if (values.areAllValuesNull()) {
            return blockFactory.newConstantNullBlock(count);
        }
        BytesRefBlock bytes = (BytesRefBlock) values;
        BytesRefVector dictionary = null;
        IntBlock ordinals = null;
        try {
            int entries = 0;
            try (
                BytesRefVector.Builder dictionaryBuilder = blockFactory.newBytesRefVectorBuilder(count);
                IntBlock.Builder ordinalsBuilder = blockFactory.newIntBlockBuilder(count)
            ) {
                BytesRef scratch = new BytesRef();
                int lastParent = -1;
                int first = -1;
                for (int i = offset; i < offset + count; i++) {
                    int parent = positions[i];
                    if (bytes.isNull(parent)) {
                        ordinalsBuilder.appendNull();
                        continue;
                    }
                    int valueCount = bytes.getValueCount(parent);
                    if (parent != lastParent) {
                        first = entries;
                        for (int v = 0; v < valueCount; v++) {
                            dictionaryBuilder.appendBytesRef(bytes.getBytesRef(bytes.getFirstValueIndex(parent) + v, scratch));
                        }
                        entries += valueCount;
                        lastParent = parent;
                    }
                    if (valueCount == 1) {
                        ordinalsBuilder.appendInt(first);
                        continue;
                    }
                    ordinalsBuilder.beginPositionEntry();
                    for (int v = 0; v < valueCount; v++) {
                        ordinalsBuilder.appendInt(first + v);
                    }
                    ordinalsBuilder.endPositionEntry();
                }
                dictionary = dictionaryBuilder.build();
                ordinals = ordinalsBuilder.build();
            }
            if (entries == 0) {
                return blockFactory.newConstantNullBlock(count);
            }
            Block shared = new OrdinalBytesRefBlock(ordinals, dictionary);
            ordinals = null;
            dictionary = null;
            return shared;
        } finally {
            Releasables.closeExpectNoException(ordinals, dictionary);
        }
    }

    @Override
    public String toString() {
        return description;
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(children, super::close);
    }
}
