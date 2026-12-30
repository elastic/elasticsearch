/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;

/**
 * Reads the nested objects of each parent from the value of its nested column, a {@link CollectionContainer} written by
 * {@link CollectionContainerCodec}, so a node without the parent's child documents can still read them. A field is read by its
 * name in the value: a field the value does not hold, and a field of the {@link DataType#UNSUPPORTED} type, read as nulls. A
 * parent whose value is null or holds no objects gives one row of nulls. Consecutive positions that share a value through an
 * {@link OrdinalBytesRefBlock} decode it once.
 */
final class ValueChildRows implements ChildRows {
    static final String BREAKER_LABEL = "nested_value_rows";

    private final DriverContext context;
    @Nullable
    private final BytesRefBlock values;
    @Nullable
    private final OrdinalBytesRefBlock ordinals;
    private final int parents;
    private final String path;
    private final List<String> names;
    private final List<DataType> types;
    private final int maxRows;
    private final BytesRef scratch = new BytesRef();

    private int[] positions = new int[0];
    private int[] objects = new int[0];
    private long reserved;

    private int parent;
    private int value;
    private int object;
    private boolean parentHasRows;

    @Nullable
    private CollectionContainer decoded;
    private int decodedKey = -1;
    private int[] fieldIndexes;
    private boolean closed;

    /** Reads {@code values}, the nested column of a page of parents, which stays the caller's to release. */
    ValueChildRows(DriverContext context, Block values, String path, List<String> names, List<DataType> types, int maxRows) {
        assert names.size() == types.size() : "a type for each of the fields " + names;
        if (maxRows < 1) {
            throw new IllegalArgumentException("maxRows must be positive but was [" + maxRows + "]");
        }
        this.context = context;
        this.values = values.areAllValuesNull() ? null : (BytesRefBlock) values;
        this.ordinals = this.values == null ? null : this.values.asOrdinals();
        this.parents = values.getPositionCount();
        this.path = path;
        this.names = names;
        this.types = types;
        this.maxRows = maxRows;
    }

    @Override
    public boolean hasNext() {
        return closed == false && parent < parents;
    }

    @Override
    public NestedChildren.Rows next() {
        context.checkForEarlyTermination();
        Block.Builder[] builders = new Block.Builder[types.size()];
        Block[] fields = new Block[types.size()];
        try {
            for (int f = 0; f < builders.length; f++) {
                builders[f] = PlannerUtils.toElementType(types.get(f))
                    .newBlockBuilder(Math.min(maxRows, NestedChildren.PAGE_SIZE), context.blockFactory());
            }
            int rows = 0;
            while (rows < maxRows && parent < parents) {
                if (value < valueCount(parent)) {
                    CollectionContainer container = decode(values.getFirstValueIndex(parent) + value);
                    int count = container.page().getPositionCount();
                    int take = Math.min(count - object, maxRows - rows);
                    ensureCapacity(rows + take);
                    copyFields(container, builders, object, take);
                    for (int i = 0; i < take; i++) {
                        positions[rows + i] = parent;
                        objects[rows + i] = object + i;
                    }
                    rows += take;
                    object += take;
                    parentHasRows |= take > 0;
                    if (object == count) {
                        value++;
                        object = 0;
                    }
                    continue;
                }
                if (parentHasRows == false) {
                    ensureCapacity(rows + 1);
                    for (Block.Builder builder : builders) {
                        builder.appendNull();
                    }
                    positions[rows] = parent;
                    objects[rows] = -1;
                    rows++;
                }
                nextParent();
            }
            if (parent < parents && parentHasRows && value == valueCount(parent)) {
                nextParent();
            }
            if (parent == parents) {
                releaseDecoded();
            }
            for (int f = 0; f < fields.length; f++) {
                fields[f] = builders[f].build();
            }
            NestedChildren.Rows result = new NestedChildren.Rows(positions, objects, 0, rows, fields, null);
            fields = null;
            return result;
        } finally {
            Releasables.closeExpectNoException(builders);
            if (fields != null) {
                Releasables.closeExpectNoException(fields);
            }
        }
    }

    private int valueCount(int position) {
        return values == null || values.isNull(position) ? 0 : values.getValueCount(position);
    }

    private void nextParent() {
        parent++;
        value = 0;
        object = 0;
        parentHasRows = false;
    }

    /** The objects of the value at {@code valueIndex}, decoded once for the consecutive positions that share it. */
    private CollectionContainer decode(int valueIndex) {
        int key = ordinals == null ? valueIndex : ordinals.getOrdinalsBlock().getInt(valueIndex);
        if (decoded != null && key == decodedKey) {
            return decoded;
        }
        releaseDecoded();
        try {
            decoded = CollectionContainerCodec.decode(context.blockFactory(), values.getBytesRef(valueIndex, scratch));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        decodedKey = key;
        fieldIndexes = fieldIndexes(decoded);
        return decoded;
    }

    /** The block of {@code container} each field reads, or -1 where it reads nulls. */
    private int[] fieldIndexes(CollectionContainer container) {
        int[] indexes = new int[names.size()];
        for (int f = 0; f < indexes.length; f++) {
            DataType type = types.get(f);
            int index = type == DataType.UNSUPPORTED ? -1 : container.names().indexOf(names.get(f));
            if (index >= 0 && container.types().get(index) != type && container.page().getBlock(index).areAllValuesNull() == false) {
                throw new IllegalArgumentException(
                    "NESTED_EXPAND reads ["
                        + path
                        + "."
                        + names.get(f)
                        + "] as ["
                        + type.typeName()
                        + "] but its value holds ["
                        + container.types().get(index).typeName()
                        + "]"
                );
            }
            indexes[f] = index;
        }
        return indexes;
    }

    private void copyFields(CollectionContainer container, Block.Builder[] builders, int from, int count) {
        for (int f = 0; f < builders.length; f++) {
            int index = fieldIndexes[f];
            if (index < 0) {
                for (int i = 0; i < count; i++) {
                    builders[f].appendNull();
                }
            } else {
                builders[f].copyFrom(container.page().getBlock(index), from, from + count);
            }
        }
    }

    private void ensureCapacity(int rows) {
        if (rows <= positions.length) {
            return;
        }
        int size = Math.min(maxRows, Math.max(rows, ArrayUtil.oversize(rows, Integer.BYTES)));
        long bytes = 2L * (size - positions.length) * Integer.BYTES;
        context.breaker().addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
        reserved += bytes;
        positions = Arrays.copyOf(positions, size);
        objects = Arrays.copyOf(objects, size);
    }

    private void releaseDecoded() {
        CollectionContainer container = decoded;
        decoded = null;
        decodedKey = -1;
        Releasables.closeExpectNoException(container);
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        releaseDecoded();
        context.breaker().addWithoutBreaking(-reserved);
        reserved = 0;
    }
}
