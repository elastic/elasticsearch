/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class ShowExec extends LeafExec {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "ShowExec",
        ShowExec::new
    );

    private static final long LIST_SHALLOW_BYTES = RamUsageEstimator.shallowSizeOfInstance(ArrayList.class);
    private static final long BYTES_REF_SHALLOW_BYTES = RamUsageEstimator.shallowSizeOfInstance(BytesRef.class);

    private final List<Attribute> attributes;
    private final List<List<Object>> values;

    public ShowExec(Source source, List<Attribute> attributes, List<List<Object>> values) {
        super(source);
        this.attributes = attributes;
        this.values = values;
    }

    private ShowExec(StreamInput in) throws IOException {
        this(Source.readFrom((PlanStreamInput) in), in.readNamedWriteableCollectionAsList(Attribute.class), readValues(in));
    }

    /**
     * Reads what {@link StreamOutput#writeGenericValue} wrote for {@link #values}, a list of rows that are each a list of cells,
     * but unrolls the two list levels instead of calling {@link StreamInput#readGenericValue} on the whole value. A generic list
     * may declare any length, so a payload of millions of one-byte cells decodes into an object graph many times its wire size.
     * Unrolling charges what each list and cell takes beyond its wire bytes to the request breaker as it is read, so
     * an oversized payload trips the breaker partway through instead of exhausting the heap.
     */
    private static List<List<Object>> readValues(StreamInput in) throws IOException {
        byte valuesHeader = in.readByte();
        assert valuesHeader == StreamOutput.GENERIC_LIST_HEADER : valuesHeader;
        return in.readCollection(count -> newChargedList(in, count), (rowIn, rows) -> {
            byte rowHeader = rowIn.readByte();
            assert rowHeader == StreamOutput.GENERIC_LIST_HEADER : rowHeader;
            rows.add(rowIn.readCollection(count -> newChargedList(rowIn, count), (cellIn, cells) -> {
                Object cell = cellIn.readGenericValue();
                cellIn.chargeDecodedBytes(decodedBytesOverWire(cell), ChildMemoryCircuitBreaker.CATEGORY_PARSED_REQUEST);
                cells.add(cell);
            }));
        });
    }

    /**
     * Charges a list sized for exactly {@code count} items before creating it, so a list that declares a large count trips the
     * breaker before its backing array is allocated.
     */
    private static <T> List<T> newChargedList(StreamInput in, int count) {
        long arrayBytes = RamUsageEstimator.alignObjectSize(
            RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * count
        );
        in.chargeDecodedBytes(LIST_SHALLOW_BYTES + arrayBytes, ChildMemoryCircuitBreaker.CATEGORY_PARSED_REQUEST);
        return new ArrayList<>(count);
    }

    private static long decodedBytesOverWire(Object cell) {
        if (cell instanceof BytesRef bytesRef) {
            return BYTES_REF_SHALLOW_BYTES + RamUsageEstimator.sizeOf(bytesRef.bytes) - bytesRef.length;
        }
        return RamUsageEstimator.sizeOfObject(cell, 0);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteableCollection(output());
        out.writeGenericValue(values());
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<? extends PhysicalPlan> info() {
        return NodeInfo.create(this, ShowExec::new, attributes, values);
    }

    @Override
    public int hashCode() {
        return Objects.hash(attributes, values);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        return obj instanceof ShowExec other && Objects.equals(attributes, other.attributes) && Objects.equals(values, other.values);
    }

    @Override
    public List<Attribute> output() {
        return attributes;
    }

    public List<List<Object>> values() {
        return values;
    }
}
