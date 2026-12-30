/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.ValueNestedExpand;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Physical form of {@link NestedExpand}: appends one column per child field and repeats each parent once per object. With a
 * {@link #value} it is the form of {@link ValueNestedExpand}, which runs on the coordinator and is not serialized.
 */
public final class NestedExpandExec extends UnaryExec implements EstimatesRowSize {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "NestedExpandExec",
        NestedExpandExec::new
    );

    private final String path;
    private final List<Attribute> expanded;
    private final List<String> paths;
    @Nullable
    private final Integer estimatedRowSize;
    @Nullable
    private final Attribute value;

    public NestedExpandExec(
        Source source,
        PhysicalPlan child,
        String path,
        List<Attribute> expanded,
        List<String> paths,
        @Nullable Integer estimatedRowSize
    ) {
        this(source, child, path, expanded, paths, estimatedRowSize, null);
    }

    public NestedExpandExec(
        Source source,
        PhysicalPlan child,
        String path,
        List<Attribute> expanded,
        List<String> paths,
        @Nullable Integer estimatedRowSize,
        @Nullable Attribute value
    ) {
        super(source, child);
        this.path = path;
        this.expanded = List.copyOf(expanded);
        this.paths = List.copyOf(paths);
        this.estimatedRowSize = estimatedRowSize;
        this.value = value;
    }

    private NestedExpandExec(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(PhysicalPlan.class),
            in.readString(),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList(),
            null
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (value != null) {
            throw new IllegalStateException("NESTED_EXPAND of the value of [" + value.name() + "] runs on the coordinator");
        }
        NestedExpand.checkVersion(out);
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteable(child());
        out.writeString(path);
        out.writeNamedWriteableCollection(expanded);
        out.writeStringCollection(paths);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public String path() {
        return path;
    }

    public List<Attribute> expanded() {
        return expanded;
    }

    public List<String> paths() {
        return paths;
    }

    /**
     * The nested column whose value holds the objects of each row, or {@code null} when they are read from the child documents
     * through the parent's {@code _doc}.
     */
    @Nullable
    public Attribute value() {
        return value;
    }

    /**
     * Estimated size of a row of the pages this emits, including the columns operators after it add, or {@code null}
     * before {@link #estimateRowSize} has run.
     */
    @Nullable
    public Integer estimatedRowSize() {
        return estimatedRowSize;
    }

    /**
     * The pages this emits hold the columns it outputs plus those later operators load into them, such as parent fields
     * extracted after the expansion. The pages it reads hold only the columns loaded before it, so it consumes the state.
     */
    @Override
    public PhysicalPlan estimateRowSize(State state) {
        state.add(false, output());
        int size = Math.max(state.consumeAllFields(true), 1);
        return Objects.equals(estimatedRowSize, size) ? this : new NestedExpandExec(source(), child(), path, expanded, paths, size, value);
    }

    @Override
    protected AttributeSet computeReferences() {
        if (value != null) {
            return value.references();
        }
        // The operator reads child documents through the parent _doc, which is not one of its output columns.
        return NestedExpand.docAttributes(child().output());
    }

    @Override
    public List<Attribute> output() {
        return mergeOutputAttributes(expanded, child().output());
    }

    @Override
    protected NodeInfo<NestedExpandExec> info() {
        return NodeInfo.create(this, NestedExpandExec::new, child(), path, expanded, paths, estimatedRowSize, value);
    }

    @Override
    public NestedExpandExec replaceChild(PhysicalPlan newChild) {
        return new NestedExpandExec(source(), newChild, path, expanded, paths, estimatedRowSize, value);
    }

    @Override
    public int hashCode() {
        return Objects.hash(child(), path, expanded, paths, estimatedRowSize, value);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        NestedExpandExec other = (NestedExpandExec) obj;
        return child().equals(other.child())
            && path.equals(other.path)
            && expanded.equals(other.expanded)
            && paths.equals(other.paths)
            && Objects.equals(estimatedRowSize, other.estimatedRowSize)
            && Objects.equals(value, other.value);
    }
}
