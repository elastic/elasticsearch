/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Physical form of {@link DatasetNestedExpand}. No operator runs it: the last rule of the local physical optimizer moves it
 * into the dataset's scan, which then reads one row per element. Until then the scan below it reads file rows, so the rules
 * that assume file rows act on that scan as on any other. It is made on the node that reads the dataset and never sent.
 */
public final class DatasetNestedExpandExec extends UnaryExec {
    private final Attribute column;
    private final DatasetField field;
    private final List<Attribute> expanded;
    private final List<String> paths;

    public DatasetNestedExpandExec(
        Source source,
        PhysicalPlan child,
        Attribute column,
        DatasetField field,
        List<Attribute> expanded,
        List<String> paths
    ) {
        super(source, child);
        this.column = column;
        this.field = field;
        this.expanded = List.copyOf(expanded);
        this.paths = List.copyOf(paths);
    }

    /** The column to expand, as the child outputs it. */
    public Attribute column() {
        return column;
    }

    /** The column to expand as the dataset describes it, under its name in the dataset. */
    public DatasetField field() {
        return field;
    }

    /** One column per element field, named by its full path. */
    public List<Attribute> expanded() {
        return expanded;
    }

    /** Each element field's path relative to the element. */
    public List<String> paths() {
        return paths;
    }

    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    protected AttributeSet computeReferences() {
        return column.references();
    }

    @Override
    public List<Attribute> output() {
        List<Attribute> kept = new ArrayList<>();
        for (Attribute attribute : child().output()) {
            if (attribute.semanticEquals(column) == false) {
                kept.add(attribute);
            }
        }
        return mergeOutputAttributes(expanded, kept);
    }

    @Override
    protected NodeInfo<DatasetNestedExpandExec> info() {
        return NodeInfo.create(this, DatasetNestedExpandExec::new, child(), column, field, expanded, paths);
    }

    @Override
    public DatasetNestedExpandExec replaceChild(PhysicalPlan newChild) {
        return new DatasetNestedExpandExec(source(), newChild, column, field, expanded, paths);
    }

    @Override
    public int hashCode() {
        return Objects.hash(child(), column, field, expanded, paths);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        DatasetNestedExpandExec other = (DatasetNestedExpandExec) obj;
        return child().equals(other.child())
            && column.equals(other.column)
            && field.equals(other.field)
            && expanded.equals(other.expanded)
            && paths.equals(other.paths);
    }
}
