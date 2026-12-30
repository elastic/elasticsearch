/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.util.List;
import java.util.Objects;

/**
 * {@code NESTED_EXPAND} that reads the objects of each row from the value of its nested {@link #column}, which the data node packs
 * from the row's child documents. It follows a command that runs on the coordinator, which has no child documents, see
 * {@code ReadNestedObjectsFromValues}, so it is not serialized.
 */
public final class ValueNestedExpand extends AbstractNestedExpand {
    private final Attribute column;

    public ValueNestedExpand(Source source, LogicalPlan child, Attribute column, List<Attribute> expanded, List<String> paths) {
        super(source, child, expanded, paths);
        this.column = column;
    }

    /** The nested column whose value holds the objects. */
    public Attribute column() {
        return column;
    }

    @Override
    public ValueNestedExpand with(List<Attribute> newExpanded, List<String> newPaths) {
        return new ValueNestedExpand(source(), child(), column, newExpanded, newPaths);
    }

    @Override
    public ValueNestedExpand replaceChild(LogicalPlan newChild) {
        return new ValueNestedExpand(source(), newChild, column, expanded, paths);
    }

    @Override
    protected NodeInfo<ValueNestedExpand> info() {
        return NodeInfo.create(this, ValueNestedExpand::new, child(), column, expanded, paths);
    }

    @Override
    public boolean expressionsResolved() {
        return column.resolved();
    }

    @Override
    protected AttributeSet computeReferences() {
        return column.references();
    }

    /** The nested column stays beside the expanded children, holding each row's value. */
    @Override
    protected boolean replaces(Attribute attribute) {
        return false;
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
    public int hashCode() {
        return Objects.hash(super.hashCode(), column);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        return column.equals(((ValueNestedExpand) obj).column);
    }
}
