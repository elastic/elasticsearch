/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.capabilities.PostOptimizationVerificationAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * {@code NESTED_EXPAND} of a dataset's list of structs, whose objects are the elements of a list in the parent row. It reads
 * that list's column.
 */
public final class DatasetNestedExpand extends AbstractNestedExpand implements PostOptimizationVerificationAware {
    private final DatasetNestedAttribute column;

    public DatasetNestedExpand(
        Source source,
        LogicalPlan child,
        DatasetNestedAttribute column,
        List<Attribute> expanded,
        List<String> paths
    ) {
        super(source, child, expanded, paths);
        this.column = column;
    }

    /** The list whose elements become the rows. */
    public DatasetNestedAttribute column() {
        return column;
    }

    @Override
    public DatasetNestedExpand with(List<Attribute> newExpanded, List<String> newPaths) {
        return new DatasetNestedExpand(source(), child(), column, newExpanded, newPaths);
    }

    @Override
    public DatasetNestedExpand replaceChild(LogicalPlan newChild) {
        return new DatasetNestedExpand(source(), newChild, column, expanded, paths);
    }

    @Override
    protected NodeInfo<DatasetNestedExpand> info() {
        return NodeInfo.create(this, DatasetNestedExpand::new, child(), column, expanded, paths);
    }

    @Override
    public boolean expressionsResolved() {
        return column.resolved();
    }

    @Override
    protected AttributeSet computeReferences() {
        return column.references();
    }

    /**
     * A {@link DataType#NESTED} list stays a column, as an index's nested parent does, so the expansion adds its child columns
     * beside it. Where a node does not know that type, the list is an unsupported column, which the child columns replace.
     */
    @Override
    protected boolean replaces(Attribute attribute) {
        return column.dataType() != DataType.NESTED && attribute.semanticEquals(column);
    }

    /** No operator reads the elements of a list yet. */
    @Override
    public void postOptimizationVerification(Failures failures) {
        failures.add(fail(this, "NESTED_EXPAND is not supported on a dataset yet: [{}]", sourceText()));
    }

    /** It is refused on the coordinator, before a plan is sent. */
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
        return super.equals(obj) && column.equals(((DatasetNestedExpand) obj).column);
    }
}
