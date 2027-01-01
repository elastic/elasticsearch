/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.LeafExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.OptionalFilter;

import java.util.Objects;

/**
 * A value of one column of a join's subquery, in an {@link OptionalFilter} on the join's left side, which keeps a row if its condition
 * holds for the value of some row the subquery returns. Those are only known once the subquery has run, when the join replaces the
 * filter (see {@link InnerJoinKeyFilter}).
 * <p>
 * It doesn't reference the column, which the left side doesn't have: the column only finds the value in the subquery's result.
 */
public final class SubqueryValue extends LeafExpression {
    private final Attribute column;

    public SubqueryValue(Source source, Attribute column) {
        super(source);
        this.column = column;
    }

    public Attribute column() {
        return column;
    }

    @Override
    public Nullability nullable() {
        return Nullability.TRUE;
    }

    @Override
    public DataType dataType() {
        return column.dataType();
    }

    @Override
    protected NodeInfo<SubqueryValue> info() {
        return NodeInfo.create(this, SubqueryValue::new, column);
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
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append("SUBQUERY_VALUE(");
        column.nodeString(sb, format, mapper);
        sb.append(")");
    }

    @Override
    public String toString() {
        return "SUBQUERY_VALUE(" + column + ")";
    }

    @Override
    public int hashCode() {
        return Objects.hash(column);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        return column.equals(((SubqueryValue) obj).column);
    }
}
