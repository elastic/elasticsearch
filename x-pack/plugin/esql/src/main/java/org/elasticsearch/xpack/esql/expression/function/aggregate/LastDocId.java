/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.LastDocIdByLongGroupingAggregatorFunction;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.ToAggregator;

import java.util.List;

/**
 * Internal aggregation function that keeps, per group, the document {@code LAST(field, sort)} takes its values from,
 * so the fields can be read for that document after the aggregation. Planned on the data node by
 * {@code LateMaterializeLastValues}, so it is never serialized.
 */
public class LastDocId extends AggregateFunction implements ToAggregator {

    public LastDocId(Source source, Expression doc, Expression sort) {
        this(source, doc, sort, Literal.TRUE, NO_WINDOW);
    }

    public LastDocId(Source source, Expression doc, Expression sort, Expression filter, Expression window) {
        super(source, List.of(doc, sort), filter, window, List.of());
    }

    public Expression doc() {
        return fields().get(0);
    }

    public Expression sort() {
        return fields().get(1);
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("LastDocId must be used locally");
    }

    @Override
    protected NodeInfo<LastDocId> info() {
        return NodeInfo.create(this, LastDocId::new, doc(), sort(), filter(), window());
    }

    @Override
    public LastDocId replaceChildren(List<Expression> newChildren) {
        return new LastDocId(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2), newChildren.get(3));
    }

    @Override
    public DataType dataType() {
        return DataType.DOC_DATA_TYPE;
    }

    @Override
    protected TypeResolution resolveType() {
        return TypeResolution.TYPE_RESOLVED;
    }

    @Override
    public AggregatorFunctionSupplier supplier() {
        return new LastDocIdByLongGroupingAggregatorFunction.FunctionSupplier();
    }
}
