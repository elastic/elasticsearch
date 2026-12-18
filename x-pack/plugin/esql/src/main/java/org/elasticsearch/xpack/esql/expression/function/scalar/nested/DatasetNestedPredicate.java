/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ListDatasetField;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.List;
import java.util.Objects;

/**
 * A {@link NestedAny} over the elements of a dataset's list column, lowered to one boolean per row. Unlike an index's
 * {@link NestedPredicate}, it carries the list of the dataset's own schema, pruned to the element fields the body reads, so
 * that the source can be asked for those fields without resolving the schema again where the predicate is run.
 * <p>
 * It has no wire form yet: analysis refuses a dataset {@code NESTED_ANY}, so it never leaves the coordinator. The wire form
 * of a {@link DatasetField} is added once its shape is settled, for this and {@link DatasetNestedExpand} together.
 */
public final class DatasetNestedPredicate extends AbstractNestedPredicate {
    private final ListDatasetField list;

    public DatasetNestedPredicate(
        Source source,
        String path,
        Expression body,
        List<Attribute> inputs,
        List<String> relativePaths,
        DatasetField list,
        Configuration configuration
    ) {
        super(source, path, body, inputs, relativePaths, configuration);
        if (list instanceof ListDatasetField == false) {
            throw new IllegalArgumentException("NESTED_ANY over a dataset requires a list of elements, not [" + list.typeName() + "]");
        }
        ListDatasetField elements = (ListDatasetField) list;
        if (path.equals(list.name()) == false && path.endsWith("." + list.name()) == false) {
            throw new IllegalArgumentException("list [" + list.name() + "] is not the field at [" + path + "]");
        }
        this.list = elements;
    }

    /** It is refused at analysis, before a plan is sent, as {@link DatasetNestedExpand} is. */
    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    /**
     * The field of the dataset's schema for the list at {@link #path()}, holding only the element fields of
     * {@link #relativePaths()}.
     * <p>
     * It describes the list; it does not say which list it is. {@link #path()} does that. The field keeps the name it has
     * in its own parent, so for {@code items.shipments} the path is {@code items.shipments} and {@link DatasetField#name()}
     * is {@code shipments}. The two are equal only for a top-level list.
     */
    public ListDatasetField list() {
        return list;
    }

    @Override
    protected NodeInfo<DatasetNestedPredicate> info() {
        return NodeInfo.create(this, DatasetNestedPredicate::new, path(), body(), inputs(), relativePaths(), list, configuration());
    }

    @Override
    public DatasetNestedPredicate replaceChildren(List<Expression> newChildren) {
        return new DatasetNestedPredicate(source(), path(), newChildren.getFirst(), inputs(), relativePaths(), list, configuration());
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && list.equals(((DatasetNestedPredicate) obj).list);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), list);
    }

    /** A dataset's elements are values of the row, not child documents, so nothing here reads them yet. */
    @Override
    public ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator) {
        throw new UnsupportedOperationException(
            "NESTED_ANY over the dataset list [" + path() + "] cannot be evaluated: a dataset has no child documents to read"
        );
    }
}
