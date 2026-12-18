/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetFieldSerialization;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * A {@link NestedAny} over the elements of a dataset's list column, lowered to one boolean per row. Unlike an index's
 * {@link NestedPredicate}, it carries the list of the dataset's own schema, pruned to the element fields the body reads, so
 * that the source can be asked for those fields without resolving the schema again where the predicate is run.
 */
public final class DatasetNestedPredicate extends AbstractNestedPredicate {
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_any_dataset");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "DatasetNestedPredicate",
        DatasetNestedPredicate::new
    );

    /**
     * The field of the dataset's schema for the list at {@link #path()}, holding only the element fields of
     * {@link #relativePaths()}. It keeps the name it has in its own parent, which for a list below an element is the last
     * name of the path rather than the whole of it.
     */
    private final DatasetField list;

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
        if (list.kind() != DatasetField.Kind.LIST || list.element() == null) {
            throw new IllegalArgumentException("NESTED_ANY over a dataset requires a list of elements, not [" + list.typeName() + "]");
        }
        if (path.equals(list.name()) == false && path.endsWith("." + list.name()) == false) {
            throw new IllegalArgumentException("list [" + list.name() + "] is not the field at [" + path + "]");
        }
        this.list = list;
    }

    private DatasetNestedPredicate(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readString(),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList(),
            DatasetFieldSerialization.readDatasetField(in),
            ((PlanStreamInput) in).configuration()
        );
    }

    public static void checkVersion(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(VERSION) == false) {
            throw new IOException("NESTED_ANY over a dataset requires dataset nested predicate transport support");
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        checkVersion(out);
        source().writeTo(out);
        out.writeString(path());
        out.writeNamedWriteable(body());
        out.writeNamedWriteableCollection(inputs());
        out.writeStringCollection(relativePaths());
        DatasetFieldSerialization.writeDatasetField(out, list);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public DatasetField list() {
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
