/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;

/**
 * A {@code QSTR} over the children of an expanded nested field. A {@code QSTR} names the fields it searches in its query string,
 * which are not references of the expression, so a filter holding one could move below the expansion and search the parents. The
 * columns it searches are children of this expression instead, so the filter stays where it reads them, and the shards run it
 * over the child documents the rows were read from.
 */
public final class ChildQueryString extends QueryString {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "ChildQStr",
        ChildQueryString::readFrom
    );

    private final List<Expression> columns;

    public ChildQueryString(
        Source source,
        Expression queryString,
        Expression options,
        List<Expression> columns,
        QueryBuilder queryBuilder,
        Configuration configuration
    ) {
        super(source, queryString, options, children(queryString, options, columns), queryBuilder, configuration);
        this.columns = columns;
    }

    public static ChildQueryString of(QueryString queryString, List<Expression> columns) {
        return new ChildQueryString(
            queryString.source(),
            queryString.query(),
            queryString.options(),
            columns,
            queryString.queryBuilder(),
            queryString.configuration()
        );
    }

    private static List<Expression> children(Expression queryString, Expression options, List<Expression> columns) {
        List<Expression> children = new ArrayList<>();
        children.add(queryString);
        if (options != null) {
            children.add(options);
        }
        children.addAll(columns);
        return children;
    }

    private static ChildQueryString readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        Expression query = in.readNamedWriteable(Expression.class);
        QueryBuilder queryBuilder = in.readOptionalNamedWriteable(QueryBuilder.class);
        Expression options = in.readOptionalNamedWriteable(Expression.class);
        List<Expression> columns = in.readNamedWriteableCollectionAsList(Expression.class);
        return new ChildQueryString(source, query, options, columns, queryBuilder, ((PlanStreamInput) in).configuration());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(query());
        out.writeOptionalNamedWriteable(queryBuilder());
        out.writeOptionalNamedWriteable(options());
        out.writeNamedWriteableCollection(columns);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    /** The columns of the expansion that the query string searches. */
    public List<Expression> columns() {
        return columns;
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        int leading = options() == null ? 1 : 2;
        return new ChildQueryString(
            source(),
            newChildren.getFirst(),
            options() == null ? null : newChildren.get(1),
            List.copyOf(newChildren.subList(leading, newChildren.size())),
            queryBuilder(),
            configuration()
        );
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, ChildQueryString::new, query(), options(), columns, queryBuilder(), configuration());
    }

    @Override
    public Expression replaceQueryBuilder(QueryBuilder queryBuilder) {
        return new ChildQueryString(source(), query(), options(), columns, queryBuilder, configuration());
    }

    @Override
    public BiConsumer<LogicalPlan, Failures> postOptimizationPlanVerification() {
        BiConsumer<LogicalPlan, Failures> inherited = super.postOptimizationPlanVerification();
        return (plan, failures) -> {
            inherited.accept(plan, failures);
            columns.forEach(column -> verifyExpandedChildReachable(plan, column, failures));
        };
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && o instanceof ChildQueryString other && columns.equals(other.columns);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), columns);
    }
}
