/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlConfigurationFunction;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.List;
import java.util.Objects;

/**
 * A {@link NestedAny} lowered to one boolean per row, whatever holds the elements the body reads. What the sources share is
 * the path of the collection, the body, the fields of one element the body reads and where each of them sits below the
 * element. Where those fields come from, and so how the predicate is evaluated, is left to {@link NestedPredicate} for an
 * index and to {@link DatasetNestedPredicate} for a dataset.
 */
public abstract class AbstractNestedPredicate extends EsqlConfigurationFunction {
    private final String path;
    /** Fields of one element that {@link #body} reads, in the order the source loads them. */
    private final List<Attribute> inputs;
    private final List<String> relativePaths;

    protected AbstractNestedPredicate(
        Source source,
        String path,
        Expression body,
        List<Attribute> inputs,
        List<String> relativePaths,
        Configuration configuration
    ) {
        this(source, path, List.of(body), inputs, relativePaths, configuration);
    }

    /** @param children the body first, then any column of the row that a source reads the elements from */
    protected AbstractNestedPredicate(
        Source source,
        String path,
        List<Expression> children,
        List<Attribute> inputs,
        List<String> relativePaths,
        Configuration configuration
    ) {
        super(source, children, configuration);
        this.path = path;
        this.inputs = List.copyOf(inputs);
        this.relativePaths = List.copyOf(relativePaths);
    }

    /** Whether any expression of this node, not of its children, is a nested predicate of either form. */
    public static boolean usedBy(QueryPlan<?> plan) {
        return usedBy(plan, AbstractNestedPredicate.class);
    }

    /** As above, for the one form {@code type}, which a rule that only an index or only a dataset has asks for. */
    public static boolean usedBy(QueryPlan<?> plan, Class<? extends AbstractNestedPredicate> type) {
        boolean[] found = { false };
        plan.forEachExpression(type, predicate -> found[0] = true);
        return found[0];
    }

    public String path() {
        return path;
    }

    /** The predicate over one element, which is this node's first child. */
    public Expression body() {
        return children().getFirst();
    }

    public List<Attribute> inputs() {
        return inputs;
    }

    public List<String> relativePaths() {
        return relativePaths;
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    /**
     * Never {@code null} only for a body that gives every element exactly one non-{@code null} boolean: {@code IS NULL},
     * {@code IS NOT NULL}, a boolean literal, a full-text function, which Lucene answers for each child document, or the
     * negation of one of them. A body that is never {@code null} can still give an element several values, as a boolean list
     * or {@code COALESCE} over a multivalued field does, and the reduction makes that element unknown.
     */
    @Override
    public Nullability nullable() {
        return oneValuePerChild(body()) ? Nullability.FALSE : Nullability.TRUE;
    }

    private static boolean oneValuePerChild(Expression body) {
        return body instanceof IsNull
            || body instanceof IsNotNull
            || (body instanceof Literal literal && literal.value() instanceof Boolean)
            || body instanceof FullTextFunction
            || (body instanceof Not not && oneValuePerChild(not.field()));
    }

    @Override
    public boolean foldable() {
        return false;
    }

    @Override
    protected TypeResolution resolveType() {
        return TypeResolution.TYPE_RESOLVED;
    }

    /** The inputs are loaded from the elements by the source, so they are not columns of the row the predicate answers for. */
    @Override
    public AttributeSet references() {
        return body().references().subtract(AttributeSet.of(inputs));
    }

    /** The children, the body first, are compared by {@link org.elasticsearch.xpack.esql.core.expression.function.Function}. */
    @Override
    public boolean equals(Object obj) {
        return super.equals(obj)
            && obj instanceof AbstractNestedPredicate other
            && path.equals(other.path)
            && inputs.equals(other.inputs)
            && relativePaths.equals(other.relativePaths);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), path, inputs, relativePaths);
    }
}
