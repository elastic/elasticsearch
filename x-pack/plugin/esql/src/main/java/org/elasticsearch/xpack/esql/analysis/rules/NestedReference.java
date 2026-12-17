/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

/**
 * The parent of a nested object is a column of the rows it belongs to, of the nested type. {@code EVAL o = items} gives it another
 * name and a {@code RENAME} moves it, as for any column, and the copy carries the collection, see {@link IndexNestedAttribute}.
 * So the collection a column stands for is read from the column itself.
 */
public final class NestedReference {
    private NestedReference() {}

    /** Whether {@code plan} reads an index that maps a nested parent, the only place a collection column starts. */
    public static boolean readsACollection(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof EsRelation relation && relation.output().stream().anyMatch(a -> nestedPath(a) != null));
    }

    /**
     * The path of the nested object {@code attribute} is the column of: the mapped parent, or a copy of it. {@code null} for any other
     * column, also for a column of a merge, which a branch fills with its own collection.
     */
    @Nullable
    public static String collectionPath(Attribute attribute) {
        return attribute instanceof IndexNestedAttribute copy ? copy.sourcePath() : nestedPath(attribute);
    }

    /**
     * Whether the expression is the column of a nested collection: the mapped parent, as {@link #nestedPath} says, a copy of it, or a
     * column of a merge, which has the nested type too.
     */
    public static boolean isCollectionColumn(Expression expression) {
        return nestedPath(expression) != null
            || expression instanceof IndexNestedAttribute
            || (expression instanceof Attribute attribute && attribute.dataType() == DataType.NESTED);
    }

    /**
     * The path of the nested object a mapped column is the parent of, or {@code null} if it is no such column. Where a node does not
     * know the nested type yet, field discovery gives the parent as an unsupported field of the original type nested, which is the same
     * column for the commands that read the collection.
     */
    @Nullable
    public static String nestedPath(Expression expression) {
        if (expression instanceof UnsupportedAttribute unsupported) {
            return unsupported.field() instanceof UnsupportedEsField field && field.getOriginalTypes().contains(DataType.NESTED.esType())
                ? unsupported.name()
                : null;
        }
        return expression instanceof FieldAttribute field && field.dataType() == DataType.NESTED ? field.name() : null;
    }
}
