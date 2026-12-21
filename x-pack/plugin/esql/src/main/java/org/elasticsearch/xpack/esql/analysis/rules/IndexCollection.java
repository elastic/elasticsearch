/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A collection of an index, found from the column that names it. The column carries the fields of one nested object, see
 * {@link NestedAttribute}. The private nested schema of the index still says what only an index knows of a child: how the indices
 * disagree on its mapping, the runtime fields of the parent documents, and the collections inside the collection.
 *
 * @param path   the path of the collection in the index
 * @param parent the column of the collection as the index gives it
 * @param schema the private nested schema of the index, by name
 */
public record IndexCollection(String path, Attribute parent, Map<String, FieldAttribute> schema) {

    /**
     * The collection a column of {@code input} names, as the index that maps it describes it, or {@code null} when the column is no
     * collection or does not come from an index that {@code input} reads on its own rows. The column says which collection it is: the
     * path of its field in the index. A copy keeps the parent's field, so it is found by that field, and the parent by its id.
     * <p>
     * A column that a merge outputs is not followed into the branches, which read their own nested documents. Nor is a collection that
     * an expansion below already turned into rows of its nested documents.
     */
    @Nullable
    public static IndexCollection of(LogicalPlan input, Attribute column) {
        NestedAttribute<?> nested = NestedAttribute.of(column);
        String path = nested != null ? nested.fieldPath() : CollectionColumnBoundary.isMappedParent(column) ? column.name() : null;
        if (path == null) {
            return null;
        }
        EsField field = nested instanceof IndexNestedAttribute index ? index.field() : null;
        return find(input, column, field, path);
    }

    /**
     * The column of {@code output} called {@code name}, or {@code null}. A later column of the name replaces an earlier one, and the
     * private nested schema is no column.
     */
    @Nullable
    public static Attribute column(List<Attribute> output, String name) {
        Attribute column = null;
        for (Attribute attribute : output) {
            if (attribute.synthetic() == false && attribute.name().equals(name)) {
                column = attribute;
            }
        }
        return column;
    }

    @Nullable
    private static IndexCollection find(LogicalPlan plan, Attribute column, @Nullable EsField field, String path) {
        if (plan instanceof EsRelation relation) {
            for (Attribute attribute : relation.output()) {
                boolean parent = attribute.id().equals(column.id())
                    || (field != null && attribute instanceof FieldAttribute mapped && mapped.field() == field);
                if (parent) {
                    return new IndexCollection(path, attribute, schemaOf(relation));
                }
            }
            return null;
        }
        if (plan instanceof MergePlan || (plan instanceof NestedExpand expand && expand.bound() && path.equals(expand.path()))) {
            return null;
        }
        for (LogicalPlan child : IndependentSubqueryJoin.mainScopeChildren(plan)) {
            IndexCollection found = find(child, column, field, path);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    /**
     * The private nested schema of a collection that an index of {@code plan} maps under {@code name}, or {@code null}. It only tells
     * how a name that is no collection column here was mapped, to say why a nested command cannot read it.
     */
    @Nullable
    public static NestedScopeField mappedCollection(LogicalPlan plan, String name) {
        NestedScopeField[] found = new NestedScopeField[1];
        plan.forEachDown(EsRelation.class, relation -> {
            if (found[0] == null && schemaOf(relation).get(NestedScopeField.PREFIX + name) instanceof FieldAttribute attribute) {
                found[0] = (NestedScopeField) attribute.field();
            }
        });
        return found[0] != null && found[0].kind() == NestedScopeField.Kind.COLLECTION ? found[0] : null;
    }

    /** Whether {@code plan} reads an index that maps a nested collection. */
    public static boolean readsACollection(LogicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof EsRelation relation
                && schemaOf(relation).values()
                    .stream()
                    .anyMatch(field -> ((NestedScopeField) field.field()).kind() == NestedScopeField.Kind.COLLECTION)
        );
    }

    /** The private nested schema of the indices {@code relation} reads, by name. */
    static Map<String, FieldAttribute> schemaOf(EsRelation relation) {
        Map<String, FieldAttribute> schema = new HashMap<>();
        for (Attribute attribute : relation.output()) {
            if (attribute instanceof FieldAttribute field && field.field() instanceof NestedScopeField) {
                schema.put(field.name(), field);
            }
        }
        return schema;
    }

    /** The private schema of the collection itself, or {@code null} where the nodes do not know it. */
    @Nullable
    public NestedScopeField scope() {
        FieldAttribute collection = schema.get(NestedScopeField.PREFIX + path);
        return collection == null ? null : (NestedScopeField) collection.field();
    }

    /** The private schema attribute of the name {@code relative} below one nested object, or {@code null} if there is none. */
    @Nullable
    public FieldAttribute schemaOf(String relative) {
        return schema.get(NestedScopeField.PREFIX + path + "." + relative);
    }

    /** Whether the collection is one of a LOOKUP JOIN index, whose documents are not the rows of {@code input}. */
    public boolean fromLookupIndex(LogicalPlan input) {
        return NestedRowChecks.fromLookupIndex(input, parent.id());
    }
}
