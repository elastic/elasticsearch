/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Binds {@code NESTED_EXPAND} of an index's collection: one column per field of a nested object, named under the name the query
 * gives the collection. Analysis binds the command with it over an index's rows, and over the rows of each branch of a merge, see
 * {@link MergedNestedReads#expand}, whose bindings the optimizer reads where it moves the command into the branches.
 */
public final class BindNestedExpand {
    private BindNestedExpand() {}

    /**
     * The expansion of {@code collection}, a collection of the rows of {@code child} that the query calls {@code name}, see
     * {@link NestedRowChecks#collectionOfTheRows}.
     */
    public static NestedExpand bind(Source source, LogicalPlan child, String name, IndexNestedAttribute collection) {
        String path = collection.fieldPath();
        List<Attribute> expanded = new ArrayList<>();
        List<String> paths = new ArrayList<>();
        Map<String, FieldAttribute> runtimeParents = runtimeFieldsOfTheParent(child.output(), collection.field(), child);
        boolean copy = NestedRowChecks.isACopy(child, collection);
        for (Map.Entry<String, List<EsField>> entry : collection.childFields().entrySet()) {
            assert entry.getValue().size() == 1 : "a child of an index's collection is one field: " + entry;
            EsField field = entry.getValue().getFirst();
            // A collection inside the collection is not expanded
            if (field instanceof NestedEsField) {
                continue;
            }
            String relative = entry.getKey();
            // A key of a flattened child is there because the query names it, which may be a column other than this copy.
            // TODO: read the keys the query names through this copy once a name has a scope, see #171053
            if (copy && isUnderFlattenedField(collection.field(), relative)) {
                continue;
            }
            String childName = name + "." + relative;
            String parentName = childName.substring(0, childName.lastIndexOf('.'));
            FieldAttribute expandedChild = FieldAttribute.ofMappedField(source, parentName, childName, field, false);
            paths.add(relative);
            FieldAttribute parentField = runtimeParents.get(path + "." + relative);
            if (parentField == null) {
                expanded.add(expandedChild);
                continue;
            }
            // Some indices read the name from the parent and others from the children, so it is unsupported: the expansion
            // does not stop, and using the name is an error
            String message = "NESTED_EXPAND cannot read ["
                + childName
                + "]: it is a runtime field in some indices and a field of nested ["
                + path
                + "] in others";
            List<String> types = new TreeSet<>(List.of(parentField.dataType().typeName(), expandedChild.dataType().typeName())).stream()
                .toList();
            expanded.add(new UnsupportedAttribute(source, childName, new UnsupportedEsField(childName, types), message));
        }
        return new NestedExpand(source, child, null, path, expanded, paths);
    }

    /**
     * The columns of the runtime fields that some index names under {@code collection}, by name. A column of a LOOKUP JOIN
     * index is not one, as its documents are not the rows being read.
     */
    private static Map<String, FieldAttribute> runtimeFieldsOfTheParent(
        List<Attribute> output,
        NestedEsField collection,
        LogicalPlan input
    ) {
        Map<String, FieldAttribute> parents = new HashMap<>();
        for (Attribute attribute : output) {
            if (attribute instanceof FieldAttribute field
                && field.synthetic() == false
                && collection.parentRuntimeFields().contains(field.name())
                && NestedRowChecks.fromLookupIndex(input, field.id()) == false) {
                parents.putIfAbsent(field.name(), field);
            }
        }
        return parents;
    }

    /**
     * Whether the child {@code relative} of {@code collection} is under a child that is {@code flattened}, in any index, as a key
     * of it is.
     */
    private static boolean isUnderFlattenedField(NestedEsField collection, String relative) {
        for (int dot = relative.indexOf('.'); dot > 0; dot = relative.indexOf('.', dot + 1)) {
            EsField ancestor = collection.child(relative.substring(0, dot));
            if (ancestor != null
                && (ancestor.getDataType() == DataType.FLATTENED
                    || (ancestor instanceof TypeConflictedField conflict && conflict.types().contains(DataType.FLATTENED)))) {
                return true;
            }
        }
        return false;
    }
}
