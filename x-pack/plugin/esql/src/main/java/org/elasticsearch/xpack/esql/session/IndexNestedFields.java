/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.session.IndexResolver.IndexFieldCapabilitiesWithSourceHash;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.core.type.DataType.NESTED;
import static org.elasticsearch.xpack.esql.session.IndexResolver.isNested;

/**
 * The part of field discovery that makes an index's nested parent a column of the nested type, which carries the fields of its
 * nested objects. Field caps names every field by its dotted path, the parent and the fields under it alike, so the parent has to be
 * told apart from a nested object inside another, and given the children that the private nested schema, see
 * {@link NestedScopeField}, holds. A dataset's schema is a tree already and needs none of this.
 */
final class IndexNestedFields {
    private IndexNestedFields() {}

    /**
     * Whether the field is a nested object that no other nested object holds, and so the parent column of a collection. A build that
     * does not know the nested type yet has no such column.
     * <p>
     * Field caps names a field by its dotted path and does not say what holds it, so the nested object that holds it is found among
     * its dotted prefixes, as {@link NestedScopeField#pathFor} finds it. That is exact: where an object has subobjects, the dots of a
     * name are objects, and where it has none, a mapping is rejected if a field beside a nested object has a name under it.
     */
    static boolean isTopLevelNested(IndexFieldCapabilities fc, Map<String, IndexFieldCapabilities> fields) {
        if (isNested(fc) == false || NESTED.supportedVersion().supportedLocally() == false) {
            return false;
        }
        int dot = fc.name().lastIndexOf('.');
        return dot < 0 || NestedScopeField.pathFor(fc.name().substring(0, dot), fields) == null;
    }

    /**
     * Drops the nested-object mappings of a name that another index maps differently, so that the name is not the parent column
     * there. A name that an index maps as a nested object and another maps as a field outside any nested object is that field: the
     * nested object is no value of it, as an index that does not map the name has none. A name that another index maps under a
     * nested object, one of {@code namesUnderNested}, is a child there, which no ordinary column is, so its nested mappings go and
     * so does the name when nothing else maps it.
     */
    static void dropNestedParentsOfNamesMappedOtherwise(
        Map<String, IndexFieldCapabilitiesWithSourceHash> fieldsCaps,
        Set<String> namesUnderNested
    ) {
        var entries = fieldsCaps.entrySet().iterator();
        while (entries.hasNext()) {
            var entry = entries.next();
            List<IndexFieldCapabilities> caps = entry.getValue().fieldCapabilities();
            if (caps.stream().anyMatch(IndexResolver::isNested) == false) {
                continue;
            }
            if (namesUnderNested.contains(entry.getKey())) {
                caps.removeIf(IndexResolver::isNested);
                if (caps.isEmpty()) {
                    entries.remove();
                }
            } else if (caps.stream().anyMatch(fc -> isNested(fc) == false)) {
                caps.removeIf(IndexResolver::isNested);
            }
        }
    }

    /**
     * Gives the column of each nested collection the children that field discovery found under it, see {@link NestedEsField}, so
     * that the column carries them wherever it is copied to. {@code scope} is the part of the private nested schema at the same level
     * as {@code fields}.
     */
    static void giveCollectionsTheirChildren(Map<String, EsField> fields, Map<String, EsField> scope) {
        for (Map.Entry<String, EsField> entry : fields.entrySet()) {
            EsField field = entry.getValue();
            EsField scoped = scope.get(entry.getKey());
            if (scoped == null) {
                continue;
            }
            if (field.getDataType() == NESTED) {
                if (scoped instanceof NestedScopeField collection && collection.kind() == NestedScopeField.Kind.COLLECTION) {
                    entry.setValue(NestedEsField.of(field, collection));
                }
            } else if (field.getProperties().isEmpty() == false) {
                giveCollectionsTheirChildren(field.getProperties(), scoped.getProperties());
            }
        }
    }
}
