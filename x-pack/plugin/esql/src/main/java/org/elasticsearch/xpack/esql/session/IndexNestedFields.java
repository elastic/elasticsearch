/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.session.IndexResolver.IndexFieldCapabilitiesWithSourceHash;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.core.type.DataType.NESTED;
import static org.elasticsearch.xpack.esql.session.IndexResolver.isNested;

/**
 * The part of field discovery that makes an index's nested parent a column of the nested type, which carries the fields of its
 * nested objects as its children. Field caps names every field by its dotted path, the parent and the fields under it alike, so the
 * parent has to be told apart from a nested object inside another, and the fields under it have to be named from it. The children
 * are then resolved as the fields of an index are. A dataset's schema is a tree already and needs none of this.
 */
final class IndexNestedFields {
    private IndexNestedFields() {}

    /**
     * Whether the field is a nested object that no other nested object holds, and so the parent column of a collection. A build that
     * does not know the nested type yet has no such column.
     * <p>
     * Field caps names a field by its dotted path and does not say what holds it, so the nested object that holds it is found among
     * its dotted prefixes, as {@link #pathFor} finds it. That is exact: where an object has subobjects, the dots of a name are
     * objects, and where it has none, a mapping is rejected if a field beside a nested object has a name under it.
     */
    static boolean isTopLevelNested(IndexFieldCapabilities fc, Map<String, IndexFieldCapabilities> fields) {
        if (isNested(fc) == false || NESTED.supportedVersion().supportedLocally() == false) {
            return false;
        }
        int dot = fc.name().lastIndexOf('.');
        return dot < 0 || pathFor(fc.name().substring(0, dot), fields) == null;
    }

    /**
     * Whether {@code field} is under a nested object, or is one, in this index. A runtime field is defined at the root of the mapping
     * whatever its name, so one named under a nested object is a field of the parent documents.
     */
    static boolean inNestedScope(IndexFieldCapabilities field, Map<String, IndexFieldCapabilities> fields) {
        return field.isRuntimeField() == false && pathFor(field.name(), fields) != null;
    }

    /** The nested object that is {@code name} or holds it in this index, or {@code null} when none does. */
    @Nullable
    static String pathFor(String name, Map<String, IndexFieldCapabilities> fields) {
        String candidate = name;
        while (true) {
            IndexFieldCapabilities field = fields.get(candidate);
            if (field != null && isNested(field)) {
                return candidate;
            }
            int dot = candidate.lastIndexOf('.');
            if (dot < 0) {
                return null;
            }
            candidate = candidate.substring(0, dot);
        }
    }

    /**
     * Drops the nested-object mappings of a name that another index maps under a nested object, one of {@code namesUnderNested}. It
     * is a child there, which no column is, so its nested mappings go and so does the name when nothing else maps it. A name that
     * another index maps as something else keeps them: the nested type is a type, and merges with the others as any type does.
     */
    static void dropNestedParentsOfNamesUnderNested(
        Map<String, IndexFieldCapabilitiesWithSourceHash> fieldsCaps,
        Set<String> namesUnderNested
    ) {
        for (String name : namesUnderNested) {
            IndexFieldCapabilitiesWithSourceHash caps = fieldsCaps.get(name);
            if (caps != null && caps.fieldCapabilities().removeIf(IndexResolver::isNested) && caps.fieldCapabilities().isEmpty()) {
                fieldsCaps.remove(name);
            }
        }
    }

    /**
     * For each nested object that no other one holds in some index, what each index that nests it maps under it, named from it: the
     * response an index whose mapping is that nested object's would give. The children of a collection are resolved from these as the
     * fields of an index are. A runtime field is no child, see {@link #inNestedScope}.
     * <p>
     * Indices with the same mapping hash have the same fields, so the fields of one mapping are split once. The work is linear in the
     * number of fields of the distinct mappings, however many nested objects they hold.
     */
    static Map<String, List<FieldCapabilitiesIndexResponse>> childResponses(List<FieldCapabilitiesIndexResponse> responses) {
        Map<String, Map<String, Map<String, IndexFieldCapabilities>>> byMapping = new HashMap<>();
        Map<String, List<FieldCapabilitiesIndexResponse>> children = new LinkedHashMap<>();
        for (FieldCapabilitiesIndexResponse response : responses) {
            String hash = response.getIndexMappingHash();
            Map<String, Map<String, IndexFieldCapabilities>> byCollection = hash == null
                ? childrenByCollection(response.get())
                : byMapping.computeIfAbsent(hash, k -> childrenByCollection(response.get()));
            byCollection.forEach(
                (path, fields) -> children.computeIfAbsent(path, k -> new ArrayList<>())
                    .add(
                        new FieldCapabilitiesIndexResponse(
                            response.getIndexName(),
                            hash,
                            fields,
                            response.canMatch(),
                            response.getIndexMode(),
                            response.getNumberOfShards(),
                            response.getCreatedVersion(),
                            response.getIndexSettingsVersion(),
                            response.getMappingVersion(),
                            response.getTimeSeriesStats()
                        )
                    )
            );
        }
        return children;
    }

    /** The fields of one mapping under each nested object that no other one holds, named from it. */
    private static Map<String, Map<String, IndexFieldCapabilities>> childrenByCollection(Map<String, IndexFieldCapabilities> fields) {
        Map<String, Map<String, IndexFieldCapabilities>> byCollection = new LinkedHashMap<>();
        for (IndexFieldCapabilities fc : fields.values()) {
            if (fc.isRuntimeField() || fc.isMetadatafield()) {
                continue;
            }
            String name = fc.name();
            for (int dot = name.indexOf('.'); dot > 0; dot = name.indexOf('.', dot + 1)) {
                IndexFieldCapabilities holder = fields.get(name.substring(0, dot));
                if (holder != null && isNested(holder)) {
                    String relative = name.substring(dot + 1);
                    byCollection.computeIfAbsent(name.substring(0, dot), k -> new HashMap<>()).put(relative, named(fc, relative));
                    break;
                }
            }
        }
        return byCollection;
    }

    private static IndexFieldCapabilities named(IndexFieldCapabilities fc, String name) {
        return new IndexFieldCapabilities(
            name,
            fc.type(),
            fc.isMetadatafield(),
            fc.isSearchable(),
            fc.isAggregatable(),
            fc.isInference(),
            fc.isDimension(),
            fc.metricType(),
            fc.isPassthrough(),
            fc.meta(),
            fc.indexAnalyzer(),
            fc.indexAnalyzerPositionIncrementGap(),
            fc.indexLocalAnalyzer(),
            fc.isStaticallySingleValued(),
            fc.isRuntimeField()
        );
    }
}
