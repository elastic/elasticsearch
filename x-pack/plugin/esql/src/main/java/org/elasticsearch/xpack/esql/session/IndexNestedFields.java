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
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedRoleField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.session.IndexResolver.IndexFieldCapabilitiesWithSourceHash;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.core.type.DataType.NESTED;
import static org.elasticsearch.xpack.esql.session.IndexResolver.flattenedRoot;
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

    /** The fields of one distinct mapping, and the indices that have it. */
    record Mapping(Map<String, IndexFieldCapabilities> fields, List<String> indices) {}

    /** The distinct mappings of {@code responses}: indices with the same mapping hash have the same fields. */
    static List<Mapping> distinctMappings(List<FieldCapabilitiesIndexResponse> responses) {
        Map<String, Mapping> byHash = new LinkedHashMap<>();
        List<Mapping> mappings = new ArrayList<>();
        for (FieldCapabilitiesIndexResponse response : responses) {
            String hash = response.getIndexMappingHash();
            Mapping mapping = hash == null ? null : byHash.get(hash);
            if (mapping == null) {
                mapping = new Mapping(response.get(), new ArrayList<>());
                mappings.add(mapping);
                if (hash != null) {
                    byHash.put(hash, mapping);
                }
            }
            mapping.indices().add(response.getIndexName());
        }
        return mappings;
    }

    /**
     * Makes each field of {@code children}, the fields of the nested objects of the collection at {@code path}, a role conflict
     * where the indices that map it disagree on the documents that own it: the nested objects of one collection in some indices, and
     * those of another collection or the top-level documents in others. Such a field holds one value per document of a different
     * kind in each index, so no command reads it as a field of the nested objects. The fields of the inner collections are marked
     * when their own collection is.
     */
    static void markOwnershipConflicts(String path, Map<String, EsField> children, List<Mapping> mappings) {
        for (Map.Entry<String, EsField> entry : children.entrySet()) {
            String name = path + "." + entry.getKey();
            EsField field = entry.getValue();
            if (field instanceof NestedEsField == false) {
                markOwnershipConflicts(name, field.getProperties(), mappings);
            }
            String conflict = ownershipConflict(name, mappings);
            if (conflict != null) {
                entry.setValue(new InvalidMappedRoleField(field.getName(), conflict, field.getProperties()));
            }
        }
    }

    /** How the indices disagree on the documents that own {@code name}, or {@code null} if they agree. */
    @Nullable
    private static String ownershipConflict(String name, List<Mapping> mappings) {
        Map<String, Set<String>> indicesByOwner = new TreeMap<>(Comparator.reverseOrder());
        for (Mapping mapping : mappings) {
            String owner = ownerOf(name, mapping.fields());
            if (owner != null) {
                indicesByOwner.computeIfAbsent(owner, k -> new TreeSet<>()).addAll(mapping.indices());
            }
        }
        if (indicesByOwner.size() < 2) {
            return null;
        }
        StringBuilder message = new StringBuilder("it is a field of ");
        boolean first = true;
        for (Map.Entry<String, Set<String>> entry : indicesByOwner.entrySet()) {
            if (first == false) {
                message.append(" and of ");
            }
            first = false;
            message.append(entry.getKey().isEmpty() ? "the top-level documents" : "nested [" + entry.getKey() + "]");
            message.append(" in ").append(sample(entry.getValue()));
        }
        return message.toString();
    }

    private static final int MAX_INDICES_TO_DISPLAY = 3;

    private static String sample(Set<String> indices) {
        if (indices.size() <= MAX_INDICES_TO_DISPLAY) {
            return indices.toString();
        }
        int others = indices.size() - MAX_INDICES_TO_DISPLAY;
        return indices.stream().limit(MAX_INDICES_TO_DISPLAY).toList()
            + " and ["
            + others
            + "] other "
            + (others == 1 ? "index" : "indices");
    }

    /**
     * The nested object whose documents hold {@code name} in this mapping, {@code ""} for the top-level documents, or {@code null}
     * where the mapping does not map it. A runtime field is a field of the top-level documents whatever its name, and a key of a
     * flattened field is held by the documents that hold the flattened field.
     */
    @Nullable
    private static String ownerOf(String name, Map<String, IndexFieldCapabilities> fields) {
        IndexFieldCapabilities field = fields.get(name);
        if (field == null) {
            field = flattenedRoot(fields, name);
            if (field == null) {
                return null;
            }
        }
        if (field.isRuntimeField()) {
            return "";
        }
        int dot = field.name().lastIndexOf('.');
        String owner = dot < 0 ? null : pathFor(field.name().substring(0, dot), fields);
        return owner == null ? "" : owner;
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
