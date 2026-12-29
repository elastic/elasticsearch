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
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.core.type.DataType.NESTED;
import static org.elasticsearch.xpack.esql.core.type.DataType.OBJECT;
import static org.elasticsearch.xpack.esql.session.IndexResolver.flattenedRoot;
import static org.elasticsearch.xpack.esql.session.IndexResolver.isNested;
import static org.elasticsearch.xpack.esql.session.IndexResolver.isObject;
import static org.elasticsearch.xpack.esql.session.IndexResolver.key;

/**
 * The part of field discovery that makes an index's nested parent a column of the nested type, which carries the fields of its
 * nested objects as its children. Field caps names every field by its dotted path, the parent and the fields under it alike, so the
 * parent has to be told apart from a nested object inside another, and the fields under it from those of the top-level documents.
 * A dataset's schema is a tree already and needs none of this.
 * <p>
 * The nested object that holds a field is found among its dotted prefixes. That is exact: where an object has subobjects, the dots
 * of a name are objects, and where it has none, a mapping is rejected if a field beside a nested object has a name under it.
 */
final class IndexNestedFields {
    private IndexNestedFields() {}

    /**
     * The nested object whose documents hold {@code field} in this index: the nearest nested object above it, or {@code null} for a
     * field of the top-level documents. A nested object is held by the one above it, and a runtime field, defined at the root of the
     * mapping whatever its name, by the top-level documents.
     */
    @Nullable
    static String nestedOwner(IndexFieldCapabilities field, Map<String, IndexFieldCapabilities> fields) {
        return field.isRuntimeField() ? null : nestedObjectAbove(field.name(), fields);
    }

    /** The nearest nested object that {@code name} is under in this index, or {@code null} when none is. */
    @Nullable
    static String nestedObjectAbove(String name, Map<String, IndexFieldCapabilities> fields) {
        return nearestPrefix(name, candidate -> {
            IndexFieldCapabilities field = fields.get(candidate);
            return field != null && isNested(field);
        });
    }

    /** The longest dotted prefix of {@code name} that {@code matches}, or {@code null} when none does. */
    @Nullable
    private static String nearestPrefix(String name, Predicate<String> matches) {
        for (int end = name.lastIndexOf('.'); end > 0; end = name.lastIndexOf('.', end - 1)) {
            String candidate = name.substring(0, end);
            if (matches.test(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * Drops the nested-object mappings of a name that another index maps under a nested object, one of {@code namesUnderNested}, so
     * that the name is not the parent column there: it is a child there, which no ordinary column is, so its nested mappings go and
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
            }
        }
    }

    /**
     * How the field of a name under a nested object is made from what the indices report for it. Ordinary resolution implements
     * it, so a child gets the same type, conflict handling and specialization as a field of the top-level documents.
     */
    @FunctionalInterface
    interface ChildMerger {
        /**
         * @param name the last part of the field's name
         * @param fullName the whole name
         * @param collection the collection whose nested objects hold the field
         * @param occurrences what each distinct mapping reports for the field
         */
        EsField merge(String name, String fullName, String collection, List<IndexFieldCapabilities> occurrences);
    }

    /**
     * What the indices map under each nested object, by the collection whose nested objects hold it. Indices with the same mapping
     * hash have the same fields, so only the first of them is read, and the work is linear in the fields of the distinct mappings.
     *
     * @param byCollection the fields of the nested objects of each collection, by their full name
     * @param runtimeFields the runtime fields that some index names under each collection, which are fields of the top-level documents
     * @param inManyCollections the names that are a field of the nested objects of more than one collection
     */
    record Children(
        List<FieldCapabilitiesIndexResponse> responses,
        Map<String, Map<String, List<IndexFieldCapabilities>>> byCollection,
        Map<String, Set<String>> runtimeFields,
        Set<String> inManyCollections
    ) {
        /** @param keyNames the names the query uses that may be keys of a {@code flattened} field under a nested object */
        static Children collect(List<FieldCapabilitiesIndexResponse> responses, Set<String> keyNames) {
            Children children = new Children(responses, new HashMap<>(), new HashMap<>(), new HashSet<>());
            if (NESTED.supportedVersion().supportedLocally() == false) {
                return children;
            }
            Set<String> mappings = new HashSet<>();
            List<ChildKey> keys = new ArrayList<>();
            Set<String> nestedPaths = new HashSet<>();
            List<String> runtimeNames = new ArrayList<>();
            for (FieldCapabilitiesIndexResponse response : responses) {
                String hash = response.getIndexMappingHash();
                if (hash != null && mappings.add(hash) == false) {
                    continue;
                }
                Map<String, IndexFieldCapabilities> fields = response.get();
                for (IndexFieldCapabilities fc : fields.values()) {
                    if (fc.isRuntimeField()) {
                        runtimeNames.add(fc.name());
                        continue;
                    }
                    if (isNested(fc)) {
                        nestedPaths.add(fc.name());
                    }
                    String collection = nestedOwner(fc, fields);
                    if (collection != null) {
                        children.occurrences(collection, fc.name()).add(fc);
                    }
                }
                for (String name : keyNames) {
                    // A key is held by the documents that hold its field
                    IndexFieldCapabilities root = flattenedRoot(fields, name);
                    String collection = root == null ? null : nestedOwner(root, fields);
                    if (collection != null) {
                        keys.add(new ChildKey(collection, name, key(name, root)));
                    }
                }
            }
            // A runtime field is a field of the top-level documents in every index, so it is named under the nested objects that any
            // index maps at its path, even one where its own index maps that path as an object or not at all
            for (String name : runtimeNames) {
                String collection = nearestPrefix(name, nestedPaths::contains);
                if (collection != null) {
                    children.runtimeFields.computeIfAbsent(collection, k -> new HashSet<>()).add(name);
                }
            }
            // A name that an index maps as a field is that field in the indices where it is a key: they read the key as its type
            Set<String> mappedNames = new HashSet<>();
            children.byCollection.values().forEach(names -> names.forEach((name, caps) -> {
                if (caps.stream().anyMatch(fc -> isObject(fc) == false)) {
                    mappedNames.add(name);
                }
            }));
            for (ChildKey key : keys) {
                if (mappedNames.contains(key.name()) == false) {
                    children.occurrences(key.collection(), key.name()).add(key.key());
                }
            }
            Set<String> names = new HashSet<>();
            for (Map<String, List<IndexFieldCapabilities>> fields : children.byCollection.values()) {
                for (String name : fields.keySet()) {
                    if (names.add(name) == false) {
                        children.inManyCollections.add(name);
                    }
                }
            }
            return children;
        }

        private List<IndexFieldCapabilities> occurrences(String collection, String name) {
            return byCollection.computeIfAbsent(collection, k -> new HashMap<>()).computeIfAbsent(name, k -> new ArrayList<>());
        }

        /**
         * The column of the collection at {@code path}, which its indices resolve to {@code field}, with its children. A child that
         * other indices map as a field of other nested objects is a role conflict, as it holds one value per document of a different
         * kind in each.
         */
        private NestedEsField resolveCollection(String path, EsField field, ChildMerger merger) {
            Map<String, EsField> nestedFields = new HashMap<>();
            Map<String, List<IndexFieldCapabilities>> names = byCollection.getOrDefault(path, Map.of());
            // Build hierarchical fields in sorted order so the object fields come first
            String[] sorted = names.keySet().toArray(new String[0]);
            Arrays.sort(sorted);
            for (String fullName : sorted) {
                Map<String, EsField> fields = nestedFields;
                String name = fullName.substring(path.length() + 1);
                // Whether the field is one of the nested objects', rather than of those of a collection inside them
                boolean child = true;
                for (int dot = name.indexOf('.'); dot >= 0; dot = name.indexOf('.')) {
                    String parent = name.substring(0, dot);
                    EsField obj = fields.computeIfAbsent(
                        parent,
                        k -> new EsField(k, OBJECT, new HashMap<>(), false, true, EsField.TimeSeriesFieldType.NONE)
                    );
                    // The properties of a collection are fields of the documents that hold it
                    if (obj instanceof NestedEsField) {
                        child = false;
                    }
                    fields = obj.getProperties();
                    name = name.substring(dot + 1);
                }
                EsField leaf = merger.merge(name, fullName, path, names.get(fullName));
                if (child && inManyCollections.contains(fullName)) {
                    leaf = new InvalidMappedRoleField(leaf.getName(), ownershipConflict(fullName), leaf.getProperties());
                } else if (leaf.getDataType() == NESTED) {
                    leaf = resolveCollection(fullName, leaf, merger);
                }
                fields.put(name, leaf);
            }
            return new NestedEsField(field, nestedFields, runtimeFields.getOrDefault(path, Set.of()));
        }

        /**
         * How the indices disagree on the nested objects that hold {@code name}. Like {@code IndexResolver#conflictingTypes}, walks
         * every index response, as the occurrences are deduplicated by mapping hash, so it is only built for a name in conflict.
         */
        private String ownershipConflict(String name) {
            Map<String, Set<String>> indicesByOwner = new TreeMap<>(Comparator.reverseOrder());
            for (FieldCapabilitiesIndexResponse ir : responses) {
                Map<String, IndexFieldCapabilities> fields = ir.get();
                IndexFieldCapabilities fc = fields.get(name);
                // A key is held by the documents that hold its field
                IndexFieldCapabilities holder = fc != null ? fc : flattenedRoot(fields, name);
                String owner = holder == null ? null : nestedOwner(holder, fields);
                if (owner != null) {
                    indicesByOwner.computeIfAbsent(owner, k -> new TreeSet<>()).add(ir.getIndexName());
                }
            }
            StringBuilder message = new StringBuilder("Cannot use field [").append(name).append("]: it is a field of ");
            boolean first = true;
            for (Map.Entry<String, Set<String>> entry : indicesByOwner.entrySet()) {
                if (first == false) {
                    message.append(" and of ");
                }
                first = false;
                message.append("nested [").append(entry.getKey()).append("] in ").append(sample(entry.getValue()));
            }
            return message.toString();
        }
    }

    /** A name that an index maps as a key of a {@code flattened} field under the nested objects of {@code collection}. */
    private record ChildKey(String collection, String name, IndexFieldCapabilities key) {}

    /** How many indices of each owner a role conflict names before it counts the others, as a type conflict does. */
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
     * Gives the column of each nested collection the children that field discovery found under it, see {@link NestedEsField}, so
     * that the column carries them wherever it is copied to. {@code path} is the name of what holds {@code fields}, or {@code null}
     * for the top-level fields.
     */
    static void giveCollectionsTheirChildren(Map<String, EsField> fields, @Nullable String path, Children children, ChildMerger merger) {
        for (Map.Entry<String, EsField> entry : fields.entrySet()) {
            EsField field = entry.getValue();
            String fullName = path == null ? entry.getKey() : path + "." + entry.getKey();
            if (field.getDataType() == NESTED) {
                entry.setValue(children.resolveCollection(fullName, field, merger));
            }
            if (field.getProperties().isEmpty() == false) {
                giveCollectionsTheirChildren(field.getProperties(), fullName, children, merger);
            }
        }
    }
}
