/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.mapper.ObjectMapper.Dynamic;

import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The mapping an {@code INTO} destination writes against, reduced to what the planning-time {@link IntoMappingCheck} asks of
 * it: which dotted paths are mapped, and the {@code dynamic} setting that applies to those that are not.
 * It reads only the coordinator's {@link ProjectMetadata}, with no transport calls, so it can run inside the analyzer's
 * verifier.
 * <p>
 * An index, alias or data stream resolves to the mapping of its write index. The parsed mapping is searched for the few paths
 * a query writes, instead of being flattened up front, as a destination may map thousands of fields.
 */
public final class IntoDestinationMapping {
    /** The root object's path. */
    private static final String ROOT = "";
    private static final String PROPERTIES = "properties";
    private static final String RUNTIME = "runtime";
    private static final String PREFIX_PROPERTIES = "prefix_properties";
    private static final String TYPE = "type";
    private static final String DYNAMIC = "dynamic";
    private static final Set<String> OBJECT_TYPES = Set.of("object", "nested", "passthrough");
    private static final String SUBOBJECTS = "subobjects";
    private static final Set<String> RANGE_KEYS = Set.of("gt", "gte", "lt", "lte");
    /**
     * The types of the fields whose mappers take an object as their value ({@code FieldMapper#supportsParsingObject}) and that a query
     * can build from a column for each key of it, such as the {@code values} and the {@code counts} of a histogram. Each has the names
     * that its mapper reads as the first name of a key. A column below a field of another type is written by its name, as it is for
     * any other column.
     *
     * <p>A flattened field reads any key, so none is known for it.
     */
    private static final Map<String, Set<String>> OBJECT_VALUED_TYPES = Map.ofEntries(
        Map.entry("histogram", Set.of("values", "counts")),
        Map.entry("exponential_histogram", Set.of("scale", "sum", "min", "max", "zero", "positive", "negative")),
        Map.entry("tdigest", Set.of("centroids", "counts", "sum", "min", "max")),
        Map.entry("aggregate_metric_double", Set.of("min", "max", "sum", "value_count")),
        Map.entry("geo_point", Set.of("lat", "lon", "geohash")),
        Map.entry("flattened", Set.of()),
        Map.entry("date_range", RANGE_KEYS),
        Map.entry("double_range", RANGE_KEYS),
        Map.entry("float_range", RANGE_KEYS),
        Map.entry("integer_range", RANGE_KEYS),
        Map.entry("long_range", RANGE_KEYS),
        Map.entry("ip_range", RANGE_KEYS)
    );

    /**
     * The {@code dynamic} that applies to an unmapped field, and the object that sets it.
     *
     * @param object the full path of the object, or {@code ""} for the root object
     */
    public record DynamicScope(String object, Dynamic dynamic) {}

    private static Dynamic parseDynamic(Object value) {
        return Dynamic.valueOf(value.toString().toUpperCase(Locale.ROOT));
    }

    private final Map<?, ?> root;
    /** A strict columnar index keeps the settings of its objects here, keyed by the path of the object, and not in {@code properties}. */
    private final Map<?, ?> prefixes;
    private final Map<?, ?> runtime;

    private IntoDestinationMapping(Map<String, Object> root) {
        this.root = root;
        this.prefixes = root.get(PREFIX_PROPERTIES) instanceof Map<?, ?> map ? map : Map.of();
        this.runtime = root.get(RUNTIME) instanceof Map<?, ?> map ? map : Map.of();
    }

    /**
     * Resolves the mapping {@code destinationExpression} writes against, or {@code null} when it cannot be known in advance:
     * a name that does not exist or an alias without a write index.
     */
    @Nullable
    public static IntoDestinationMapping resolve(ProjectMetadata project, String destinationExpression) {
        IndexAbstraction destination = project.getIndicesLookup().get(IntoDestinations.resolveName(destinationExpression));
        return destination == null ? null : fromExisting(project, destination);
    }

    /** Wraps a parsed mapping source, which has no {@code _doc} wrapper. */
    static IntoDestinationMapping fromMapping(Map<String, Object> root) {
        return new IntoDestinationMapping(root);
    }

    /**
     * Whether {@code path} is mapped by something other than an object, which {@link #isObject} answers: a leaf, a runtime field, a
     * prefix, or anything below a leaf, such as a multi-field, a key of a flattened field or a sub-field of a composite runtime
     * field. Whether a leaf takes what is written below it is up to the destination.
     */
    public boolean isMapped(String path) {
        if (prefixes.get(path) instanceof Map<?, ?>) {
            return true;
        }
        // TODO: only some types take a path below them, such as flattened or an object-valued type like a histogram, and not, say, a
        // keyword. Telling them apart is FieldMapper#supportsParsingObject, which needs instantiated mappers, so until a way to get
        // them at planning exists, the destination decides.
        for (String p = path; p != null && p.isEmpty() == false; p = parentOf(p)) {
            if (runtime.containsKey(p) || field(p) instanceof Map<?, ?> leaf && parsesAsObject(leaf) == false) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code path} is an object, which takes an object and nothing else. */
    public boolean isObject(String path) {
        // A prefix only carries settings: a leaf of the same name may sit next to its sub-fields.
        return prefixes.get(path) instanceof Map<?, ?> == false && field(path) instanceof Map<?, ?> object && parsesAsObject(object);
    }

    /**
     * For each of {@code columns}, the path of the field of an object-valued type, such as a histogram, that the column is a key of,
     * or {@code null} for a column that is not. A column is a key of the nearest field that is mapped above it, when that field has
     * an object-valued type. It is not when the destination maps the column by its own name, as {@code subobjects: false} lets it,
     * nor when the field is one of the columns itself, as that column writes its keys.
     *
     * <p>With {@code subobjects} set to {@code false} or {@code auto}, a name that is not mapped is a field of its own as much as a
     * key, so only a name that starts with a key that the type knows is one: the {@code values} and the {@code counts} of a histogram,
     * and not a {@code note} that the destination may add as a field. Otherwise a name below the field can only be a key of it.
     *
     * <p>A destination parses each dotted name of a document on its own, so the columns that are keys of one field must be written as
     * one object. Every other column is written by its name, as it always was.
     */
    public String[] objectValuedFieldsOf(List<String> columns) {
        Set<String> names = new HashSet<>(columns);
        String[] fields = new String[columns.size()];
        for (int c = 0; c < fields.length; c++) {
            fields[c] = objectValuedFieldOf(columns.get(c), names);
        }
        return fields;
    }

    @Nullable
    private String objectValuedFieldOf(String column, Set<String> columns) {
        if (runtime.containsKey(column) || prefixes.containsKey(column) || field(column) != null) {
            return null;
        }
        for (String parent = parentOf(column); parent != null && parent.isEmpty() == false; parent = parentOf(parent)) {
            if (runtime.containsKey(parent) || prefixes.containsKey(parent)) {
                return null;
            }
            if (field(parent) instanceof Map<?, ?> mapped) {
                Set<String> keys = OBJECT_VALUED_TYPES.get(String.valueOf(mapped.get(TYPE)));
                String key = column.substring(parent.length() + 1);
                boolean isKey = keys != null
                    && columns.contains(parent) == false
                    && isPathOfNames(key)
                    && (keys.contains(firstNameOf(key)) || subobjectsEnabledAround(parent));
                return isKey ? parent : null;
            }
        }
        return null;
    }

    private static String firstNameOf(String path) {
        int dot = path.indexOf('.');
        return dot < 0 ? path : path.substring(0, dot);
    }

    /**
     * Whether the object that holds the field {@code path} allows objects below its fields, which is the {@code subobjects} of the
     * nearest object around the field that sets one, and which is the case unless that is {@code false} or {@code auto}.
     */
    private boolean subobjectsEnabledAround(String path) {
        for (String parent = parentOf(path); parent != null; parent = parentOf(parent)) {
            Map<?, ?> settings = settingsOf(parent);
            if (settings != null && settings.get(SUBOBJECTS) != null) {
                return "true".equals(settings.get(SUBOBJECTS).toString());
            }
        }
        return true;
    }

    /** Whether {@code path} has something other than whitespace before, after and between its dots. */
    private static boolean isPathOfNames(String path) {
        boolean named = false;
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c == '.') {
                if (named == false) {
                    return false;
                }
                named = false;
            } else if (Character.isWhitespace(c) == false) {
                named = true;
            }
        }
        return named;
    }

    /**
     * The {@code dynamic} that applies to an unmapped field at {@code path}: that of its nearest enclosing object that sets one.
     * A missing intermediate object would itself be created dynamically under that same setting.
     */
    public DynamicScope dynamicFor(String path) {
        for (String parent = parentOf(path); parent != null; parent = parentOf(parent)) {
            Map<?, ?> settings = settingsOf(parent);
            if (settings != null && settings.get(DYNAMIC) != null) {
                return new DynamicScope(parent, parseDynamic(settings.get(DYNAMIC)));
            }
        }
        return new DynamicScope(ROOT, Dynamic.TRUE);
    }

    /** The settings of the object at {@code path}, or {@code null} when there is none. */
    @Nullable
    private Map<?, ?> settingsOf(String path) {
        if (path.isEmpty()) {
            return root;
        }
        if (prefixes.get(path) instanceof Map<?, ?> prefix) {
            return prefix;
        }
        return field(path) instanceof Map<?, ?> object && parsesAsObject(object) ? object : null;
    }

    private static boolean parsesAsObject(Map<?, ?> field) {
        Object type = field.get(TYPE);
        return type == null || OBJECT_TYPES.contains(type.toString());
    }

    /** The mapping of the field whose full dotted path is {@code path}, or {@code null} when {@code properties} has none. */
    @Nullable
    private Map<?, ?> field(String path) {
        return field(root, path);
    }

    /**
     * Property names may hold dots, as with {@code subobjects: false}, so each prefix of {@code remaining} that ends before a dot, and
     * all of it, is tried as the name of a property.
     */
    @Nullable
    private static Map<?, ?> field(Map<?, ?> object, String remaining) {
        if (object.get(PROPERTIES) instanceof Map<?, ?> properties == false) {
            return null;
        }
        Map<?, ?> properties = (Map<?, ?>) object.get(PROPERTIES);
        for (int dot = remaining.indexOf('.'); dot >= 0; dot = remaining.indexOf('.', dot + 1)) {
            if (properties.get(remaining.substring(0, dot)) instanceof Map<?, ?> child) {
                Map<?, ?> deeper = field(child, remaining.substring(dot + 1));
                if (deeper != null) {
                    return deeper;
                }
            }
        }
        return properties.get(remaining) instanceof Map<?, ?> child ? child : null;
    }

    /** The parent path of {@code path}: {@code ""} for a top-level path and {@code null} for the root. */
    @Nullable
    private static String parentOf(String path) {
        if (path.isEmpty()) {
            return null;
        }
        int dot = path.lastIndexOf('.');
        return dot < 0 ? ROOT : path.substring(0, dot);
    }

    @Nullable
    private static IntoDestinationMapping fromExisting(ProjectMetadata project, IndexAbstraction abstraction) {
        Index writeIndex = abstraction.getWriteIndex();
        if (writeIndex == null) {
            return null;
        }
        IndexMetadata index = project.index(writeIndex);
        MappingMetadata mapping = index == null ? null : index.mapping();
        Map<String, Object> source = mapping == null ? Map.of() : mapping.sourceAsMap();
        return fromMapping(source);
    }
}
