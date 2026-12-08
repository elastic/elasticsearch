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
 * <p>
 * Information disclosure: resolving and checking a destination tells the caller whether it exists, whether it is a data
 * stream, its field names and its {@code dynamic} settings. Callers must therefore run this only after the caller's
 * write access to the destination has been authorized.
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

    public enum Dynamic {
        TRUE,
        FALSE,
        STRICT,
        RUNTIME,
        FLATTENED;

        static Dynamic parse(Object value) {
            return valueOf(value.toString().toUpperCase(Locale.ROOT));
        }
    }

    /**
     * The {@code dynamic} that applies to an unmapped field, and the object that sets it.
     *
     * @param object the full path of the object, or {@code ""} for the root object
     */
    public record DynamicScope(String object, Dynamic dynamic) {}

    private final Map<?, ?> root;
    /** A strict columnar index keeps the settings of its objects here, keyed by the path of the object, and not in {@code properties}. */
    private final Map<?, ?> prefixes;
    private final Map<?, ?> runtime;
    private final boolean dataStream;

    private IntoDestinationMapping(Map<String, Object> root, boolean dataStream) {
        this.root = root;
        this.prefixes = root.get(PREFIX_PROPERTIES) instanceof Map<?, ?> map ? map : Map.of();
        this.runtime = root.get(RUNTIME) instanceof Map<?, ?> map ? map : Map.of();
        this.dataStream = dataStream;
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
    static IntoDestinationMapping fromMapping(Map<String, Object> root, boolean dataStream) {
        return new IntoDestinationMapping(root, dataStream);
    }

    /**
     * Whether {@code path} is mapped: a leaf, a runtime field, an object, or anything below a leaf, such as a multi-field, a key
     * of a flattened field or a sub-field of a composite runtime field. Whether a leaf takes what is written below it is up to
     * the destination.
     */
    public boolean isMapped(String path) {
        if (prefixes.get(path) instanceof Map<?, ?> || field(path) instanceof Map<?, ?> object && parsesAsObject(object)) {
            return true;
        }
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

    /** Whether the destination is a data stream, or the alias of one. */
    public boolean dataStream() {
        return dataStream;
    }

    /**
     * The {@code dynamic} that applies to an unmapped field at {@code path}: that of its nearest enclosing object that sets one.
     * A missing intermediate object would itself be created dynamically under that same setting.
     */
    public DynamicScope dynamicFor(String path) {
        for (String parent = parentOf(path); parent != null; parent = parentOf(parent)) {
            Map<?, ?> settings = settingsOf(parent);
            if (settings != null && settings.get(DYNAMIC) != null) {
                return new DynamicScope(parent, Dynamic.parse(settings.get(DYNAMIC)));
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
        return fromMapping(source, abstraction.isDataStreamRelated() || abstraction.getParentDataStream() != null);
    }
}
