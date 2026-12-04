/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The mapping an {@code INTO} destination writes against, reduced to what the planning-time {@link IntoMappingCheck} asks of
 * it: which dotted paths are mapped, and the {@code dynamic} and {@code enabled} settings that apply to those that are not.
 * It reads only the coordinator's {@link ProjectMetadata}, with no transport calls, so it can run inside the analyzer's
 * verifier.
 * <p>
 * An index, alias or data stream resolves to the mapping of its write index. A data stream that is due to roll over on its
 * next write does not resolve, as its first write goes to a new backing index created from the current template.
 * <p>
 * Information disclosure: resolving and checking a destination tells the caller whether it exists, whether it is a data
 * stream, its field names and its {@code dynamic} settings. Callers must therefore run this only after the caller's
 * write access to the destination has been authorized.
 */
public final class IntoDestinationMapping {
    /** The root object's path in {@link #objectPaths}. */
    private static final String ROOT = "";
    private static final String PROPERTIES = "properties";
    private static final String RUNTIME = "runtime";
    private static final String PREFIX_PROPERTIES = "prefix_properties";
    private static final String TYPE = "type";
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
     * What an object path contributes, each already combined with its enclosing objects: the {@code dynamic} that applies to
     * a field it does not map, and whether it is {@code enabled} (a disabled object keeps what it is given in {@code _source}
     * without parsing it).
     */
    private record ObjectInfo(Dynamic dynamic, boolean enabled) {}

    /** The full dotted paths of the leaf fields and the runtime fields, which take their multi-fields and sub-fields below them. */
    private final Set<String> leaves;
    private final Map<String, ObjectInfo> objectPaths;
    /** The paths in {@link #objectPaths} that only carry settings: a leaf of the same name may sit next to their sub-fields. */
    private final Set<String> prefixPaths;
    private final boolean dataStream;

    private IntoDestinationMapping(Set<String> leaves, Map<String, ObjectInfo> objectPaths, Set<String> prefixPaths, boolean dataStream) {
        this.leaves = Set.copyOf(leaves);
        this.objectPaths = Map.copyOf(objectPaths);
        this.prefixPaths = Set.copyOf(prefixPaths);
        this.dataStream = dataStream;
    }

    /**
     * Resolves the mapping {@code destinationExpression} writes against, or {@code null} when it cannot be known in advance:
     * a name that does not exist, an alias without a write index or a data stream that is due to roll over.
     */
    @Nullable
    public static IntoDestinationMapping resolve(ProjectMetadata project, String destinationExpression) {
        IndexAbstraction destination = project.getIndicesLookup().get(IntoDestinations.resolveName(destinationExpression));
        return destination == null ? null : fromExisting(project, destination);
    }

    /** Builds the mapping of a parsed mapping source, which has no {@code _doc} wrapper. */
    static IntoDestinationMapping fromMapping(Map<String, Object> root, boolean dataStream) {
        Walk walk = new Walk();
        walk.object(ROOT, root, new ObjectInfo(Dynamic.TRUE, true));
        if (root.get(PREFIX_PROPERTIES) instanceof Map<?, ?> prefixes) {
            walk.prefixes(prefixes);
        }
        if (root.get(RUNTIME) instanceof Map<?, ?> runtime) {
            runtime.keySet().forEach(name -> walk.leaves.add(name.toString()));
        }
        return new IntoDestinationMapping(walk.leaves, walk.objects, walk.prefixPaths, dataStream);
    }

    /**
     * Whether {@code path} is mapped: a leaf, a runtime field, an object, or anything below a leaf, such as a multi-field, a key
     * of a flattened field or a sub-field of a composite runtime field. Whether a leaf takes what is written below it is up to
     * the destination.
     */
    public boolean isMapped(String path) {
        if (leaves.contains(path) || objectPaths.containsKey(path)) {
            return true;
        }
        for (String parent = parentOf(path); parent != null && parent.isEmpty() == false; parent = parentOf(parent)) {
            if (leaves.contains(parent)) {
                return true;
            }
        }
        return false;
    }

    /** Whether {@code path} is an object, which takes an object and nothing else. */
    public boolean isObject(String path) {
        return objectPaths.containsKey(path) && prefixPaths.contains(path) == false;
    }

    /** Whether the destination is a data stream, or the alias of one. */
    public boolean dataStream() {
        return dataStream;
    }

    /**
     * The {@code dynamic} that applies to an unmapped field at {@code path}: that of its nearest mapped parent object.
     * A missing intermediate object would itself be created dynamically under that same setting.
     */
    public Dynamic dynamicFor(String path) {
        return enclosingObject(objectPaths, path).dynamic();
    }

    /** Whether {@code path} is a disabled object or lies below one, where the destination keeps values without parsing them. */
    public boolean isInDisabledObject(String path) {
        ObjectInfo self = objectPaths.get(path);
        return (self != null ? self : enclosingObject(objectPaths, path)).enabled() == false;
    }

    private static ObjectInfo enclosingObject(Map<String, ObjectInfo> objects, String path) {
        for (String parent = parentOf(path); parent != null; parent = parentOf(parent)) {
            ObjectInfo info = objects.get(parent);
            if (info != null) {
                return info;
            }
        }
        throw new IllegalStateException("the root object is always mapped");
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
        IndexAbstraction written = project.getIndicesLookup().get(writeIndex.getName());
        // The data stream is the destination itself, or the one that an alias of it writes to. A backing index written directly
        // does not trigger the rollover of its data stream.
        DataStream stream = abstraction instanceof DataStream self ? self
            : abstraction.getType() == IndexAbstraction.Type.ALIAS && written != null ? written.getParentDataStream()
            : null;
        if (stream != null && stream.rolloverOnWrite()) {
            // A lazy rollover is pending, for example after a template change: the first write creates a new backing index from the
            // current template, so the mapping of the current write index may not be the one the write meets. The mapping of that
            // new index is not worth re-deriving here: the destination refuses what it cannot take at runtime.
            return null;
        }
        IndexMetadata index = project.index(writeIndex);
        MappingMetadata mapping = index == null ? null : index.mapping();
        Map<String, Object> source = mapping == null ? Map.of() : mapping.sourceAsMap();
        return fromMapping(source, abstraction.isDataStreamRelated() || abstraction.getParentDataStream() != null);
    }

    /** Whether a mapping parameter says {@code false}, as either a boolean or a string, which the mapper accepts alike. */
    private static boolean isExplicitlyFalse(Object setting) {
        return Boolean.FALSE.equals(setting) || "false".equals(setting);
    }

    /** Flattens a mapping into the collections of an {@link IntoDestinationMapping}. */
    private static final class Walk {
        final Set<String> leaves = new HashSet<>();
        final Map<String, ObjectInfo> objects = new HashMap<>();
        final Set<String> prefixPaths = new HashSet<>();

        /**
         * A strict columnar index keeps the {@code dynamic} and {@code enabled} of its objects in {@code prefix_properties}, keyed by
         * the path of the object, instead of in {@code properties}. Each prefix inherits from the one that encloses it.
         */
        void prefixes(Map<?, ?> prefixes) {
            prefixes.entrySet().stream().sorted(Comparator.comparingInt(entry -> entry.getKey().toString().length())).forEach(entry -> {
                if (entry.getValue() instanceof Map<?, ?> facets) {
                    String prefix = entry.getKey().toString();
                    prefixPaths.add(prefix);
                    objects.put(prefix, objectInfo(facets, enclosingObject(objects, prefix)));
                }
            });
        }

        @SuppressWarnings("unchecked")
        void object(String path, Map<String, Object> object, ObjectInfo enclosing) {
            ObjectInfo info = objectInfo(object, enclosing);
            objects.put(path, info);
            if (object.get(PROPERTIES) instanceof Map<?, ?> properties) {
                for (Map.Entry<String, Object> entry : ((Map<String, Object>) properties).entrySet()) {
                    String childPath = path.isEmpty() ? entry.getKey() : path + "." + entry.getKey();
                    field(childPath, (Map<String, Object>) entry.getValue(), info);
                }
            }
        }

        void field(String path, Map<String, Object> field, ObjectInfo enclosing) {
            Object type = field.get(TYPE);
            if (type == null || OBJECT_TYPES.contains(type.toString())) {
                object(path, field, enclosing);
            } else {
                leaves.add(path);
            }
        }

        private static ObjectInfo objectInfo(Map<?, ?> settings, ObjectInfo enclosing) {
            Object dynamic = settings.get("dynamic");
            return new ObjectInfo(
                dynamic == null ? enclosing.dynamic() : Dynamic.parse(dynamic),
                enclosing.enabled() && isExplicitlyFalse(settings.get("enabled")) == false
            );
        }
    }
}
