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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.NumberFieldMapper;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The mapping an {@code INTO} destination writes against, flattened to dotted paths so that the planning-time
 * {@link IntoMappingCheck} can look up each output column by name. It reads only the coordinator's {@link ProjectMetadata},
 * with no transport calls, so it can run inside the analyzer's verifier.
 * <p>
 * An index, alias or data stream resolves to the mapping of its write index. A data stream that is due to roll over on its
 * next write does not resolve, as its first write goes to a new backing index created from the current template.
 * <p>
 * Information disclosure: resolving and checking a destination tells the caller whether it exists, whether it is a data
 * stream, its field names and types and its {@code dynamic} settings. Callers must therefore run this only after the caller's
 * write access to the destination has been authorized. {@code EsqlSession#authorizeIntoDestinations} does so before the
 * analyzer runs, and reports nothing about a destination before it.
 */
public final class IntoDestinationMapping {
    /** The root object's path in {@link #objectPaths}. */
    private static final String ROOT = "";
    private static final String PROPERTIES = "properties";
    private static final String RUNTIME = "runtime";
    private static final String PREFIX_PROPERTIES = "prefix_properties";
    private static final String TYPE = "type";
    private static final String PASSTHROUGH = "passthrough";
    private static final Set<String> OBJECT_TYPES = Set.of("object", "nested", PASSTHROUGH);

    /** A mapped leaf field: its {@code type} and the rest of its definition, for parameters such as {@code format}. */
    public record MappedField(String type, Map<String, Object> params) {}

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
     * a field it does not map, whether it is {@code enabled} (a disabled object keeps what it is given in {@code _source}
     * without parsing it), and whether it has {@code subobjects} (a passthrough object or {@code subobjects: false} one treats
     * a dotted name as a plain field name, so a leaf {@code a} and a leaf {@code a.b} can coexist).
     */
    private record ObjectInfo(Dynamic dynamic, boolean enabled, boolean subobjects) {}

    /** Keyed by full dotted path. */
    private final Map<String, MappedField> fields;
    private final Set<String> multiFieldPaths;
    private final Map<String, ObjectInfo> objectPaths;
    /** The paths in {@link #objectPaths} that only carry settings: a leaf of the same name may sit next to their sub-fields. */
    private final Set<String> prefixPaths;
    private final Set<String> runtimeFields;
    private final boolean dataStream;

    private IntoDestinationMapping(
        Map<String, MappedField> fields,
        Set<String> multiFieldPaths,
        Map<String, ObjectInfo> objectPaths,
        Set<String> prefixPaths,
        Set<String> runtimeFields,
        boolean dataStream
    ) {
        this.fields = Map.copyOf(fields);
        this.multiFieldPaths = Set.copyOf(multiFieldPaths);
        this.objectPaths = Map.copyOf(objectPaths);
        this.prefixPaths = Set.copyOf(prefixPaths);
        this.runtimeFields = Set.copyOf(runtimeFields);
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
        return fromMapping(root, dataStream, Map.of(), false);
    }

    /**
     * Builds the mapping of a parsed mapping source, where every field takes the parameters of {@code defaults} that it does
     * not set itself: the index-level defaults for parameters such as {@code ignore_malformed}, which a mapping source omits.
     * A {@code strictColumnar} index has {@code subobjects: false} at its root unless the mapping sets it.
     */
    static IntoDestinationMapping fromMapping(
        Map<String, Object> root,
        boolean dataStream,
        Map<String, Object> defaults,
        boolean strictColumnar
    ) {
        Walk walk = new Walk(defaults);
        // A strict columnar index does not nest a dotted name in objects unless the mapping says so, and that default is not in the mapping
        walk.object(ROOT, root, new ObjectInfo(Dynamic.TRUE, true, strictColumnar == false), false);
        if (root.get(PREFIX_PROPERTIES) instanceof Map<?, ?> prefixes) {
            walk.prefixes(prefixes);
        }
        if (root.get(RUNTIME) instanceof Map<?, ?> runtime) {
            runtime.forEach((name, definition) -> {
                walk.runtimeFields.add(name.toString());
                // A composite runtime field emits its sub-fields, which are runtime fields named below it
                if (definition instanceof Map<?, ?> composite && composite.get("fields") instanceof Map<?, ?> subFields) {
                    subFields.keySet().forEach(subField -> walk.runtimeFields.add(name + "." + subField));
                }
            });
        }
        return new IntoDestinationMapping(walk.fields, walk.multiFields, walk.objects, walk.prefixPaths, walk.runtimeFields, dataStream);
    }

    /** The mapped leaf at {@code path}, or {@code null} when there is none. */
    @Nullable
    public MappedField field(String path) {
        return fields.get(path);
    }

    public boolean isMultiField(String path) {
        return multiFieldPaths.contains(path);
    }

    public boolean isObject(String path) {
        return objectPaths.containsKey(path) && prefixPaths.contains(path) == false;
    }

    public boolean isRuntimeField(String path) {
        return runtimeFields.contains(path);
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
        return enclosingObject(path).dynamic();
    }

    /** Whether {@code path} is a disabled object or lies below one, where the destination keeps values without parsing them. */
    public boolean isInDisabledObject(String path) {
        ObjectInfo self = objectPaths.get(path);
        return (self != null ? self : enclosingObject(path)).enabled() == false;
    }

    /**
     * Whether the object that directly holds {@code path} has {@code subobjects}. When it does not, {@code path} may be a leaf
     * next to another leaf that it is a dotted prefix of.
     */
    public boolean hasSubobjects(String path) {
        return enclosingObject(path).subobjects();
    }

    private ObjectInfo enclosingObject(String path) {
        for (String parent = parentOf(path); parent != null; parent = parentOf(parent)) {
            ObjectInfo info = objectPaths.get(parent);
            if (info != null) {
                return info;
            }
        }
        throw new IllegalStateException("the root object is always mapped");
    }

    /** The parent path of {@code path}: {@code ""} for a top-level path and {@code null} for the root. */
    @Nullable
    static String parentOf(String path) {
        if (path.isEmpty()) {
            return null;
        }
        int dot = path.lastIndexOf('.');
        return dot < 0 ? ROOT : path.substring(0, dot);
    }

    @Nullable
    private static IntoDestinationMapping fromExisting(ProjectMetadata project, IndexAbstraction abstraction) {
        Index writtenIndex = abstraction.getWriteIndex();
        IndexAbstraction written = writtenIndex == null ? null : project.getIndicesLookup().get(writtenIndex.getName());
        // The data stream is the destination itself, or the one that an alias of it writes to. A backing index written directly
        // does not trigger the rollover of its data stream.
        DataStream stream = abstraction instanceof DataStream self ? self
            : abstraction.getType() == IndexAbstraction.Type.ALIAS && written != null ? written.getParentDataStream()
            : null;
        if (stream != null && stream.rolloverOnWrite()) {
            // The first write rolls the stream over, to a new backing index created from the current template, whose mapping is not
            // worth re-deriving here: the destination refuses what it cannot take at runtime.
            return null;
        }
        Index writeIndex = abstraction.getWriteIndex();
        if (writeIndex == null) {
            return null;
        }
        IndexMetadata index = project.index(writeIndex);
        MappingMetadata mapping = index == null ? null : index.mapping();
        Map<String, Object> source = mapping == null ? Map.of() : mapping.sourceAsMap();
        boolean dataStream = abstraction.isDataStreamRelated() || abstraction.getParentDataStream() != null;
        Settings settings = index.getSettings();
        Map<String, Object> defaults = Map.of(
            "ignore_malformed",
            FieldMapper.IGNORE_MALFORMED_SETTING.get(settings),
            "coerce",
            NumberFieldMapper.COERCE_SETTING.get(settings)
        );
        IndexMode mode = index.getIndexMode();
        return fromMapping(source, dataStream, defaults, mode != null && mode.isStrictColumnar());
    }

    /** Whether a mapping parameter says {@code false}, as either a boolean or a string, which the mapper accepts alike. */
    static boolean isExplicitlyFalse(Object setting) {
        return Boolean.FALSE.equals(setting) || "false".equals(setting);
    }

    static boolean isExplicitlyTrue(Object setting) {
        return Boolean.TRUE.equals(setting) || "true".equals(setting);
    }

    /** Flattens a mapping into the collections of an {@link IntoDestinationMapping}. */
    private static final class Walk {
        final Map<String, MappedField> fields = new LinkedHashMap<>();
        final Set<String> multiFields = new HashSet<>();
        final Map<String, ObjectInfo> objects = new HashMap<>();
        final Set<String> prefixPaths = new HashSet<>();
        final Set<String> runtimeFields = new HashSet<>();
        private final Map<String, Object> defaults;

        Walk(Map<String, Object> defaults) {
            this.defaults = defaults;
        }

        /**
         * A strict columnar index keeps the {@code dynamic} and {@code enabled} of its objects in {@code prefix_properties}, keyed by
         * the path of the object, instead of in {@code properties}. Each prefix inherits from the one that encloses it.
         */
        void prefixes(Map<?, ?> prefixes) {
            prefixes.entrySet().stream().sorted(Comparator.comparingInt(entry -> entry.getKey().toString().length())).forEach(entry -> {
                String prefix = entry.getKey().toString();
                if (entry.getValue() instanceof Map<?, ?> facets) {
                    ObjectInfo enclosing = enclosing(prefix);
                    prefixPaths.add(prefix);
                    Object dynamic = facets.get("dynamic");
                    objects.put(
                        prefix,
                        new ObjectInfo(
                            dynamic == null ? enclosing.dynamic() : Dynamic.parse(dynamic),
                            enclosing.enabled() && isExplicitlyFalse(facets.get("enabled")) == false,
                            enclosing.subobjects()
                        )
                    );
                }
            });
        }

        private ObjectInfo enclosing(String path) {
            for (String parent = parentOf(path); parent != null; parent = parentOf(parent)) {
                ObjectInfo info = objects.get(parent);
                if (info != null) {
                    return info;
                }
            }
            throw new IllegalStateException("the root object is always mapped");
        }

        @SuppressWarnings("unchecked")
        void object(String path, Map<String, Object> object, ObjectInfo enclosing, boolean passthrough) {
            Object dynamicSetting = object.get("dynamic");
            ObjectInfo info = new ObjectInfo(
                dynamicSetting == null ? enclosing.dynamic() : Dynamic.parse(dynamicSetting),
                enclosing.enabled() && isExplicitlyFalse(object.get("enabled")) == false,
                enclosing.subobjects() && isExplicitlyFalse(object.get("subobjects")) == false && passthrough == false
            );
            objects.put(path, info);
            if (object.get(PROPERTIES) instanceof Map<?, ?> properties) {
                for (Map.Entry<String, Object> entry : ((Map<String, Object>) properties).entrySet()) {
                    String childPath = path.isEmpty() ? entry.getKey() : path + "." + entry.getKey();
                    field(childPath, (Map<String, Object>) entry.getValue(), info);
                }
            }
        }

        @SuppressWarnings("unchecked")
        void field(String path, Map<String, Object> field, ObjectInfo enclosing) {
            Object type = field.get(TYPE);
            if (type == null || OBJECT_TYPES.contains(type.toString())) {
                object(path, field, enclosing, PASSTHROUGH.equals(type));
                return;
            }
            Map<String, Object> params = new HashMap<>(defaults);
            params.putAll(field);
            fields.put(path, new MappedField(type.toString(), params));
            if (field.get("fields") instanceof Map<?, ?> subFields) {
                for (String subField : ((Map<String, Object>) subFields).keySet()) {
                    multiFields.add(path + "." + subField);
                }
            }
        }
    }
}
