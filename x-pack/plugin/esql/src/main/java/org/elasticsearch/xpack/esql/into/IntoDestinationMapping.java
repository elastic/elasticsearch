/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexTemplateMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The mapping an {@code INTO} destination writes against, flattened to dotted paths so that the planning-time
 * {@link IntoMappingCheck} can look up each output column by name. It reads only the coordinator's {@link ProjectMetadata},
 * with no transport calls, so it can run inside the analyzer's verifier.
 * <p>
 * An existing index, alias or data stream resolves to the mapping of its write index, except for a data stream that is due
 * to roll over on its next write, whose first write goes to a new backing index created from the current template. A name
 * that does not exist yet resolves to the mappings of the index template that would create it, since that is what the first
 * write applies. The template resolution runs ahead of the writer: {@link IntoPageWriter} does not yet accept a destination
 * that a template would create, and the coordinator rejects a destination that does not exist before the analyzer runs, except
 * for an {@code EXPLAIN}, which never writes. So today it is only reached for an {@code EXPLAIN}.
 * <p>
 * Information disclosure: resolving and checking a destination tells the caller whether it exists, whether it is a data
 * stream, its field names and types, its {@code dynamic} settings and, for a missing name, the mappings of the matching
 * template. Callers must therefore run this only after the caller's write access to the destination has been authorized.
 * {@code EsqlSession#authorizeIntoDestinations} does so before the analyzer runs, and reports nothing about a destination
 * before it.
 */
public final class IntoDestinationMapping {

    /** The root object's path in {@link #objects}. */
    private static final String ROOT = "";
    private static final String PROPERTIES = "properties";
    private static final String RUNTIME = "runtime";
    private static final String TYPE = "type";
    private static final String DOC_TYPE = "_doc";
    private static final String PASSTHROUGH = "passthrough";
    private static final String SUBOBJECTS = "subobjects";
    private static final Set<String> OBJECT_TYPES = Set.of("object", "nested", PASSTHROUGH);

    /** A mapped leaf field: its {@code type} and the rest of its definition, for parameters such as {@code format}. */
    public record MappedField(String type, Map<String, Object> params) {}

    /** The {@code dynamic} setting of an object, which decides what happens to a field the mapping does not know. */
    public enum Dynamic {
        TRUE,
        FALSE,
        STRICT,
        RUNTIME,
        FLATTENED;

        static Dynamic parse(Object value) {
            return switch (value.toString().toLowerCase(Locale.ROOT)) {
                case "true" -> TRUE;
                case "false" -> FALSE;
                case "strict" -> STRICT;
                case "runtime" -> RUNTIME;
                case "flattened" -> FLATTENED;
                default -> throw new IllegalArgumentException("unknown dynamic setting [" + value + "]");
            };
        }
    }

    /**
     * What an object path contributes, each already combined with its enclosing objects: the {@code dynamic} that applies to
     * a field it does not map, whether it is {@code enabled} (a disabled object keeps what it is given in {@code _source}
     * without parsing it), and whether it has {@code subobjects} (a passthrough object or {@code subobjects: false} one treats
     * a dotted name as a plain field name, so a leaf {@code a} and a leaf {@code a.b} can coexist).
     */
    private record ObjectInfo(Dynamic dynamic, boolean enabled, boolean subobjects) {}

    /** Every mapped leaf field, keyed by its full dotted path. */
    private final Map<String, MappedField> fields;
    /** The paths of multi-fields ({@code fields} of a leaf), which a document can never set directly. */
    private final Set<String> multiFields;
    /** Every object path, with the root under {@code ""}. */
    private final Map<String, ObjectInfo> objects;
    /** The names of the {@code runtime} section's fields, which a document may carry whatever the {@code dynamic} setting. */
    private final Set<String> runtimeFields;
    private final boolean dataStream;

    private IntoDestinationMapping(
        Map<String, MappedField> fields,
        Set<String> multiFields,
        Map<String, ObjectInfo> objects,
        Set<String> runtimeFields,
        boolean dataStream
    ) {
        this.fields = Map.copyOf(fields);
        this.multiFields = Set.copyOf(multiFields);
        this.objects = Map.copyOf(objects);
        this.runtimeFields = Set.copyOf(runtimeFields);
        this.dataStream = dataStream;
    }

    /**
     * Resolves the mapping {@code destinationExpression} writes against, or {@code null} when it cannot be known in advance:
     * an alias without a write index, or a missing name no template matches, which is created with a default dynamic mapping.
     */
    @Nullable
    public static IntoDestinationMapping resolve(ProjectMetadata project, String destinationExpression) {
        String name = IntoDestination.resolveName(destinationExpression);
        return switch (IntoDestination.find(project, name)) {
            case IntoDestination.Existing existing -> fromExisting(project, existing.abstraction());
            case IntoDestination.ComposableTemplate template -> fromComposableTemplate(project, template.templateName(), name);
            case IntoDestination.LegacyTemplates legacy -> fromLegacyTemplates(legacy.templates());
            case IntoDestination.Unmatched unmatched -> null;
        };
    }

    /** Builds the mapping of a parsed mapping source, which has no {@code _doc} wrapper. */
    static IntoDestinationMapping fromMapping(Map<String, Object> root, boolean dataStream) {
        Walk walk = new Walk();
        walk.object(ROOT, root, new ObjectInfo(Dynamic.TRUE, true, true), false);
        if (root.get(RUNTIME) instanceof Map<?, ?> runtime) {
            runtime.keySet().forEach(name -> walk.runtimeFields.add(name.toString()));
        }
        return new IntoDestinationMapping(walk.fields, walk.multiFields, walk.objects, walk.runtimeFields, dataStream);
    }

    /** The mapped leaf at {@code path}, or {@code null} when there is none. */
    @Nullable
    public MappedField field(String path) {
        return fields.get(path);
    }

    public boolean isMultiField(String path) {
        return multiFields.contains(path);
    }

    public boolean isObject(String path) {
        return objects.containsKey(path);
    }

    public boolean isRuntimeField(String path) {
        return runtimeFields.contains(path);
    }

    /** Whether the destination is, or would be created as, a data stream. */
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
        ObjectInfo self = objects.get(path);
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
            ObjectInfo info = objects.get(parent);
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
        if (abstraction instanceof DataStream stream && stream.rolloverOnWrite()) {
            // The first write rolls the stream over, to a new backing index created from the current template.
            if (MetadataIndexTemplateService.findV2Template(project, stream.getName(), false) != null) {
                try {
                    return fromComposableTemplate(project, stream.getEffectiveIndexTemplate(project), stream.getName());
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        Index writeIndex = abstraction.getWriteIndex();
        if (writeIndex == null) {
            return null;
        }
        IndexMetadata index = project.index(writeIndex);
        MappingMetadata mapping = index == null ? null : index.mapping();
        Map<String, Object> source = mapping == null ? Map.of() : mapping.sourceAsMap();
        boolean dataStream = abstraction.isDataStreamRelated() || abstraction.getParentDataStream() != null;
        return fromMapping(source, dataStream);
    }

    private static IntoDestinationMapping fromComposableTemplate(ProjectMetadata project, String templateName, String destination) {
        return fromComposableTemplate(project, project.templatesV2().get(templateName), destination);
    }

    private static IntoDestinationMapping fromComposableTemplate(
        ProjectMetadata project,
        ComposableIndexTemplate template,
        String destination
    ) {
        Map<String, Object> merged = new HashMap<>();
        for (CompressedXContent mapping : MetadataIndexTemplateService.collectMappings(
            template,
            project.componentTemplates(),
            destination
        )) {
            deepMerge(merged, parse(mapping));
        }
        boolean dataStream = template.getDataStreamTemplate() != null;
        if (dataStream) {
            // collectMappings only adds the default @timestamp for a backing index name, which a missing destination is not.
            addDefaultTimestamp(merged);
        }
        return fromMapping(merged, dataStream);
    }

    private static IntoDestinationMapping fromLegacyTemplates(List<IndexTemplateMetadata> templatesByDescendingOrder) {
        Map<String, Object> merged = new HashMap<>();
        // Apply the lowest order first, so that a higher order template wins, as when the index is created.
        for (IndexTemplateMetadata template : templatesByDescendingOrder.reversed()) {
            if (template.mappings() != null) {
                deepMerge(merged, parse(template.mappings()));
            }
        }
        return fromMapping(merged, false);
    }

    @SuppressWarnings("unchecked")
    private static void addDefaultTimestamp(Map<String, Object> mapping) {
        Map<String, Object> properties = (Map<String, Object>) mapping.computeIfAbsent(PROPERTIES, k -> new HashMap<>());
        properties.putIfAbsent(DataStreamTimestampFieldMapper.DEFAULT_PATH, Map.of(TYPE, "date"));
    }

    /**
     * Parses a template mapping, which is wrapped in its {@code _doc} type. Its dotted field names are expanded into objects,
     * as the mapper does, so that two templates naming the same field in different ways merge into one.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> parse(CompressedXContent mapping) {
        Map<String, Object> parsed = XContentHelper.convertToMap(mapping.uncompressed(), true, XContentType.JSON).v2();
        if (parsed.size() == 1 && parsed.get(DOC_TYPE) instanceof Map<?, ?> unwrapped) {
            parsed = (Map<String, Object>) unwrapped;
        }
        return expandDottedNames(parsed, true);
    }

    /**
     * Rewrites a {@code properties} entry {@code "a.b": def} of {@code object} into {@code "a": {"properties": {"b": def}}},
     * recursively. Under {@code subobjects: false} or a passthrough object a dotted name is a plain field name, so it stays.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> expandDottedNames(Map<String, Object> object, boolean parentSubobjects) {
        boolean subobjects = parentSubobjects
            && isFalse(object.get("subobjects")) == false
            && PASSTHROUGH.equals(object.get(TYPE)) == false;
        Map<String, Object> result = new HashMap<>(object);
        if (object.get(PROPERTIES) instanceof Map<?, ?> properties) {
            Map<String, Object> expanded = new HashMap<>();
            for (Map.Entry<String, Object> entry : ((Map<String, Object>) properties).entrySet()) {
                Object definition = entry.getValue();
                if (definition instanceof Map<?, ?> map && isObjectDefinition(map)) {
                    definition = expandDottedNames((Map<String, Object>) map, subobjects);
                }
                putExpanded(expanded, entry.getKey(), definition, subobjects);
            }
            result.put(PROPERTIES, expanded);
        }
        return result;
    }

    private static void putExpanded(Map<String, Object> properties, String name, Object definition, boolean subobjects) {
        int dot = name.indexOf('.');
        if (subobjects == false || dot < 0) {
            properties.merge(name, definition, IntoDestinationMapping::mergeField);
            return;
        }
        Map<String, Object> inner = new HashMap<>();
        putExpanded(inner, name.substring(dot + 1), definition, true);
        properties.merge(name.substring(0, dot), Map.of(PROPERTIES, inner), IntoDestinationMapping::mergeField);
    }

    /**
     * Overlays the object mapping {@code overlay} onto {@code target}, as the mapper composes templates: objects merge
     * recursively, field by field, and a leaf field's definition replaces the earlier one in full.
     */
    @SuppressWarnings("unchecked")
    private static void deepMerge(Map<String, Object> target, Map<String, Object> overlay) {
        for (Map.Entry<String, Object> entry : overlay.entrySet()) {
            if (PROPERTIES.equals(entry.getKey())
                && target.get(PROPERTIES) instanceof Map<?, ?> existing
                && entry.getValue() instanceof Map<?, ?> added) {
                Map<String, Object> properties = new HashMap<>((Map<String, Object>) existing);
                ((Map<String, Object>) added).forEach(
                    (name, definition) -> properties.merge(name, definition, IntoDestinationMapping::mergeField)
                );
                target.put(PROPERTIES, properties);
            } else if (RUNTIME.equals(entry.getKey())
                && target.get(RUNTIME) instanceof Map<?, ?> existing
                && entry.getValue() instanceof Map<?, ?> added) {
                    Map<String, Object> runtime = new HashMap<>((Map<String, Object>) existing);
                    runtime.putAll((Map<String, Object>) added);
                    target.put(RUNTIME, runtime);
                } else {
                    target.put(entry.getKey(), entry.getValue());
                }
        }
    }

    /**
     * Merges two definitions of one field as {@code MapperService} merges them when it creates an index. Two objects keep the
     * {@code properties} of the earlier one, and its {@code subobjects}, which affects the whole subtree, and the later one
     * overrides everything else, such as {@code dynamic}. Any other pair is replaced by the later definition.
     */
    @SuppressWarnings("unchecked")
    private static Object mergeField(Object existing, Object added) {
        if (isObjectDefinition(existing) && isObjectDefinition(added)) {
            Map<String, Object> earlier = (Map<String, Object>) existing;
            Map<String, Object> merged = new HashMap<>();
            if (earlier.get(PROPERTIES) instanceof Map<?, ?> properties) {
                merged.put(PROPERTIES, new HashMap<>((Map<String, Object>) properties));
            }
            if (earlier.containsKey(SUBOBJECTS)) {
                merged.put(SUBOBJECTS, earlier.get(SUBOBJECTS));
            }
            deepMerge(merged, (Map<String, Object>) added);
            return merged;
        }
        return added;
    }

    private static boolean isObjectDefinition(Object definition) {
        return definition instanceof Map<?, ?> map && (map.get(TYPE) == null || OBJECT_TYPES.contains(map.get(TYPE).toString()));
    }

    private static boolean isFalse(Object setting) {
        return Boolean.FALSE.equals(setting) || "false".equals(setting);
    }

    /** Flattens a mapping into the collections of an {@link IntoDestinationMapping}. */
    private static final class Walk {
        final Map<String, MappedField> fields = new LinkedHashMap<>();
        final Set<String> multiFields = new HashSet<>();
        final Map<String, ObjectInfo> objects = new HashMap<>();
        final Set<String> runtimeFields = new HashSet<>();

        @SuppressWarnings("unchecked")
        void object(String path, Map<String, Object> object, ObjectInfo enclosing, boolean passthrough) {
            Object dynamicSetting = object.get("dynamic");
            ObjectInfo info = new ObjectInfo(
                dynamicSetting == null ? enclosing.dynamic() : Dynamic.parse(dynamicSetting),
                enclosing.enabled() && isFalse(object.get("enabled")) == false,
                enclosing.subobjects() && isFalse(object.get("subobjects")) == false && passthrough == false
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
            fields.put(path, new MappedField(type.toString(), field));
            if (field.get("fields") instanceof Map<?, ?> subFields) {
                for (String subField : ((Map<String, Object>) subFields).keySet()) {
                    multiFields.add(path + "." + subField);
                }
            }
        }
    }
}
