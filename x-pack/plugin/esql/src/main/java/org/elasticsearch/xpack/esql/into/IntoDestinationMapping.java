/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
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
 * An existing index, alias or data stream resolves to the mapping of its write index. A name that does not exist yet
 * resolves to the mappings of the index template that would create it, since that is what the first write applies.
 *
 * @param fields      every mapped leaf field, keyed by its full dotted path
 * @param multiFields the paths of multi-fields ({@code fields} of a leaf), which a document can never set directly
 * @param objects     the effective {@code dynamic} of every object path, with the root under {@code ""}
 * @param dataStream  whether the destination is, or would be created as, a data stream
 */
public record IntoDestinationMapping(
    Map<String, MappedField> fields,
    Set<String> multiFields,
    Map<String, Dynamic> objects,
    boolean dataStream
) {

    /** The root object's path in {@link #objects}. */
    private static final String ROOT = "";
    private static final String PROPERTIES = "properties";
    private static final String TYPE = "type";
    private static final String DOC_TYPE = "_doc";
    private static final Set<String> OBJECT_TYPES = Set.of("object", "nested", "passthrough");

    /** A mapped leaf field: its {@code type} and the rest of its definition, for parameters such as {@code format}. */
    public record MappedField(String type, Map<String, Object> params) {}

    /** The {@code dynamic} setting of an object, which decides what happens to a field the mapping does not know. */
    public enum Dynamic {
        TRUE,
        FALSE,
        STRICT,
        RUNTIME;

        static Dynamic parse(Object value) {
            return switch (value.toString().toLowerCase(Locale.ROOT)) {
                case "true" -> TRUE;
                case "false" -> FALSE;
                case "strict" -> STRICT;
                case "runtime" -> RUNTIME;
                default -> throw new IllegalArgumentException("unknown dynamic setting [" + value + "]");
            };
        }
    }

    public IntoDestinationMapping {
        fields = Map.copyOf(fields);
        multiFields = Set.copyOf(multiFields);
        objects = Map.copyOf(objects);
    }

    /**
     * Resolves the mapping {@code destinationExpression} writes against, or {@code null} when it cannot be known in advance:
     * an alias without a write index, or a missing name no template matches, which is created with a default dynamic mapping.
     */
    @Nullable
    public static IntoDestinationMapping resolve(ProjectMetadata project, String destinationExpression) {
        String destination = IndexNameExpressionResolver.resolveDateMathExpression(destinationExpression);
        IndexAbstraction abstraction = project.getIndicesLookup().get(destination);
        if (abstraction != null) {
            return fromExistingIndex(project, abstraction);
        }
        String v2Template = MetadataIndexTemplateService.findV2Template(project, destination, false);
        if (v2Template != null) {
            return fromComposableTemplate(project, v2Template, destination);
        }
        List<IndexTemplateMetadata> v1Templates = MetadataIndexTemplateService.findV1Templates(project, destination, false);
        if (v1Templates.isEmpty() == false) {
            return fromLegacyTemplates(v1Templates);
        }
        return null;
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

    /**
     * The {@code dynamic} that applies to an unmapped field at {@code path}: that of its nearest mapped parent object.
     * A missing intermediate object would itself be created dynamically under that same setting.
     */
    public Dynamic dynamicFor(String path) {
        for (String parent = parentOf(path); parent != null; parent = parentOf(parent)) {
            Dynamic dynamic = objects.get(parent);
            if (dynamic != null) {
                return dynamic;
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
    private static IntoDestinationMapping fromExistingIndex(ProjectMetadata project, IndexAbstraction abstraction) {
        Index writeIndex = abstraction.getWriteIndex();
        if (writeIndex == null) {
            return null;
        }
        IndexMetadata index = project.index(writeIndex);
        MappingMetadata mapping = index == null ? null : index.mapping();
        Map<String, Object> source = mapping == null ? Map.of() : mapping.sourceAsMap();
        boolean dataStream = abstraction.isDataStreamRelated() || abstraction.getParentDataStream() != null;
        return flatten(source, dataStream);
    }

    private static IntoDestinationMapping fromComposableTemplate(ProjectMetadata project, String templateName, String destination) {
        ComposableIndexTemplate template = project.templatesV2().get(templateName);
        Map<String, Object> merged = new HashMap<>();
        for (CompressedXContent mapping : MetadataIndexTemplateService.collectMappings(project, templateName, destination)) {
            deepMerge(merged, parse(mapping));
        }
        boolean dataStream = template.getDataStreamTemplate() != null;
        if (dataStream) {
            // collectMappings only adds the default @timestamp for a backing index name, which a missing destination is not.
            addDefaultTimestamp(merged);
        }
        return flatten(merged, dataStream);
    }

    private static IntoDestinationMapping fromLegacyTemplates(List<IndexTemplateMetadata> templatesByDescendingOrder) {
        Map<String, Object> merged = new HashMap<>();
        // Apply the lowest order first, so that a higher order template wins, as when the index is created.
        for (IndexTemplateMetadata template : templatesByDescendingOrder.reversed()) {
            if (template.mappings() != null) {
                deepMerge(merged, parse(template.mappings()));
            }
        }
        return flatten(merged, false);
    }

    @SuppressWarnings("unchecked")
    private static void addDefaultTimestamp(Map<String, Object> mapping) {
        Map<String, Object> properties = (Map<String, Object>) mapping.computeIfAbsent(PROPERTIES, k -> new HashMap<>());
        properties.putIfAbsent(DataStreamTimestampFieldMapper.DEFAULT_PATH, Map.of(TYPE, "date"));
    }

    /** Parses a template mapping, which is wrapped in its {@code _doc} type. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> parse(CompressedXContent mapping) {
        Map<String, Object> parsed = XContentHelper.convertToMap(mapping.uncompressed(), true, XContentType.JSON).v2();
        if (parsed.size() == 1 && parsed.get(DOC_TYPE) instanceof Map<?, ?> unwrapped) {
            return (Map<String, Object>) unwrapped;
        }
        return parsed;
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
            } else {
                target.put(entry.getKey(), entry.getValue());
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Object mergeField(Object existing, Object added) {
        if (isObjectDefinition(existing) && isObjectDefinition(added)) {
            Map<String, Object> merged = new HashMap<>((Map<String, Object>) existing);
            deepMerge(merged, (Map<String, Object>) added);
            return merged;
        }
        return added;
    }

    private static boolean isObjectDefinition(Object definition) {
        return definition instanceof Map<?, ?> map && (map.get(TYPE) == null || OBJECT_TYPES.contains(map.get(TYPE).toString()));
    }

    private static IntoDestinationMapping flatten(Map<String, Object> root, boolean dataStream) {
        Map<String, MappedField> fields = new LinkedHashMap<>();
        Set<String> multiFields = new HashSet<>();
        Map<String, Dynamic> objects = new HashMap<>();
        walkObject(ROOT, root, Dynamic.TRUE, fields, multiFields, objects);
        return new IntoDestinationMapping(fields, multiFields, objects, dataStream);
    }

    @SuppressWarnings("unchecked")
    private static void walkObject(
        String path,
        Map<String, Object> object,
        Dynamic inherited,
        Map<String, MappedField> fields,
        Set<String> multiFields,
        Map<String, Dynamic> objects
    ) {
        Object dynamicSetting = object.get("dynamic");
        Dynamic dynamic = dynamicSetting == null ? inherited : Dynamic.parse(dynamicSetting);
        if (Boolean.FALSE.equals(object.get("enabled")) || "false".equals(object.get("enabled"))) {
            // A disabled object keeps whatever it is given in _source without parsing it, so it accepts any field.
            dynamic = Dynamic.TRUE;
        }
        objects.put(path, dynamic);
        if (object.get(PROPERTIES) instanceof Map<?, ?> properties) {
            for (Map.Entry<String, Object> entry : ((Map<String, Object>) properties).entrySet()) {
                String childPath = path.isEmpty() ? entry.getKey() : path + "." + entry.getKey();
                Map<String, Object> child = (Map<String, Object>) entry.getValue();
                walkField(childPath, child, dynamic, fields, multiFields, objects);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void walkField(
        String path,
        Map<String, Object> field,
        Dynamic inherited,
        Map<String, MappedField> fields,
        Set<String> multiFields,
        Map<String, Dynamic> objects
    ) {
        Object type = field.get(TYPE);
        if (type == null || OBJECT_TYPES.contains(type.toString())) {
            walkObject(path, field, inherited, fields, multiFields, objects);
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
