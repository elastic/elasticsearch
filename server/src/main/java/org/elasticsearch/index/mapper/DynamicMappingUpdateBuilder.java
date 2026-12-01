/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MapperService.MergeReason;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Collects the dynamic changes to the mappings that parsing a document requires, and makes the {@link DynamicMappingUpdate} from them
 * once parsing is finished.
 * <p>
 * All the {@link DocumentParserContext}s of a document share one instance, so that the changes are collected whatever level of the
 * document they are made at.
 */
final class DynamicMappingUpdateBuilder {

    private final Map<String, List<Mapper.Builder>> mappers = new HashMap<>();
    private final Map<String, ObjectMapper.Builder> objectMappers = new HashMap<>();
    private final Map<String, Mapper> builtMappers = new HashMap<>();
    private final Map<String, List<RuntimeField>> runtimeFields = new HashMap<>();
    private final Set<String> addedPaths = new HashSet<>();
    private final Set<String> updatedPaths = new HashSet<>();
    private final CachedBuilders cachedBuilders;
    private int mappersSize = 0;

    DynamicMappingUpdateBuilder(Function<Map<String, Object>, MappingBuilder> mappingBuilder) {
        this.cachedBuilders = new CachedBuilders(mappingBuilder);
    }

    /**
     * Adds a mapper builder that was dynamically created while parsing.
     *
     * @param builder  the builder for the new dynamic mapper
     * @param fullPath the full dotted path of the mapper
     * @param context  the context that is parsing the document, which ignores the field if it is over a limit
     * @return {@code true} if the mapper could be created, {@code false} if it has been ignored due to a limit
     * @throws IllegalArgumentException if the object depth limit has been exceeded
     */
    boolean addMapper(Mapper.Builder builder, String fullPath, DocumentParserContext context) {
        return addMapper(builder, fullPath, context, false);
    }

    private boolean addMapper(Mapper.Builder builder, String fullPath, DocumentParserContext context, boolean isUpdate) {
        ParseFieldLimits parseFieldLimits = context.parseFieldLimits();
        MappingLookup mappingLookup = context.mappingLookup();
        // eagerly check object depth limit here to avoid stack overflow errors
        if (builder instanceof ObjectMapper.Builder) {
            parseFieldLimits.checkObjectDepth(fullPath);
        }

        // eagerly check field name limit here to avoid OOM errors
        // only check fields that are not already mapped or tracked in order to avoid hitting field limit too early via double-counting
        // note that existing fields can also receive dynamic mapping updates (e.g. constant_keyword to fix the value)
        if (mappingLookup.getMapper(fullPath) == null
            && mappingLookup.objectMappers().containsKey(fullPath) == false
            && mappers.containsKey(fullPath) == false) {
            int mapperSize = builder.getTotalFieldsCount();
            if (parseFieldLimits.decrementTotalFieldsIfPossible(mapperSize) == false) {
                try {
                    FallbackPostMapper.capture(context, fullPath, FallbackPostMapper.Reason.FIELD_LIMIT_EXCEEDED);
                } catch (IOException e) {
                    throw new IllegalArgumentException("failed to parse field [" + fullPath + " ]", e);
                }
                context.addIgnoredField(fullPath);
                return false;
            }
            mappersSize += mapperSize;

            if (context.indexSettings().isIgnoreDynamicFieldNamesBeyondLimit()
                && builder.leafName().length() > context.indexSettings().getMappingFieldNameLengthLimit()) {
                try {
                    FallbackPostMapper.capture(context, fullPath, FallbackPostMapper.Reason.FIELD_NAME_TOO_LONG);
                } catch (IOException e) {
                    throw new IllegalArgumentException("failed to parse field [" + fullPath + "]", e);
                }
                context.addIgnoredField(fullPath);
                return false;
            }
        }
        if (builder instanceof ObjectMapper.Builder objectBuilder) {
            objectMappers.put(fullPath, objectBuilder);
            // dynamic object mapper builders may have been obtained from applying a dynamic template, in which case their definition
            // may contain sub-fields as well as sub-objects that need to be added to the mappings
            for (Mapper.Builder childBuilder : objectBuilder.mappersBuilders) {
                String childFullPath = fullPath.isEmpty() ? childBuilder.leafName() : fullPath + "." + childBuilder.leafName();
                // we could potentially skip the step of adding these to the dynamic mappers, because their parent is already added to
                // that list, and what is important is that all of the intermediate objects are added to the dynamic object mappers so that
                // they can be looked up once sub-fields need to be added to them. For simplicity, we treat these like any other object
                addMapper(childBuilder, childFullPath, context, false);
            }
        }

        // TODO we may want to stop adding object mappers to the dynamic mappers list: most times they will be mapped when parsing their
        // sub-fields (see ObjectMapper.Builder#addDynamic), which causes extra work as the two variants of the same object field
        // will be merged together when creating the final dynamic update. The only cases where object fields need extra treatment are
        // dynamically mapped objects when the incoming document defines no sub-fields in them:
        // 1) by default, they would be empty containers in the mappings, is it then important to map them?
        // 2) they can be the result of applying a dynamic template which may define sub-fields or set dynamic, enabled or subobjects.
        (isUpdate ? updatedPaths : addedPaths).add(fullPath);
        mappers.computeIfAbsent(fullPath, k -> new ArrayList<>()).add(builder);
        return true;
    }

    /**
     * Updates the mapping of a field that already exists, and adds the change to the update.
     * <p>
     * If the field is a multi-field, then the update also contains the parent.
     *
     * @param fullPath the full dotted path of the existing field
     * @param update   lambda to make changes to the mapper's Builder
     * @return the updated Builder
     * @throws IllegalArgumentException if there is no field mapped at {@code fullPath}
     */
    Mapper.Builder updateMapping(String fullPath, Consumer<Mapper.Builder> update, DocumentParserContext context) {
        MappingLookup mappingLookup = context.mappingLookup();
        // First check to see if the Builder has already been added dynamically during
        // the current parse context, for example if it was added by a dynamic template
        Mapper.Builder pending = findPendingFieldBuilder(fullPath);
        if (pending != null) {
            update.accept(pending);
            return pending;
        }
        String registeredPath = mappingLookup.isMultiField(fullPath) ? mappingLookup.parentField(fullPath) : fullPath;
        Map<String, Mapper.Builder> stored = cachedBuilders.fieldBuilders(mappingLookup, registeredPath);
        Mapper.Builder builder = stored.get(fullPath);
        if (builder == null) {
            throw new IllegalArgumentException("cannot update the mapping of [" + fullPath + "], which is not a mapped field");
        }
        // run the update before registering - updates may throw exceptions on bad data, for
        // example documents with multiple dense_vector fields of different lengths.
        update.accept(builder);
        addMapper(stored.get(registeredPath), registeredPath, context, true);
        return builder;
    }

    /**
     * If a field {@code fullPath} has already been dynamically added while parsing this document,
     * locate and return its Builder, otherwise return {@code null}
     */
    private Mapper.Builder findPendingFieldBuilder(String fullPath) {
        int lastDot = fullPath.lastIndexOf('.');
        // the field itself, or the parent that has it as a multi-field
        for (String registeredPath : lastDot < 0 ? List.of(fullPath) : List.of(fullPath, fullPath.substring(0, lastDot))) {
            List<Mapper.Builder> registered = mappers.get(registeredPath);
            if (registered == null) {
                continue;
            }
            for (int i = registered.size() - 1; i >= 0; i--) {
                if (registered.get(i) instanceof FieldMapper.Builder fieldBuilder) {
                    String parentPath = registeredPath.length() == fieldBuilder.leafName().length()
                        ? null
                        : registeredPath.substring(0, registeredPath.length() - fieldBuilder.leafName().length() - 1);
                    Mapper.Builder[] found = new Mapper.Builder[1];
                    fieldBuilder.collectFieldBuilders(parentPath, (path, builder) -> {
                        if (path.equals(fullPath)) {
                            found[0] = builder;
                        }
                    });
                    if (found[0] != null) {
                        return found[0];
                    }
                }
            }
        }
        return null;
    }

    /**
     * Adds a mapper builder and caches the mapper that it builds. If {@code preBuiltMapper} is provided, it is used directly instead of
     * building from the builder, avoiding a redundant build when the caller has already built the mapper (e.g. to check its type before
     * deciding to add it).
     *
     * @return the mapper, or null if a limit was exceeded
     */
    @Nullable
    Mapper getMapper(
        Mapper.Builder builder,
        @Nullable Mapper preBuiltMapper,
        MapperBuilderContext builderContext,
        DocumentParserContext context
    ) {
        String fullPath = builderContext.buildFullName(builder.leafName());
        Mapper existing = builtMappers.get(fullPath);
        if (existing != null) {
            return existing;
        }
        if (addMapper(builder, fullPath, context) == false) {
            return null;
        }
        Mapper mapper = preBuiltMapper;
        if (mapper == null) {
            builder.normalize(builderContext);
            mapper = builder.build(builderContext);
        }
        builtMappers.put(fullPath, mapper);
        return mapper;
    }

    /**
     * Replaces the mapper builders that were added for a path.
     */
    void replaceMappers(String path, List<Mapper.Builder> builders, DocumentParserContext context) {
        mappers.remove(path);
        addedPaths.remove(path);
        updatedPaths.remove(path);
        for (Mapper.Builder builder : builders) {
            addMapper(builder, path, context);
        }
    }

    /**
     * Adds a runtime field that was dynamically created while parsing. The same set holds the new indexed and the new runtime fields,
     * because for dynamic mappings, a new field can be either mapped as runtime or indexed, but never both.
     *
     * @return {@code true} if the runtime field was added, {@code false} if it has been ignored due to the field limit
     */
    boolean addRuntimeField(RuntimeField runtimeField, DocumentParserContext context) {
        if (runtimeFields.containsKey(runtimeField.name()) == false) {
            if (context.parseFieldLimits().decrementTotalFieldsIfPossible(1) == false) {
                context.addIgnoredField(runtimeField.name());
                return false;
            }
        }
        addedPaths.add(runtimeField.name());
        runtimeFields.computeIfAbsent(runtimeField.name(), k -> new ArrayList<>(1)).add(runtimeField);
        return true;
    }

    /*
     * Returns an approximation of the number of dynamically mapped fields and runtime fields that will be added to the mapping.
     * This is to validate early and to fail fast during document parsing.
     * There will be another authoritative (but more expensive) validation step when making the actual update mapping request.
     * During the mapping update, the actual number fields is determined by counting the total number of fields of the merged mapping.
     * Therefore, both over-counting and under-counting here is not critical.
     * However, in order for users to get to the field limit, we should try to be as close as possible to the actual field count.
     * If we under-count fields here, we may only know that we exceed the field limit during the mapping update.
     * This can happen when merging the mappers for the same field results in a mapper with a larger size than the individual mappers.
     * This leads to document rejection instead of ignoring fields above the limit
     * if ignore_dynamic_beyond_limit is configured for the index.
     * If we over-count the fields (for example by counting all mappers with the same name),
     * we may reject fields earlier than necessary and before actually hitting the field limit.
     */
    int newFieldsSize() {
        return mappersSize + runtimeFields.size();
    }

    boolean hasMappers() {
        return mappers.isEmpty() == false;
    }

    boolean hasMappersOrRuntimeFields() {
        return hasMappers() || runtimeFields.isEmpty() == false;
    }

    List<Mapper.Builder> allMappers() {
        return mappers.values().stream().flatMap(List::stream).toList();
    }

    @Nullable
    List<Mapper.Builder> mappers(String path) {
        return mappers.get(path);
    }

    void forEachMapper(BiConsumer<String, Mapper.Builder> consumer) {
        for (var entry : mappers.entrySet()) {
            for (var builder : entry.getValue()) {
                consumer.accept(entry.getKey(), builder);
            }
        }
    }

    /**
     * Gets an object mapper builder that has been dynamically added, by its full dotted name.
     */
    @Nullable
    ObjectMapper.Builder objectBuilder(String path) {
        return objectMappers.get(path);
    }

    List<RuntimeField> allRuntimeFields() {
        return runtimeFields.values().stream().flatMap(List::stream).toList();
    }

    /**
     * Makes the update from the changes that have been added, once parsing the document is finished.
     *
     * @return the update, or {@code null} if the document needs none
     */
    @Nullable
    DynamicMappingUpdate build(DocumentParserContext context) {
        if (hasMappersOrRuntimeFields() == false) {
            return null;
        }
        RootObjectMapper.Builder rootBuilder = context.updateRoot();
        forEachMapper((fullPath, builder) -> rootBuilder.addDynamic(fullPath, null, builder, context));

        for (RuntimeField runtimeField : allRuntimeFields()) {
            rootBuilder.addRuntimeField(runtimeField);
        }
        MappingBuilder mappingBuilder = new MappingBuilder(rootBuilder, Map.of(), null);
        mappingBuilder.normalize(MergeReason.MAPPING_AUTO_UPDATE);
        return new DynamicMappingUpdate(mappingBuilder.toCompressedXContent(), addedPaths, updatedPaths);
    }

    /**
     * Lazily computed Builders for the fields of the current set of Mappings, used by {@link DynamicMappingUpdateBuilder#updateMapping}.
     * The source is decoded once, and for each field only the part of it that leads to the field is parsed. The builders are kept
     * so that later updates of the same field see the same instances.
     */
    static final class CachedBuilders {

        // Don't clone and re-parse runtime fields or dynamic_templates - they don't form part
        // of a dynamic update and including them just wastes CPU cycles
        private static final Set<String> IGNORED_ROOT_PARAMS = Set.of("runtime", "dynamic_templates");

        private final Map<String, Mapper.Builder> fieldBuilders = new HashMap<>();
        private final Function<Map<String, Object>, MappingBuilder> mappingBuilder;
        // decoded once, as decoding the whole source for each field would be costly when many fields are updated
        private Map<String, Object> decodedRoot;

        CachedBuilders(Function<Map<String, Object>, MappingBuilder> mappingBuilder) {
            this.mappingBuilder = mappingBuilder;
        }

        Map<String, Mapper.Builder> fieldBuilders(MappingLookup mappingLookup, String fieldPath) {
            if (fieldBuilders.containsKey(fieldPath) == false) {
                if (decodedRoot == null) {
                    CompressedXContent source = mappingLookup.mappingSource();
                    if (source == null) {
                        throw new IllegalStateException("the source of the mapping is not available to update a field of it");
                    }
                    decodedRoot = unwrapRoot(MappingParser.convertToMap(source));
                }
                mappingBuilder.apply(copyOfPathTo(fieldPath, null, decodedRoot))
                    .collectFieldBuilders(MergeReason.MAPPING_RECOVERY, fieldBuilders::putIfAbsent);
            }
            return fieldBuilders;
        }

        // a stored mapping is wrapped in its type name, which is not always _doc
        @SuppressWarnings("unchecked")
        private static Map<String, Object> unwrapRoot(Map<String, Object> decodedMapping) {
            if (decodedMapping.size() == 1 && decodedMapping.values().iterator().next() instanceof Map<?, ?> root) {
                return (Map<String, Object>) root;
            }
            throw new IllegalStateException("expected the stored mapping to be wrapped in its type name");
        }

        /**
         * Clones the Map for a specific mapping field so that it can be parsed destructively to a Builder.
         * <p>
         * Relevant parent Maps are also copied - outer objects or nested fields, leaf fields if the desired
         * Builder is a multi-field, pass-through holders, etc.
         *
         * @param fieldPath         the full path of the field to be parsed
         * @param currentPosition   the path of the current position in the tree, or null if at the root
         * @param mappings          the mappings
         */
        @SuppressWarnings("unchecked")
        static Map<String, Object> copyOfPathTo(String fieldPath, @Nullable String currentPosition, Map<String, Object> mappings) {
            Map<String, Object> copy = new LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : mappings.entrySet()) {
                if (currentPosition == null && IGNORED_ROOT_PARAMS.contains(entry.getKey())) {
                    continue;
                }
                if (entry.getKey().equals("properties") && entry.getValue() instanceof Map) {
                    copy.put(entry.getKey(), propertiesOnTheWayTo(fieldPath, currentPosition, (Map<String, Object>) entry.getValue()));
                } else {
                    copy.put(entry.getKey(), deepCopy(entry.getValue()));
                }
            }
            return copy;
        }

        private static Map<String, Object> propertiesOnTheWayTo(
            String fieldPath,
            @Nullable String objectPath,
            Map<String, Object> properties
        ) {
            Map<String, Object> kept = new LinkedHashMap<>();
            String remaining = objectPath == null ? fieldPath : fieldPath.substring(objectPath.length() + 1);
            // a name can have dots in it if the object it is in has subobjects disabled, so each start of the path is looked up
            for (int dot = remaining.indexOf('.'); dot >= 0; dot = remaining.indexOf('.', dot + 1)) {
                keepProperty(remaining.substring(0, dot), fieldPath, objectPath, properties, kept);
            }
            keepProperty(remaining, fieldPath, objectPath, properties, kept);
            return kept;
        }

        @SuppressWarnings("unchecked")
        private static void keepProperty(
            String name,
            String fieldPath,
            @Nullable String objectPath,
            Map<String, Object> properties,
            Map<String, Object> kept
        ) {
            Object property = properties.get(name);
            if (property == null || kept.containsKey(name)) {
                return;
            }
            String propertyPath = objectPath == null ? name : objectPath + "." + name;
            boolean isParentObject = propertyPath.equals(fieldPath) == false && isObjectLike(property);
            kept.put(name, isParentObject ? copyOfPathTo(fieldPath, propertyPath, (Map<String, Object>) property) : deepCopy(property));
        }

        // an object has a type of object, nested or passthrough, or has no type but does have properties
        private static boolean isObjectLike(Object property) {
            if (property instanceof Map<?, ?> node) {
                Object type = node.get("type");
                if (type == null) {
                    return node.get("properties") instanceof Map;
                }
                return ObjectMapper.CONTENT_TYPE.equals(type)
                    || NestedObjectMapper.CONTENT_TYPE.equals(type)
                    || PassThroughObjectMapper.CONTENT_TYPE.equals(type);
            }
            return false;
        }

        @SuppressWarnings("unchecked")
        private static <T> T deepCopy(T value) {
            if (value instanceof Map<?, ?> map) {
                Map<Object, Object> copy = new LinkedHashMap<>();
                map.forEach((k, v) -> copy.put(k, deepCopy(v)));
                return (T) copy;
            }
            if (value instanceof List<?> list) {
                List<Object> copy = new ArrayList<>(list.size());
                list.forEach(v -> copy.add(deepCopy(v)));
                return (T) copy;
            }
            return value;
        }
    }
}
