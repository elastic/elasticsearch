/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.MapperService.MergeReason;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldSyntheticWriterHelper;
import org.elasticsearch.index.mapper.flattened.UnmappedSinkFieldMapper;
import org.elasticsearch.index.mapper.flattened.UnmappedSinkSyntheticFieldLoader;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

public class ObjectMapper extends Mapper {
    private static final Logger logger = LogManager.getLogger(ObjectMapper.class);
    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(ObjectMapper.class);
    public static final String CONTENT_TYPE = "object";
    static final String STORE_ARRAY_SOURCE_PARAM = "store_array_source";

    public enum Subobjects {
        ENABLED(Boolean.TRUE),
        DISABLED(Boolean.FALSE);

        private final Object printedValue;

        Subobjects(Object printedValue) {
            this.printedValue = printedValue;
        }

        public static Subobjects from(Object node) {
            if (node instanceof Boolean value) {
                return value ? Subobjects.ENABLED : Subobjects.DISABLED;
            }
            if (node instanceof String value) {
                if (value.equalsIgnoreCase("true")) {
                    return ENABLED;
                }
                if (value.equalsIgnoreCase("false")) {
                    return DISABLED;
                }
            }
            throw new ElasticsearchParseException("unknown subobjects value: " + node);
        }

        @Override
        public String toString() {
            return printedValue.toString();
        }
    }

    public static class Defaults {
        public static final boolean ENABLED = true;
        public static final Explicit<Subobjects> SUBOBJECTS = Explicit.implicit(Subobjects.ENABLED);
        public static final Explicit<Subobjects> SUBOBJECTS_COLUMNAR = Explicit.implicit(Subobjects.DISABLED);
        public static final Explicit<Boolean> STORE_ARRAY_SOURCE = Explicit.IMPLICIT_FALSE;
        public static final Dynamic DYNAMIC = Dynamic.TRUE;
    }

    public enum Dynamic {
        TRUE {
            @Override
            DynamicFieldsBuilder getDynamicFieldsBuilder() {
                return DynamicFieldsBuilder.DYNAMIC_TRUE;
            }
        },
        FALSE,
        STRICT,
        RUNTIME {
            @Override
            DynamicFieldsBuilder getDynamicFieldsBuilder() {
                return DynamicFieldsBuilder.DYNAMIC_RUNTIME;
            }
        },
        FLATTENED {
            @Override
            DynamicFieldsBuilder getDynamicFieldsBuilder() {
                return DynamicFieldsBuilder.DYNAMIC_FLATTENED;
            }
        };

        DynamicFieldsBuilder getDynamicFieldsBuilder() {
            throw new UnsupportedOperationException("Cannot create dynamic fields when dynamic is set to [" + this + "]");
        }

        /**
         * Get the root-level dynamic setting for a Mapping
         *
         * If no dynamic settings are explicitly configured, we default to {@link #TRUE}.
         */
        static Dynamic getRootDynamic(MappingLookup mappingLookup) {
            Dynamic rootDynamic = mappingLookup.getMapping().getRoot().dynamic;
            return rootDynamic != null ? rootDynamic : Defaults.DYNAMIC;
        }
    }

    public static class Builder extends Mapper.Builder {
        protected Explicit<Subobjects> subobjects;
        protected Explicit<Boolean> enabled = Explicit.IMPLICIT_TRUE;
        protected Optional<SourceKeepMode> sourceKeepMode = Optional.empty();
        protected Dynamic dynamic;
        protected final List<Mapper.Builder> mappersBuilders = new ArrayList<>();
        /**
         * Accumulates per-prefix settings captured during auto-flattening in strict columnar mode.
         * Populated by {@link #flattenBuildersIfNeeded} when {@link MapperBuilderContext#isStrictColumnar()} is true.
         * Read by {@link RootObjectMapper.Builder#build} to persist the entries so they survive round-trips.
         */
        protected final Map<String, PrefixProperties> prefixProperties = new HashMap<>();

        public Builder(String name) {
            this(name, Defaults.SUBOBJECTS);
        }

        public Builder(String name, Explicit<Subobjects> subobjects) {
            super(name);
            this.subobjects = subobjects;
        }

        public Builder enabled(boolean enabled) {
            this.enabled = Explicit.explicitBoolean(enabled);
            return this;
        }

        public Builder sourceKeepMode(SourceKeepMode sourceKeepMode) {
            this.sourceKeepMode = Optional.of(sourceKeepMode);
            return this;
        }

        public Builder dynamic(Dynamic dynamic) {
            this.dynamic = dynamic;
            return this;
        }

        public Builder add(Mapper.Builder builder) {
            mappersBuilders.add(builder);
            return this;
        }

        /**
         * Adds a dynamically created {@link Mapper.Builder} to this builder.
         *
         * @param name           the name of the Mapper, including object prefixes
         * @param prefix         the object prefix of this mapper
         * @param mapperBuilder  the builder to add
         * @param context        the DocumentParserContext in which the mapper has been built
         */
        public final void addDynamic(String name, String prefix, Mapper.Builder mapperBuilder, DocumentParserContext context) {
            // A name with no dots is for sure a leaf mapper of the current object.
            int firstDotIndex = name.indexOf('.');
            if (firstDotIndex < 0) {
                add(mapperBuilder);
                return;
            }
            if (subobjects.value() == Subobjects.DISABLED) {
                // With subobjects:false a dotted name is flattened into a leaf of the current object - except when it lives inside a
                // nested object. A nested field is a real document boundary, so a dynamic field inside it must be added inside the
                // nested mapper (e.g. 'obj.n.ndyn' must be added inside the nested 'obj.n'), not flattened to a leaf at this level.
                // We look for the shortest dotted prefix that is a nested object and recurse into it; if none is nested the field is
                // a plain flattened leaf. Adding it at the wrong level would propose the field at the wrong path, so re-parsing keeps
                // proposing the same dynamic update and the mapping never converges.
                for (int dot = firstDotIndex; dot >= 0; dot = name.indexOf('.', dot + 1)) {
                    String childFullName = prefix == null ? name.substring(0, dot) : prefix + "." + name.substring(0, dot);
                    if (context.mappingLookup().objectMappers().get(childFullName) instanceof NestedObjectMapper) {
                        Builder nestedBuilder = findObjectBuilder(childFullName, context);
                        nestedBuilder.addDynamic(name.substring(dot + 1), childFullName, mapperBuilder, context);
                        add(nestedBuilder);
                        return;
                    }
                }
                add(mapperBuilder);
                return;
            }
            // We strip off the first object path of the mapper name, load or create the relevant object mapper, and then recurse
            // down into it, passing the remainder of the mapper name. So for a mapper 'foo.bar.baz', we locate 'foo' and then call
            // addDynamic on it with the name 'bar.baz', and next call addDynamic on 'bar' with the name 'baz'.
            String immediateChild = name.substring(0, firstDotIndex);
            String immediateChildFullName = prefix == null ? immediateChild : prefix + "." + immediateChild;
            Builder parentBuilder = findObjectBuilder(immediateChildFullName, context);
            if (parentBuilder != null) {
                parentBuilder.addDynamic(name.substring(firstDotIndex + 1), immediateChildFullName, mapperBuilder, context);
                add(parentBuilder);
            } else {
                // Expected to find a matching parent object but got null.
                throw new IllegalStateException("Missing intermediate object " + immediateChildFullName);
            }
        }

        /**
         * @return a new builder with the same settings (subobjects, enabled, dynamic, sourceKeepMode) but no children
         */
        Builder newEmptyBuilder() {
            Builder builder = new Builder(leafName(), subobjects);
            builder.enabled = this.enabled;
            builder.dynamic = this.dynamic;
            builder.sourceKeepMode = this.sourceKeepMode;
            return builder;
        }

        public List<Mapper.Builder> getChildBuilders() {
            return mappersBuilders;
        }

        private static Builder findObjectBuilder(String fullName, DocumentParserContext context) {
            // does the object mapper already exist? if so, use that
            ObjectMapper objectMapper = context.mappingLookup().objectMappers().get(fullName);
            if (objectMapper != null) {
                return objectMapper.newBuilder(context.indexSettings().getIndexVersionCreated());
            }
            // has the object mapper been added as a dynamic update already?
            Builder dynamicBuilder = context.getDynamicObjectBuilder(fullName);
            if (dynamicBuilder != null) {
                return dynamicBuilder.newEmptyBuilder();
            }
            // no object mapper found
            return null;
        }

        /**
         * Descends into the children: an object contributes no field of its own.
         */
        @Override
        public void collectFieldBuilders(@Nullable String parentPath, BiConsumer<String, Mapper.Builder> consumer) {
            String fullPath = fullPath(parentPath);
            for (Mapper.Builder child : mappersBuilders) {
                child.collectFieldBuilders(fullPath, consumer);
            }
        }

        /**
         * The context this builder's children are normalized and built under
         */
        protected MapperBuilderContext childContext(MapperBuilderContext context) {
            return context.createChildContext(leafName(), dynamic);
        }

        /**
         * Merges duplicate children and flattens plain object children under {@code subobjects: false}
         */
        @Override
        public void normalize(MapperBuilderContext context) {
            MapperBuilderContext childContext = childContext(context);
            // Assuming all features are supported is safe here. Builders that went through a merge have no duplicates left, and the
            // duplicates added while building a dynamic mapping update are copies of the same object, so merging them changes nothing.
            // That update is merged again on the master, which checks the features the cluster supports.
            MapperMergeContext mergeContext = MapperMergeContext.fromBuilderContext(childContext, Long.MAX_VALUE, f -> true);
            // grandchild mappers are normalized under the settings of the child, so duplicate children are merged
            // first so that all grandchildren see the same settings
            mergeDuplicateChildren(mergeContext.withUnlimitedParseFieldLimitsBudget(childContext));
            for (Mapper.Builder child : mappersBuilders) {
                child.normalize(childContext);
            }
            Map<String, Mapper.Builder> dedupedBuilders = flattenBuildersIfNeeded(mappersBuilders, childContext, mergeContext);
            mappersBuilders.clear();
            mappersBuilders.addAll(dedupedBuilders.values());
        }

        // Merge duplicate children, using a LinkedHashMap to preserve declaration order.
        // Objects that are flattened away are not merged with each other, so they are keyed by identity.
        // TODO combine this with flattening - would be a breaking change as some broken mappings
        // that are currently accepted and silently fixed would be rejected
        private void mergeDuplicateChildren(MapperMergeContext dedupContext) {
            Map<Object, Mapper.Builder> merged = new LinkedHashMap<>();
            for (Mapper.Builder builder : mappersBuilders) {
                Object key = isFlattenedAway(builder) ? builder : builder.leafName();
                merged.merge(key, builder, (existing, duplicate) -> existing.mergeWith(duplicate, dedupContext));
            }
            mappersBuilders.clear();
            mappersBuilders.addAll(merged.values());
        }

        // Nested builders are a genuine document boundary and must survive subobjects:false rather than being flattened into
        // dotted leaves. Plain object builders have no internal existence and are flattened away.
        // NestedObjectMapper.Builder extends ObjectMapper.Builder, hence the explicit guard.
        private boolean isFlattenedAway(Mapper.Builder builder) {
            return subobjects.value() == Subobjects.DISABLED
                && builder instanceof ObjectMapper.Builder
                && builder instanceof NestedObjectMapper.Builder == false;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            toXContent(builder, params, null);
            return builder;
        }

        void toXContent(XContentBuilder builder, Params params, ToXContent custom) throws IOException {
            builder.startObject(leafName());
            if (mappersBuilders.isEmpty() && custom == null) {
                // only write the object content type if there are no properties, otherwise, it is automatically detected
                builder.field("type", CONTENT_TYPE);
            }
            if (dynamic != null) {
                builder.field("dynamic", dynamic.name().toLowerCase(Locale.ROOT));
            }
            if (enabled.value() != Defaults.ENABLED) {
                builder.field("enabled", enabled.value());
            }
            if (subobjects != null && subobjects.explicit()) {
                builder.field("subobjects", subobjects.value().printedValue);
            }
            if (sourceKeepMode.isPresent()) {
                builder.field("synthetic_source_keep", sourceKeepMode.get());
            }
            if (custom != null) {
                custom.toXContent(builder, params);
            }

            doXContent(builder, params);
            serializeChildren(builder, params);
            builder.endObject();
        }

        /**
         * Writes the children under {@code properties}, sorted by name, which keeps the serialized
         * mapping deterministic across nodes. A flattened child has a dotted name, which sorts the same way its full path does.
         */
        protected final void serializeChildren(XContentBuilder builder, Params params) throws IOException {
            List<Mapper.Builder> sortedChildren = mappersBuilders.stream()
                .filter(this::isSerializedAsProperty)
                .sorted(Comparator.comparing(Mapper.Builder::leafName))
                .toList();
            if (sortedChildren.isEmpty() == false) {
                builder.startObject("properties");
                for (Mapper.Builder child : sortedChildren) {
                    child.toXContent(builder, params);
                }
                builder.endObject();
            }
        }

        /**
         * Whether a child is written under {@code properties}. Metadata fields are written elsewhere, by the mapping.
         */
        protected boolean isSerializedAsProperty(Mapper.Builder child) {
            return child instanceof MetadataFieldMapper.Builder == false;
        }

        /**
         * Writes whatever a subclass adds after the settings common to all objects and before the children.
         */
        protected void doXContent(XContentBuilder builder, Params params) throws IOException {}

        /**
         * Builds the children of this builder. Requires that {@link #normalize} has already been applied to the tree. That is done
         * once, when the root is built.
         */
        protected final Map<String, Mapper> buildMappers(MapperBuilderContext childContext) {
            Map<String, Mapper> mappers = new HashMap<>();
            for (Mapper.Builder builder : mappersBuilders) {
                Mapper mapper = builder.build(childContext);
                mappers.put(mapper.leafName(), mapper);
            }
            return mappers;
        }

        @Override
        public Mapper.Builder mergeWith(Mapper.Builder incoming, MapperMergeContext parentContext) {
            if (incoming instanceof ObjectMapper.Builder incomingObj) {
                if (incoming instanceof NestedObjectMapper.Builder && this instanceof NestedObjectMapper.Builder == false) {
                    MapperErrors.throwNestedMappingConflictError(parentContext.getMapperBuilderContext().buildFullName(leafName()));
                }
                if (incoming instanceof PassThroughObjectMapper.Builder ptIncoming
                    && this instanceof PassThroughObjectMapper.Builder == false) {
                    // ObjectMapper -> PassThrough conversion: check eligibility
                    String fullPath = parentContext.getMapperBuilderContext().buildFullName(leafName());
                    if (this instanceof RootObjectMapper.Builder
                        || (this.subobjects != null && this.subobjects.explicit() && this.subobjects.value() != Subobjects.DISABLED)) {
                        MapperErrors.throwPassThroughMappingConflictError(fullPath);
                    }
                    PassThroughObjectMapper.Builder ptBuilder = new PassThroughObjectMapper.Builder(this);
                    MapperMergeContext childContext = parentContext.createChildContext(leafName(), this.dynamic);
                    ptBuilder.merge(ptIncoming, childContext, fullPath);
                    return ptBuilder;
                }
                MapperMergeContext childContext = parentContext.createChildContext(leafName(), this.dynamic);
                String fullPath = parentContext.getMapperBuilderContext().buildFullName(leafName());
                this.merge(incomingObj, childContext, fullPath);
                return this;
            }
            // Incoming is not an ObjectMapper - type conflict
            MapperErrors.throwObjectMappingConflictError(parentContext.getMapperBuilderContext().buildFullName(incoming.leafName()));
            return null; // unreachable
        }

        /**
         * Merges another builder's state into this one. Properties are merged according to the merge reason,
         * and child mappers are built from both sides then merged using the standard mapper merge logic.
         *
         * @param mergeWith the builder to merge with
         * @param objectMergeContext the merge context for this object level (not the parent)
         * @param fullPath the full path of this object, used for error messages
         */
        void merge(Builder mergeWith, MapperMergeContext objectMergeContext, String fullPath) {
            final MergeReason reason = objectMergeContext.getMapperBuilderContext().getMergeReason();

            if (mergeWith.enabled.explicit()) {
                if (reason == MergeReason.INDEX_TEMPLATE) {
                    this.enabled = mergeWith.enabled;
                } else if (this.enabled.value() != mergeWith.enabled.value()) {
                    throw new MapperException("the [enabled] parameter can't be updated for the object mapping [" + fullPath + "]");
                }
            }

            if (mergeWith.subobjects != null && mergeWith.subobjects.explicit()) {
                if (reason == MergeReason.INDEX_TEMPLATE) {
                    this.subobjects = mergeWith.subobjects;
                } else if (this.subobjects.value() != mergeWith.subobjects.value()) {
                    throw new MapperException("the [subobjects] parameter can't be updated for the object mapping [" + fullPath + "]");
                }
            }

            if (mergeWith.sourceKeepMode.isPresent()) {
                if (reason == MergeReason.INDEX_TEMPLATE) {
                    this.sourceKeepMode = mergeWith.sourceKeepMode;
                } else if (this.sourceKeepMode.isEmpty() || this.sourceKeepMode.get() != mergeWith.sourceKeepMode.get()) {
                    throw new MapperException(
                        "the [ "
                            + Mapper.SYNTHETIC_SOURCE_KEEP_PARAM
                            + " ] parameter can't be updated for the object mapping ["
                            + fullPath
                            + "]"
                    );
                }
            }

            if (mergeWith.dynamic != null) {
                this.dynamic = mergeWith.dynamic;
            }

            MapperBuilderContext builderContext = objectMergeContext.getMapperBuilderContext();
            // Ensure the context reflects the post-merge dynamic for correct flattening validation
            if (this.dynamic != null) {
                builderContext = builderContext.withDynamic(this.dynamic);
            }
            // When subobjects is disabled, ObjectMapper children must be eagerly flattened so that
            // their dotted field names align between existing and incoming builders during the merge.
            // We use this.subobjects (the merged value) for both sides.
            Map<String, Mapper.Builder> existingBuilders = flattenBuildersIfNeeded(
                this.mappersBuilders,
                builderContext,
                objectMergeContext
            );
            Map<String, Mapper.Builder> incomingBuilders = flattenBuildersIfNeeded(
                mergeWith.mappersBuilders,
                builderContext,
                objectMergeContext
            );
            Map<String, Mapper.Builder> merged = mergeChildMappers(existingBuilders, incomingBuilders, objectMergeContext);

            mappersBuilders.clear();
            mappersBuilders.addAll(merged.values());
        }

        /**
         * Converts a list of builders into a map keyed by leaf name, merging duplicates.
         * Duplicates arise when the same field appears via both object notation and dot notation
         * in a single mapping source. When this builder's subobjects setting is DISABLED, any
         * ObjectMapper children are eagerly flattened to dotted field names.
         */
        private Map<String, Mapper.Builder> flattenBuildersIfNeeded(
            List<Mapper.Builder> builders,
            MapperBuilderContext builderContext,
            MapperMergeContext mergeContext
        ) {
            // Intra-mapping duplicates use unlimited budget since they're from the same source
            MapperMergeContext dedupContext = mergeContext.withUnlimitedParseFieldLimitsBudget(builderContext);
            Map<String, Mapper.Builder> map = new HashMap<>();
            for (Mapper.Builder builder : builders) {
                if (isFlattenedAway(builder)) {
                    ((ObjectMapper.Builder) builder).asFlattenedFieldBuilders(
                        builderContext,
                        map,
                        new ContentPath(),
                        this.prefixProperties
                    );
                } else {
                    Mapper.Builder existing = map.get(builder.leafName());
                    if (existing != null) {
                        builder = existing.mergeWith(builder, dedupContext);
                    }
                    map.put(builder.leafName(), builder);
                }
            }
            return map;
        }

        /**
         * Flattens this ObjectMapper.Builder's children into the given map, renaming fields
         * with dotted paths reflecting the hierarchy. Works entirely at the builder level,
         * avoiding the need to build an intermediate ObjectMapper.
         *
         * @param parentContext the builder context of the parent object (used for full-path error messages)
         * @param result        the map to collect flattened field builders into
         * @param path          tracks the relative path for field renaming
         * @param collector     accumulates per-prefix settings in strict columnar mode;
         *                      must be the root builder's {@code prefixProperties} map so all entries
         *                      from the full nested hierarchy land in one place
         */
        private void asFlattenedFieldBuilders(
            MapperBuilderContext parentContext,
            Map<String, Mapper.Builder> result,
            ContentPath path,
            Map<String, PrefixProperties> collector
        ) {
            String fullName = parentContext.buildFullName(path.pathAsText(leafName()));
            ensureBuilderFlattenable(parentContext, fullName);
            if (parentContext.isStrictColumnar()) {
                if (dynamic != null) {
                    collector.merge(fullName, new PrefixProperties(dynamic, null, null), PrefixProperties::merge);
                }
                if (this instanceof PassThroughObjectMapper.Builder ptBuilder) {
                    collector.merge(fullName, new PrefixProperties(null, ptBuilder.priority, null), PrefixProperties::merge);
                }
                if (enabled.value() == false) {
                    // Capture the disabled prefix and skip all children — the entire subtree is
                    // treated as disabled at both mapping time (no leaf mappers created) and index
                    // time (resolveDynamic returns Dynamic.FALSE for any field under this prefix).
                    collector.merge(fullName, new PrefixProperties(null, null, Boolean.FALSE), PrefixProperties::merge);
                    return;
                }
            }
            // Merge together prefix properties collected from flattened objects
            prefixProperties.forEach((prefix, properties) -> collector.merge(prefix, properties, PrefixProperties::merge));
            path.add(leafName());
            for (Mapper.Builder childBuilder : mappersBuilders) {
                if (childBuilder instanceof NestedObjectMapper.Builder nestedBuilder) {
                    // A nested field is a document boundary, not a flattenable object: keep it as a child mapper,
                    // renaming it with the accumulated dotted prefix so it builds under its full path (e.g.
                    // a nested 'comments' inside object 'meta' becomes the nested field 'meta.comments').
                    nestedBuilder.setLeafName(path.pathAsText(nestedBuilder.leafName()));
                    result.put(nestedBuilder.leafName(), nestedBuilder);
                } else if (childBuilder instanceof ObjectMapper.Builder objectMapperBuilder) {
                    objectMapperBuilder.asFlattenedFieldBuilders(parentContext, result, path, collector);
                } else if (childBuilder instanceof FieldMapper.Builder fieldMapperBuilder) {
                    fieldMapperBuilder.setLeafName(path.pathAsText(fieldMapperBuilder.leafName()));
                    result.put(fieldMapperBuilder.leafName(), fieldMapperBuilder);
                }
            }
            path.remove();
        }

        private void ensureBuilderFlattenable(MapperBuilderContext context, String fullName) {
            // In strict columnar mode, objects with a different dynamic than the parent are allowed;
            // their declared dynamic is captured in prefixProperties for index-time resolution.
            if (dynamic != null && context.getDynamic() != dynamic && context.isStrictColumnar() == false) {
                throwAutoFlatteningException(
                    fullName,
                    "the value of [dynamic] ("
                        + dynamic
                        + ") is not compatible with the value from its parent context ("
                        + context.getDynamic()
                        + ")"
                );
            }
            if (sourceKeepMode.isPresent()) {
                throwAutoFlatteningException(
                    fullName,
                    "the value of [" + Mapper.SYNTHETIC_SOURCE_KEEP_PARAM + "] is [ " + sourceKeepMode.get() + " ]"
                );
            }
            // In strict columnar mode, enabled:false objects are allowed; the prefix is captured in
            // enabledByPrefix and the subtree is dropped at index time (same as dynamic:false).
            if (enabled.value() == false && context.isStrictColumnar() == false) {
                throwAutoFlatteningException(
                    fullName,
                    "the value of [enabled] is [false]; no fields with the prefix [" + fullName + "] are allowed"
                );
            }
            // A pass-through object records its priority in prefixProperties only at the columnar root; it cannot be
            // captured when auto-flattened elsewhere (a non-columnar subobjects:false root, or inside a nested scope), so
            // reject it there rather than silently dropping the pass-through behaviour.
            if (this instanceof PassThroughObjectMapper.Builder && context.isStrictColumnar() == false) {
                throwAutoFlatteningException(
                    fullName,
                    "the value of [type] is [passthrough], which is only supported at the root in columnar index modes"
                );
            }
            if (subobjects.explicit() && subobjects.value() == Subobjects.ENABLED) {
                throwAutoFlatteningException(fullName, "the value of [subobjects] is [true]");
            }
        }

        private static void throwAutoFlatteningException(String fullName, String reason) {
            throw new MapperParsingException(
                "Object mapper ["
                    + fullName
                    + "] was found in a context where subobjects is set to false. "
                    + "Auto-flattening ["
                    + fullName
                    + "] failed because "
                    + reason
            );
        }

        private Map<String, Mapper.Builder> mergeChildMappers(
            Map<String, Mapper.Builder> existingBuilders,
            Map<String, Mapper.Builder> incomingBuilders,
            MapperMergeContext objectMergeContext
        ) {
            Map<String, Mapper.Builder> mergedBuilders = new HashMap<>(existingBuilders);

            for (var entry : incomingBuilders.entrySet()) {
                String incomingName = entry.getValue().leafName();
                Mapper.Builder existingBuilder = mergedBuilders.get(incomingName);

                if (existingBuilder == null) {
                    Mapper.Builder incomingBuilder = entry.getValue();
                    if (incomingBuilder instanceof NestedObjectMapper.Builder) {
                        objectMergeContext.checkNestedFieldCount();
                    }
                    if (objectMergeContext.decrementFieldBudgetIfPossible(incomingBuilder.getTotalFieldsCount())) {
                        mergedBuilders.put(incomingName, incomingBuilder);
                    } else if (incomingBuilder instanceof ObjectMapper.Builder objectMapperBuilder) {
                        ObjectMapper.Builder truncated = truncateObjectMapperBuilder(objectMergeContext, objectMapperBuilder);
                        if (truncated != null) {
                            mergedBuilders.put(truncated.leafName(), truncated);
                        }
                    }
                } else {
                    Mapper.Builder merged = existingBuilder.mergeWith(entry.getValue(), objectMergeContext);
                    if (merged != null) {
                        mergedBuilders.put(merged.leafName(), merged);
                    }
                }
            }
            return mergedBuilders;
        }

        private static ObjectMapper.Builder truncateObjectMapperBuilder(
            MapperMergeContext parentContext,
            ObjectMapper.Builder incomingBuilder
        ) {
            if (parentContext.decrementFieldBudgetIfPossible(1) == false) {
                return null;
            }
            ObjectMapper.Builder shallowBuilder = incomingBuilder.newEmptyBuilder();
            MapperMergeContext childContext = parentContext.createChildContext(incomingBuilder.leafName(), incomingBuilder.dynamic);
            String fullPath = parentContext.getMapperBuilderContext().buildFullName(incomingBuilder.leafName());
            shallowBuilder.merge(incomingBuilder, childContext, fullPath);
            return shallowBuilder;
        }

        @Override
        int getTotalFieldsCount() {
            int sum = 1;
            for (Mapper.Builder child : mappersBuilders) {
                sum += child.getTotalFieldsCount();
            }
            return sum;
        }

        @Override
        public ObjectMapper build(MapperBuilderContext context) {
            return new ObjectMapper(
                leafName(),
                context.buildFullName(leafName()),
                enabled,
                subobjects,
                sourceKeepMode,
                dynamic,
                buildMappers(childContext(context))
            );
        }
    }

    @Override
    public int getTotalFieldsCount() {
        int sum = 1;
        for (Mapper mapper : mappers.values()) {
            sum += mapper.getTotalFieldsCount();
        }
        return sum;
    }

    public static class TypeParser implements Mapper.TypeParser {
        @Override
        public boolean supportsVersion(IndexVersion indexCreatedVersion) {
            return true;
        }

        @Override
        public Mapper.Builder parse(String name, Map<String, Object> node, MappingParserContext parserContext)
            throws MapperParsingException {
            parserContext.incrementMappingObjectDepth(); // throws MapperParsingException if depth limit is exceeded
            Explicit<Subobjects> subobjects = parseSubobjects(node, parserContext);
            Builder builder = new Builder(name, subobjects);
            parseObjectFields(node, parserContext, builder);
            parserContext.decrementMappingObjectDepth();
            return builder;
        }

        static void parseObjectFields(Map<String, Object> node, MappingParserContext parserContext, Builder builder) {
            for (Iterator<Map.Entry<String, Object>> iterator = node.entrySet().iterator(); iterator.hasNext();) {
                Map.Entry<String, Object> entry = iterator.next();
                String fieldName = entry.getKey();
                Object fieldNode = entry.getValue();
                if (parseObjectOrDocumentTypeProperties(fieldName, fieldNode, parserContext, builder)) {
                    iterator.remove();
                }
            }
        }

        /**
         * {@code dynamic: flattened} absorbs unmapped fields into the {@code _unmapped} sink, so it is accepted only where the sink exists
         * (see {@link UnmappedSinkFieldMapper#isEnabled}), and only at the root: in strict columnar mode a sub-object's {@code dynamic} is
         * kept in {@code prefix_properties}, which does not accept {@code flattened}.
         */
        private static void validateDynamicFlattened(IndexSettings indexSettings, Builder builder) {
            if (indexSettings.getMode().isStrictColumnar() == false) {
                throw new MapperParsingException("dynamic [flattened] is only supported in strict columnar mode");
            }
            if (UnmappedSinkFieldMapper.isEnabled(indexSettings) == false) {
                throw new MapperParsingException(
                    "dynamic [flattened] is not supported on indices created before ["
                        + IndexVersions.UNMAPPED_SINK_ON_STRICT_COLUMNAR.toReleaseVersion()
                        + "]"
                );
            }
            if (builder instanceof RootObjectMapper.Builder == false) {
                throw new MapperParsingException("dynamic [flattened] is only supported on the root object");
            }
        }

        /**
         * Returns whether {@code dynamic: false} on {@code objectName} must be ignored, warning when it is. Strict columnar modes keep
         * unmapped fields out of {@code _source} too, so {@code dynamic: false} would silently discard them. Indices created on or after
         * {@link IndexVersions#COLUMNAR_IGNORES_DYNAMIC_FALSE} ignore it and leave {@code dynamic} unset, so the object inherits its
         * parent's setting, or keeps its current one on a mapping update. It is ignored rather than rejected because shared templates
         * (OTel, APM, ...) set it and also apply to columnar indices. Older indices keep honoring it.
         */
        static boolean ignoreDynamicFalse(MappingParserContext parserContext, String objectName) {
            if (parserContext.getIndexSettings().getMode().isStrictColumnar()
                && parserContext.indexVersionCreated().onOrAfter(IndexVersions.COLUMNAR_IGNORES_DYNAMIC_FALSE)) {
                // Fixed key so the logger deduplicates: templates and dynamic templates re-parse their mapping repeatedly.
                deprecationLogger.warn(
                    DeprecationCategory.MAPPINGS,
                    "dynamic_false_ignored_in_columnar",
                    "[dynamic: false] on object [{}] is ignored in columnar index modes, because unmapped fields can't be kept in "
                        + "_source. The [dynamic] setting the object already has, or inherits, applies instead.",
                    objectName
                );
                return true;
            }
            return false;
        }

        @SuppressWarnings({ "unchecked", "rawtypes" })
        protected static boolean parseObjectOrDocumentTypeProperties(
            String fieldName,
            Object fieldNode,
            MappingParserContext parserContext,
            Builder builder
        ) {
            if (fieldName.equals("dynamic")) {
                String value = fieldNode.toString();
                if (value.equalsIgnoreCase("strict")) {
                    builder.dynamic(Dynamic.STRICT);
                } else if (value.equalsIgnoreCase("runtime")) {
                    if (parserContext.getIndexSettings().getMode().isStrictColumnar()) {
                        throw new MapperParsingException("dynamic [runtime] is not supported in strict columnar mode");
                    }
                    builder.dynamic(Dynamic.RUNTIME);
                } else if (value.equalsIgnoreCase("flattened") && FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled()) {
                    validateDynamicFlattened(parserContext.getIndexSettings(), builder);
                    builder.dynamic(Dynamic.FLATTENED);
                } else {
                    boolean dynamic = XContentMapValues.nodeBooleanValue(fieldNode, fieldName + ".dynamic");
                    // Leaving dynamic unset keeps an ignored false out of the persisted mapping.
                    if (dynamic || ignoreDynamicFalse(parserContext, builder.leafName()) == false) {
                        builder.dynamic(dynamic ? Dynamic.TRUE : Dynamic.FALSE);
                    }
                }
                return true;
            } else if (fieldName.equals("enabled")) {
                builder.enabled(XContentMapValues.nodeBooleanValue(fieldNode, fieldName + ".enabled"));
                return true;
            } else if (fieldName.equals(STORE_ARRAY_SOURCE_PARAM)) {
                if (parserContext.getIndexSettings().getMode().isStrictColumnar()) {
                    throw new MapperParsingException(
                        "parameter ["
                            + STORE_ARRAY_SOURCE_PARAM
                            + "] is not allowed on object ["
                            + builder.leafName()
                            + "] in index using ["
                            + parserContext.getIndexSettings().getMode()
                            + "] index mode"
                    );
                }
                builder.sourceKeepMode(SourceKeepMode.ARRAYS);
                return true;
            } else if (fieldName.equals(Mapper.SYNTHETIC_SOURCE_KEEP_PARAM)) {
                if (parserContext.getIndexSettings().getMode().isStrictColumnar()) {
                    throw new MapperParsingException(
                        "parameter ["
                            + Mapper.SYNTHETIC_SOURCE_KEEP_PARAM
                            + "] is not allowed on object ["
                            + builder.leafName()
                            + "] in index using ["
                            + parserContext.getIndexSettings().getMode()
                            + "] index mode"
                    );
                }
                builder.sourceKeepMode(SourceKeepMode.from(fieldNode.toString()));
                return true;
            } else if (fieldName.equals("properties")) {
                if (fieldNode instanceof Collection && ((Collection) fieldNode).isEmpty()) {
                    // nothing to do here, empty (to support "properties: []" case)
                } else if ((fieldNode instanceof Map) == false) {
                    throw new ElasticsearchParseException("properties must be a map type");
                } else {
                    parseProperties(builder, (Map<String, Object>) fieldNode, parserContext);
                }
                return true;
            } else if (fieldName.equals("include_in_all")) {
                deprecationLogger.warn(
                    DeprecationCategory.MAPPINGS,
                    "include_in_all",
                    "[include_in_all] is deprecated, the _all field have been removed in this version"
                );
                return true;
            }
            return false;
        }

        protected static Explicit<Subobjects> parseSubobjects(Map<String, Object> node, MappingParserContext parserContext) {
            final boolean strictColumnar = IndexSettings.MODE.get(parserContext.getSettings()).isStrictColumnar();
            final Object subobjectsNode = node.remove("subobjects");
            if (subobjectsNode != null) {
                final Subobjects requested = Subobjects.from(subobjectsNode);
                if (strictColumnar) {
                    if (requested != Subobjects.DISABLED) {
                        throw new MapperParsingException("subobjects [true] is not supported in columnar mode");
                    }
                    return Defaults.SUBOBJECTS_COLUMNAR;
                }
                return Explicit.of(requested);
            }
            if (strictColumnar) {
                return Defaults.SUBOBJECTS_COLUMNAR;
            }
            return Defaults.SUBOBJECTS;
        }

        protected static void parseProperties(Builder objBuilder, Map<String, Object> propsNode, MappingParserContext parserContext) {
            Iterator<Map.Entry<String, Object>> iterator = propsNode.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<String, Object> entry = iterator.next();
                String fieldName = entry.getKey();
                validateFieldName(fieldName, parserContext.indexVersionCreated());
                // Should accept empty arrays, as a work around for when the
                // user can't provide an empty Map. (PHP for example)
                boolean isEmptyList = entry.getValue() instanceof List && ((List<?>) entry.getValue()).isEmpty();

                if (entry.getValue() instanceof Map) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> propNode = (Map<String, Object>) entry.getValue();
                    String type;
                    Object typeNode = propNode.get("type");
                    if (typeNode != null) {
                        type = typeNode.toString();
                    } else {
                        // lets see if we can derive this...
                        if (propNode.get("properties") != null) {
                            type = ObjectMapper.CONTENT_TYPE;
                        } else if (propNode.size() == 1 && propNode.get("enabled") != null) {
                            // if there is a single property with the enabled
                            // flag on it, make it an object
                            // (usually, setting enabled to false to not index
                            // any type, including core values, which
                            type = ObjectMapper.CONTENT_TYPE;
                        } else {
                            throw new MapperParsingException("No type specified for field [" + fieldName + "]");
                        }
                    }

                    // A nested field is accepted under subobjects:false: unlike a plain object (whose leaves index flat
                    // under dotted names and whose node is auto-flattened away), nested introduces a genuine
                    // child-document boundary, so it is kept as a hierarchical mapping rather than flattened.
                    Mapper.TypeParser typeParser = parserContext.typeParser(type);
                    if (typeParser == null) {
                        throw new MapperParsingException(
                            "The mapper type ["
                                + type
                                + "] declared on field ["
                                + fieldName
                                + "] does not exist."
                                + " It might have been created within a future version or requires a plugin to be installed."
                                + " Check the documentation."
                        );
                    }
                    // Count multi-fields before parsing so they are claimed atomically with the parent.
                    int multiFieldCount = propNode.get("fields") instanceof Map<?, ?> fieldsMap ? fieldsMap.size() : 0;
                    Mapper.Builder fieldBuilder;
                    if (objBuilder.subobjects.value() != Subobjects.ENABLED) {
                        parserContext.checkFieldNameLength(fieldName);
                        fieldBuilder = typeParser.parse(fieldName, propNode, parserContext);
                    } else {
                        String[] fieldNameParts = fieldName.split("\\.");
                        if (fieldNameParts.length == 0) {
                            throw new IllegalArgumentException("field name cannot contain only dots");
                        }
                        String realFieldName = fieldNameParts[fieldNameParts.length - 1];
                        validateFieldName(realFieldName, parserContext.indexVersionCreated());
                        parserContext.checkFieldNameLength(realFieldName);
                        fieldBuilder = typeParser.parse(realFieldName, propNode, parserContext);
                        for (int i = fieldNameParts.length - 2; i >= 0; --i) {
                            String intermediateObjectName = fieldNameParts[i];
                            validateFieldName(intermediateObjectName, parserContext.indexVersionCreated());
                            parserContext.checkFieldNameLength(intermediateObjectName);
                            Builder intermediate = new Builder(intermediateObjectName, Defaults.SUBOBJECTS);
                            intermediate.add(fieldBuilder);
                            fieldBuilder = intermediate;
                        }
                    }
                    if (parserContext.tryAddFields(1 + multiFieldCount)) {
                        objBuilder.add(fieldBuilder);
                    }
                    propNode.remove("type");
                    MappingParser.checkNoRemainingFields(fieldName, propNode);
                    iterator.remove();
                } else if (isEmptyList) {
                    iterator.remove();
                } else {
                    throw new MapperParsingException(
                        "Expected map for property [fields] on field [" + fieldName + "] but got a " + fieldName.getClass()
                    );
                }
            }

            MappingParser.checkNoRemainingFields(propsNode, "DocType mapping definition has unsupported parameters: ");
        }
    }

    private static void validateFieldName(String fieldName, IndexVersion indexCreatedVersion) {
        if (fieldName.isEmpty()) {
            throw new IllegalArgumentException("field name cannot be an empty string");
        }
        if (fieldName.isBlank() && indexCreatedVersion.onOrAfter(IndexVersions.V_8_6_0)) {
            // blank field names were previously accepted in mappings, but not in documents.
            throw new IllegalArgumentException("field name cannot contain only whitespaces");
        }
    }

    private final String fullPath;

    protected final Explicit<Boolean> enabled;
    protected final Explicit<Subobjects> subobjects;
    protected final Optional<SourceKeepMode> sourceKeepMode;
    protected final Dynamic dynamic;

    protected final Map<String, Mapper> mappers;
    // Pre-computed set of all dot-path prefixes of mapped field names, used by hasMappedFieldsWithPrefix.
    // Only populated when subobjects is DISABLED, since that is the only call site.
    private final Set<String> mappedPrefixes;

    ObjectMapper(
        String name,
        String fullPath,
        Explicit<Boolean> enabled,
        Explicit<Subobjects> subobjects,
        Optional<SourceKeepMode> sourceKeepMode,
        Dynamic dynamic,
        Map<String, Mapper> mappers
    ) {
        super(name);
        // could be blank but not empty on indices created < 8.6.0
        assert name.isEmpty() == false;
        this.fullPath = internFieldName(fullPath);
        this.enabled = enabled;
        this.subobjects = subobjects;
        this.sourceKeepMode = sourceKeepMode;
        this.dynamic = dynamic;
        if (mappers == null) {
            this.mappers = Map.of();
            this.mappedPrefixes = Set.of();
        } else {
            this.mappers = Map.copyOf(mappers);
            if (subobjects.value() == Subobjects.DISABLED) {
                Set<String> prefixes = new HashSet<>();
                for (String fieldName : mappers.keySet()) {
                    int dot = fieldName.indexOf('.');
                    while (dot >= 0) {
                        prefixes.add(fieldName.substring(0, dot));
                        dot = fieldName.indexOf('.', dot + 1);
                    }
                }
                // A nested field's sub-fields must live in its own [properties], not as flat dotted siblings: a flat
                // [foo.bar] next to a nested [foo] is ambiguous (a child of the nested document, or a standalone
                // field?), so reject it. Plain objects never hit this - they are flattened away entirely.
                for (Map.Entry<String, Mapper> entry : mappers.entrySet()) {
                    if (entry.getValue() instanceof ObjectMapper nestedChild && prefixes.contains(entry.getKey())) {
                        String prefix = entry.getKey() + ".";
                        String conflict = mappers.keySet().stream().filter(k -> k.startsWith(prefix)).findFirst().orElse(prefix + "*");
                        // The conflicting sibling shares the nested field's key as a dotted prefix; reconstruct its full
                        // path from the nested field's full path so the error is correct regardless of the root name.
                        String conflictFullName = nestedChild.fullPath() + conflict.substring(entry.getKey().length());
                        throw new MapperParsingException(
                            "Field ["
                                + conflictFullName
                                + "] cannot be added because ["
                                + nestedChild.fullPath()
                                + "] is a nested field; its sub-fields must be declared within its [properties]"
                        );
                    }
                }
                this.mappedPrefixes = prefixes.isEmpty() ? Set.of() : Set.copyOf(prefixes);
            } else {
                this.mappedPrefixes = Set.of();
            }
        }
        assert subobjects.value() != Subobjects.DISABLED
            || this.mappers.values().stream().noneMatch(m -> m instanceof ObjectMapper && m instanceof NestedObjectMapper == false)
            : "When subobjects is false, mappers must not contain a non-nested ObjectMapper";
    }

    /**
     * @return a Builder that will produce an empty ObjectMapper with the same configuration as this one
     */
    public Builder newBuilder(IndexVersion indexVersionCreated) {
        Builder builder = new Builder(leafName(), subobjects);
        builder.enabled = this.enabled;
        builder.dynamic = this.dynamic;
        builder.sourceKeepMode = this.sourceKeepMode;
        return builder;
    }

    /**
     * Returns a copy of this object mapper that doesn't have any fields and runtime fields.
     * This is typically used in the context of a mapper merge when there's not enough budget to add the entire object.
     */
    ObjectMapper withoutMappers() {
        return new ObjectMapper(leafName(), fullPath, enabled, subobjects, sourceKeepMode, dynamic, Map.of());
    }

    @Override
    public String fullPath() {
        return this.fullPath;
    }

    @Override
    public String typeName() {
        return CONTENT_TYPE;
    }

    public boolean isEnabled() {
        return this.enabled.value();
    }

    public boolean isNested() {
        return false;
    }

    public Mapper getMapper(String field) {
        return mappers.get(field);
    }

    public Map<String, Mapper> getMappers() {
        return mappers;
    }

    /**
     * Returns true if any mapped child field has {@code prefix} as a dotted-path prefix,
     * i.e. any key in this mapper's children starts with {@code prefix + "."}.
     * Used to detect intermediate object segments when {@code subobjects} is disabled.
     */
    public boolean hasMappedFieldsWithPrefix(String prefix) {
        assert prefix.endsWith(".") == false : "prefix must not end with a dot";
        return mappedPrefixes.contains(prefix);
    }

    @Override
    public Iterator<Mapper> iterator() {
        return mappers.values().iterator();
    }

    public final Dynamic dynamic() {
        return dynamic;
    }

    public final Subobjects subobjects() {
        return subobjects.value();
    }

    public final Optional<SourceKeepMode> sourceKeepMode() {
        return sourceKeepMode;
    }

    @Override
    public final void validate(MappingLookup mappers) {
        for (Mapper mapper : this.mappers.values()) {
            validateSubField(mapper, mappers);
        }
    }

    /**
     * This method is separated out to allow subclasses (such as RootObjectMapper) to
     * override it and add in additional validations beyond what the mapper.validate()
     * method will check on each mapping.
     */
    protected void validateSubField(Mapper mapper, MappingLookup mappers) {
        mapper.validate(mappers);
    }

    public ObjectMapper findParentMapper(String leafFieldPath) {
        var pathComponents = leafFieldPath.split("\\.");
        int startPathComponent = 0;

        ObjectMapper current = this;
        String pathInCurrent = leafFieldPath;

        while (current != null) {
            if (current.mappers.containsKey(pathInCurrent)) {
                return current;
            }

            // Go one level down if possible
            var parent = current;
            current = null;

            var childMapperName = new StringBuilder();
            for (int i = startPathComponent; i < pathComponents.length - 1; i++) {
                if (childMapperName.isEmpty() == false) {
                    childMapperName.append(".");
                }
                childMapperName.append(pathComponents[i]);

                var childMapper = parent.mappers.get(childMapperName.toString());
                if (childMapper instanceof ObjectMapper objectMapper) {
                    current = objectMapper;
                    startPathComponent = i + 1;
                    pathInCurrent = pathInCurrent.substring(childMapperName.length() + 1);
                    break;
                }
            }
        }

        return null;
    }

    SourceLoader.SyntheticFieldLoader syntheticFieldLoader(
        SourceFilter filter,
        Collection<Mapper> mappers,
        boolean isFragment,
        boolean columnarStored
    ) {
        // The _unmapped sink arrives among the root's metadata mappers. A columnar_stored root writes the _source precomputed at index
        // time, which already holds the absorbed fields, so the sink isn't loaded there.
        if (isRoot() && columnarStored) {
            mappers = mappers.stream().filter(m -> m instanceof UnmappedSinkFieldMapper == false).toList();
        }
        Mapper sink = mappers.stream().filter(UnmappedSinkFieldMapper.class::isInstance).findFirst().orElse(null);
        var fields = mappers.stream()
            .sorted(Comparator.comparing(Mapper::fullPath))
            .map(m -> innerSyntheticFieldLoader(filter, m, sink))
            .filter(l -> l != SourceLoader.SyntheticFieldLoader.NOTHING)
            .toArray(SourceLoader.SyntheticFieldLoader[]::new);
        return new SyntheticSourceFieldLoader(filter, fields, isFragment, columnarStored);
    }

    final SourceLoader.SyntheticFieldLoader syntheticFieldLoader(@Nullable SourceFilter filter) {
        return syntheticFieldLoader(filter, mappers.values(), false, false);
    }

    private SourceLoader.SyntheticFieldLoader innerSyntheticFieldLoader(SourceFilter filter, Mapper mapper, @Nullable Mapper sink) {
        // We always need the ignored source to load other fields
        if (mapper instanceof IgnoredSourceFieldMapper ignoredSourceMapper) {
            return ignoredSourceMapper.syntheticFieldLoader();
        }

        // The _unmapped sink renders its keys under their own paths, so it is filtered per key in prepare() rather than by its own name.
        if (filter != null
            && mapper instanceof UnmappedSinkFieldMapper == false
            && filter.isPathFiltered(mapper.fullPath(), mapper instanceof ObjectMapper)) {
            return SourceLoader.SyntheticFieldLoader.NOTHING;
        }

        if (mapper instanceof ObjectMapper objectMapper) {
            // columnarStored is not propagated: the single-blob shortcut in write() is guarded by isRoot(),
            // which is only true for RootObjectMapper, never for child object mappers.
            // Nested objects are separate Lucene documents and fields absorbed inside them are stored on those documents, so the root's
            // _unmapped sink is loaded by every nested mapper alongside its own children.
            if (sink != null && objectMapper instanceof NestedObjectMapper) {
                List<Mapper> children = new ArrayList<>(objectMapper.mappers.values());
                children.add(sink);
                return objectMapper.syntheticFieldLoader(filter, children, false, false);
            }
            return objectMapper.syntheticFieldLoader(filter);
        }

        if (mapper instanceof FieldMapper fieldMapper) {
            return fieldMapper.syntheticFieldLoader();
        }
        return SourceLoader.SyntheticFieldLoader.NOTHING;
    }

    private class SyntheticSourceFieldLoader implements SourceLoader.SyntheticFieldLoader {
        private final SourceFilter filter;
        private final XContentParserConfiguration parserConfig;
        private final SourceLoader.SyntheticFieldLoader[] fields;
        private final boolean isFragment;

        private boolean storedFieldLoadersHaveValues;
        private boolean docValuesLoadersHaveValues;
        private boolean ignoredValuesPresent;
        private List<IgnoredSourceFieldMapper.NameValue> ignoredValues;
        // If this loader has anything to write.
        // In special cases this can be false even if doc values loaders or stored field loaders
        // have values.
        // F.e. objects that only contain fields that are destinations of copy_to.
        private boolean writersHaveValues;
        // Use an ordered map between field names and writers to order writing by field name.
        // Null when the writers of the current document are in orderedWriters instead.
        private TreeMap<String, FieldWriter> currentWriters;
        // The writers of the current document, in field name order, when it has no ignored values and so there is nothing to merge them
        // with. Only used if fieldsOrderedByName, as the fields then already are in the order to write them in.
        private final List<FieldWriter> orderedWriters = new ArrayList<>();
        // A writer for each of the fields, created once as it does not hold any per-document state.
        private final FieldWriter.FieldLoader[] fieldWriters;
        // Whether fields are in strictly increasing order of their field name, so that sorting them by name (and telling apart two with
        // the same name) is not needed when there are no ignored values to merge with them.
        private final boolean fieldsOrderedByName;
        // The _unmapped sink among the fields, if any. A document with absorbed keys can't use orderedWriters: they're merged in by name.
        @Nullable
        private final UnmappedSinkSyntheticFieldLoader unmappedSink;
        // The _ignored loader among the fields, if any. A columnar_stored root writes a precomputed source that excludes it.
        @Nullable
        private final SourceLoader.SyntheticFieldLoader ignoredFieldLoader;

        private final boolean columnarStored;

        private SyntheticSourceFieldLoader(
            SourceFilter filter,
            SourceLoader.SyntheticFieldLoader[] fields,
            boolean isFragment,
            boolean columnarStored
        ) {
            this.fields = fields;
            this.isFragment = isFragment;
            this.filter = filter;
            this.columnarStored = columnarStored;
            this.fieldWriters = new FieldWriter.FieldLoader[fields.length];
            boolean ordered = true;
            UnmappedSinkSyntheticFieldLoader sink = null;
            SourceLoader.SyntheticFieldLoader ignored = null;
            for (int i = 0; i < fields.length; i++) {
                fieldWriters[i] = new FieldWriter.FieldLoader(fields[i]);
                if (fields[i].fieldName().equals(IgnoredFieldMapper.NAME)) {
                    ignored = fields[i];
                }
                if (i > 0 && fields[i - 1].fieldName().compareTo(fields[i].fieldName()) >= 0) {
                    ordered = false;
                }
                if (fields[i] instanceof UnmappedSinkSyntheticFieldLoader s) {
                    sink = s;
                }
            }
            this.fieldsOrderedByName = ordered;
            this.unmappedSink = sink;
            this.ignoredFieldLoader = ignored;
            String fullPath = ObjectMapper.this.isRoot() ? null : fullPath();
            this.parserConfig = filter == null
                ? XContentParserConfiguration.EMPTY
                : XContentParserConfiguration.EMPTY.withFiltering(
                    fullPath,
                    filter.getIncludes() != null ? Set.of(filter.getIncludes()) : null,
                    filter.getExcludes() != null ? Set.of(filter.getExcludes()) : null,
                    true
                );
        }

        @Override
        public Stream<Map.Entry<String, StoredFieldLoader>> storedFieldLoaders() {
            return Arrays.stream(fields)
                .flatMap(SourceLoader.SyntheticFieldLoader::storedFieldLoaders)
                .map(e -> Map.entry(e.getKey(), newValues -> {
                    storedFieldLoadersHaveValues = true;
                    e.getValue().load(newValues);
                }));
        }

        @Override
        public DocValuesLoader docValuesLoader(LeafReader leafReader, int[] docIdsInLeaf) throws IOException {
            List<DocValuesLoader> loaders = new ArrayList<>();
            for (SourceLoader.SyntheticFieldLoader field : fields) {
                DocValuesLoader loader = field.docValuesLoader(leafReader, docIdsInLeaf);
                if (loader != null) {
                    loaders.add(loader);
                }
            }
            if (loaders.isEmpty()) {
                return null;
            }
            return new ObjectDocValuesLoader(loaders);
        }

        private class ObjectDocValuesLoader implements DocValuesLoader {
            private final List<DocValuesLoader> loaders;

            private ObjectDocValuesLoader(List<DocValuesLoader> loaders) {
                this.loaders = loaders;
            }

            @Override
            public boolean advanceToDoc(int docId) throws IOException {
                boolean anyLeafHasDocValues = false;
                for (DocValuesLoader docValueLoader : loaders) {
                    boolean leafHasValue = docValueLoader.advanceToDoc(docId);
                    anyLeafHasDocValues |= leafHasValue;
                }
                docValuesLoadersHaveValues = anyLeafHasDocValues;
                return anyLeafHasDocValues;
            }
        }

        @Override
        public void prepare() {
            if ((storedFieldLoadersHaveValues || docValuesLoadersHaveValues || ignoredValuesPresent) == false) {
                writersHaveValues = false;
                return;
            }

            for (var loader : fields) {
                // Currently this logic is only relevant for object loaders.
                if (loader instanceof ObjectMapper.SyntheticSourceFieldLoader objectSyntheticFieldLoader) {
                    objectSyntheticFieldLoader.prepare();
                }
            }

            if (fieldsOrderedByName
                && (ignoredValues == null || ignoredValues.isEmpty())
                && (unmappedSink == null || unmappedSink.hasValue() == false)) {
                currentWriters = null;
                orderedWriters.clear();
                for (int i = 0; i < fields.length; i++) {
                    if (fields[i].hasValue()) {
                        orderedWriters.add(fieldWriters[i]);
                    }
                }
                writersHaveValues |= orderedWriters.isEmpty() == false;
                return;
            }

            orderedWriters.clear();
            currentWriters = new TreeMap<>();

            if (ignoredValues != null && ignoredValues.isEmpty() == false) {
                for (IgnoredSourceFieldMapper.NameValue value : ignoredValues) {
                    if (value.hasValue()) {
                        writersHaveValues |= true;
                    }

                    var existing = currentWriters.get(value.name());
                    if (existing == null) {
                        currentWriters.put(value.name(), new FieldWriter.IgnoredSource(filter, value));
                    } else if (existing instanceof FieldWriter.IgnoredSource isw) {
                        isw.mergeWith(value);
                    }
                }
            }

            for (SourceLoader.SyntheticFieldLoader field : fields) {
                if (field.hasValue()) {
                    if (field instanceof UnmappedSinkSyntheticFieldLoader sink) {
                        addUnmappedSinkWriters(sink);
                    } else if (currentWriters.containsKey(field.fieldName()) == false) {
                        writersHaveValues |= true;
                        currentWriters.put(field.fieldName(), new FieldWriter.FieldLoader(field));
                    } else {
                        // Skip if the field source is stored separately, to avoid double-printing.
                        // Make sure to reset the state of loader so that values stored inside will not
                        // be used after this document is finished.
                        field.reset();
                    }
                }
            }
        }

        /**
         * Adds a writer per key absorbed into the _unmapped sink, so absorbed fields render under their original dotted paths, sorted among
         * the mapped fields and filtered per key, as if they had never been absorbed. Keys are full paths, so inside a nested object they
         * are written relative to it.
         */
        private void addUnmappedSinkWriters(UnmappedSinkSyntheticFieldLoader sink) {
            for (Map.Entry<String, List<String>> entry : sink.valuesByKey().entrySet()) {
                String key = entry.getKey();
                if ((filter != null && filter.isPathFiltered(key, false)) || currentWriters.containsKey(key)) {
                    continue;
                }
                String leafKey = isRoot() ? key : key.substring(ObjectMapper.this.fullPath().length() + 1);
                writersHaveValues = true;
                currentWriters.put(key, new FieldWriter.UnmappedSinkKey(leafKey, entry.getValue()));
            }

            // The sink itself is never written, so it is reset here
            sink.reset();
        }

        @Override
        public boolean hasValue() {
            return writersHaveValues;
        }

        @Override
        public void write(XContentBuilder b) throws IOException {
            if (hasValue() == false) {
                return;
            }

            if (isRoot() && (isEnabled() == false || columnarStored)) {
                // If the root object mapper is disabled, or this is a columnar_stored index, the source is
                // encapsulated within a single ignored source value pre-computed at index time.
                assert ignoredValues.size() == 1 : ignoredValues.size();
                var value = ignoredValues.get(0).value();
                var type = XContentDataHelper.decodeType(value);
                assert type.isPresent();
                if (columnarStored && ignoredFieldLoader != null && ignoredFieldLoader.hasValue()) {
                    writeSourceWithIgnoredField(b, type.get(), ignoredValues.get(0).value());
                } else {
                    XContentDataHelper.decodeAndWriteXContent(parserConfig, b, type.get(), ignoredValues.get(0).value());
                }
                softReset();
                return;
            }

            if (isRoot() || isFragment) {
                b.startObject();
            } else {
                b.startObject(leafName());
            }

            for (var writer : currentWriters != null ? currentWriters.values() : orderedWriters) {
                if (writer.hasValue()) {
                    writer.writeTo(b);
                }
            }

            b.endObject();
            softReset();
        }

        /**
         * Writes the precomputed source followed by {@code _ignored}. Only a source of operations that are replayed has the latter.
         */
        private void writeSourceWithIgnoredField(XContentBuilder b, XContentType type, BytesRef encodedSource) throws IOException {
            XContentBuilder source = XContentBuilder.builder(type.xContent());
            XContentDataHelper.decodeAndWriteXContent(parserConfig, source, type, encodedSource);
            try (
                XContentParser parser = XContentHelper.createParserNotCompressed(
                    XContentParserConfiguration.EMPTY,
                    BytesReference.bytes(source),
                    type
                )
            ) {
                b.startObject();
                if (parser.nextToken() == XContentParser.Token.START_OBJECT) {
                    while (parser.nextToken() == XContentParser.Token.FIELD_NAME) {
                        b.copyCurrentStructure(parser);
                    }
                }
                ignoredFieldLoader.write(b);
                b.endObject();
            }
        }

        /**
         * reset() is expensive since it will descend the hierarchy and reset the loader
         * of every field.
         * We perform a reset of a child field inside write() only when it is needed.
         * We know that either write() or reset() was called for every field,
         * so in the end of write() we can do this soft reset only.
         */
        private void softReset() {
            storedFieldLoadersHaveValues = false;
            docValuesLoadersHaveValues = false;
            ignoredValuesPresent = false;
            ignoredValues = null;
            writersHaveValues = false;
        }

        @Override
        public void reset() {
            softReset();
            for (var loader : fields) {
                loader.reset();
            }
        }

        @Override
        public boolean setIgnoredValues(Map<String, List<IgnoredSourceFieldMapper.NameValue>> objectsWithIgnoredFields) {
            if (objectsWithIgnoredFields == null || objectsWithIgnoredFields.isEmpty()) {
                return false;
            }
            ignoredValues = objectsWithIgnoredFields.remove(ObjectMapper.this.fullPath());
            ignoredValuesPresent |= ignoredValues != null;
            for (SourceLoader.SyntheticFieldLoader loader : fields) {
                ignoredValuesPresent |= loader.setIgnoredValues(objectsWithIgnoredFields);
            }
            return ignoredValuesPresent;
        }

        @Override
        public String fieldName() {
            return ObjectMapper.this.fullPath();
        }

        interface FieldWriter {
            void writeTo(XContentBuilder builder) throws IOException;

            boolean hasValue();

            record FieldLoader(SourceLoader.SyntheticFieldLoader loader) implements FieldWriter {
                @Override
                public void writeTo(XContentBuilder builder) throws IOException {
                    loader.write(builder);
                }

                @Override
                public boolean hasValue() {
                    return loader.hasValue();
                }
            }

            record UnmappedSinkKey(String key, List<String> values) implements FieldWriter {
                @Override
                public void writeTo(XContentBuilder builder) throws IOException {
                    FlattenedFieldSyntheticWriterHelper.writeField(builder, values, key);
                }

                @Override
                public boolean hasValue() {
                    return true;
                }
            }

            class IgnoredSource implements FieldWriter {
                private final SourceFilter filter;
                // Compiled on first use, see parserConfig().
                private XContentParserConfiguration parserConfig;
                private final String fieldName;
                private final String leafName;
                private final List<BytesRef> encodedValues;

                IgnoredSource(SourceFilter filter, IgnoredSourceFieldMapper.NameValue initialValue) {
                    this.filter = filter;
                    this.fieldName = initialValue.name();
                    this.leafName = initialValue.getFieldName();
                    this.encodedValues = new ArrayList<>();
                    if (initialValue.hasValue()) {
                        this.encodedValues.add(initialValue.value());
                    }
                }

                /**
                 * The configuration to parse a value with, so that it is filtered, when it is stored as XContent. Compiling the filter
                 * costs time in the number of paths it has, and is only needed for such a value: a value stored in one of the dedicated
                 * scalar encodings is written as it is, and so are several of them, which are merged into an array that is assembled
                 * when it is written and not parsed. Which one a value is depends on how it was stored and not on what it holds, so a
                 * value that a mapper keeps whole as XContent needs it even when it is a single scalar. It is compiled here, when the
                 * first value that is parsed is written, rather than for every ignored value of every document, which took time in the
                 * square of the number of unmapped fields that a query names.
                 */
                private XContentParserConfiguration parserConfig() {
                    if (parserConfig == null) {
                        parserConfig = filter == null
                            ? XContentParserConfiguration.EMPTY
                            : XContentParserConfiguration.EMPTY.withFiltering(
                                fieldName,
                                filter.getIncludes() != null ? Set.of(filter.getIncludes()) : null,
                                filter.getExcludes() != null ? Set.of(filter.getExcludes()) : null,
                                true
                            );
                    }
                    return parserConfig;
                }

                @Override
                public void writeTo(XContentBuilder builder) throws IOException {
                    XContentDataHelper.writeMerged(this::parserConfig, builder, leafName, encodedValues);
                }

                @Override
                public boolean hasValue() {
                    return encodedValues.isEmpty() == false;
                }

                public FieldWriter mergeWith(IgnoredSourceFieldMapper.NameValue nameValue) {
                    assert Objects.equals(nameValue.name(), fieldName) : "IgnoredSource is merged with wrong field data";
                    if (nameValue.hasValue()) {
                        encodedValues.add(nameValue.value());
                    }
                    return this;
                }
            }
        }
    }

    protected boolean isRoot() {
        return false;
    }
}
