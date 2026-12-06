/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * A mapper for a builtin field containing metadata about a document.
 */
public abstract class MetadataFieldMapper extends FieldMapper {

    public interface TypeParser {

        MetadataFieldMapper.Builder parse(String name, Map<String, Object> node, MappingParserContext parserContext)
            throws MapperParsingException;

        /**
         * Get a default {@link Builder} for this metadata field, using the given parser context.
         * Returns null if this metadata field is not applicable for the current index.
         */
        Builder getDefaultBuilder(MappingParserContext parserContext);
    }

    /**
     * Declares an updateable boolean parameter for a metadata field
     *
     * We need to distinguish between explicit configuration and default value for metadata
     * fields, because mapping updates will carry over the previous metadata values if a
     * metadata field is not explicitly declared in the update.  A standard boolean
     * parameter explicitly configured with a default value will not be serialized (as
     * we do not serialize default parameters for mapping updates), and as such will be
     * ignored by the update merge.  Instead, we use an {@link Explicit} object that
     * will serialize its value if it has been configured, no matter what the value is.
     */
    public static Parameter<Explicit<Boolean>> updateableBoolParam(String name, boolean defaultValue) {
        return new Parameter<>(
            name,
            true,
            defaultValue ? () -> Explicit.IMPLICIT_TRUE : () -> Explicit.IMPLICIT_FALSE,
            (n, c, o) -> Explicit.explicitBoolean(XContentMapValues.nodeBooleanValue(o)),
            (b, n, v) -> b.field(n, v.value()),
            v -> Boolean.toString(v.value())
        );
    }

    /**
     * A type parser for an unconfigurable metadata field.
     */
    public static class FixedTypeParser implements TypeParser {

        final Function<MappingParserContext, MetadataFieldMapper> mapperParser;

        public FixedTypeParser(Function<MappingParserContext, MetadataFieldMapper> mapperParser) {
            this.mapperParser = mapperParser;
        }

        @Override
        public Builder parse(String name, Map<String, Object> node, MappingParserContext parserContext) throws MapperParsingException {
            throw new MapperParsingException(name + " is not configurable");
        }

        @Override
        public Builder getDefaultBuilder(MappingParserContext parserContext) {
            MetadataFieldMapper mapper = mapperParser.apply(parserContext);
            if (mapper == null) {
                return null;
            }
            return new ConstantBuilder(mapper);
        }
    }

    public static class ConfigurableTypeParser implements TypeParser {

        final Function<MappingParserContext, Builder> builderFunction;

        public ConfigurableTypeParser(Function<MappingParserContext, Builder> builderFunction) {
            this.builderFunction = builderFunction;
        }

        @Override
        public Builder parse(String name, Map<String, Object> node, MappingParserContext parserContext) throws MapperParsingException {
            Builder builder = builderFunction.apply(parserContext);
            builder.parseMetadataField(name, parserContext, node);
            return builder;
        }

        @Override
        public Builder getDefaultBuilder(MappingParserContext parserContext) {
            return builderFunction.apply(parserContext);
        }
    }

    public abstract static class Builder extends FieldMapper.Builder {

        protected Builder(String name) {
            super(name);
        }

        /**
         * Returns true if any parameter on this builder was explicitly set (e.g. via parsing),
         * even if the value matches the default.
         */
        boolean isConfigured() {
            for (Parameter<?> param : getParameters()) {
                if (param.isSet()) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Returns true if any parameter has a value that differs from its default.
         */
        protected boolean hasNonDefaultParameters() {
            for (Parameter<?> param : getParameters()) {
                if (param.isConfigured()) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Writes nothing at all, not an empty object, unless a parameter differs from its default; the built-in
         * metadata fields are present in a mapping as exactly those absent entries. There is no {@code type}, and
         * {@code include_defaults} plays no part in the decision, only in how a written parameter is rendered.
         */
        @Override
        public final XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            if (hasNonDefaultParameters() == false) {
                return builder;
            }
            builder.startObject(leafName());
            serializeParameters(builder, params);
            return builder.endObject();
        }

        /**
         * Checks this field against the rest of the mapping once the root has been normalized, and fails the build
         * if they are inconsistent. Runs on the builders, so it sees what the user configured explicitly rather
         * than what was resolved at build time.
         */
        void validateMapping(RootObjectMapper.Builder root) {}

        @Override
        public final MetadataFieldMapper build(MapperBuilderContext context) {
            return build();
        }

        private static final Set<String> UNSUPPORTED_PARAMETERS_8_6_0 = Set.of("type", "fields", "copy_to", "boost");

        public final void parseMetadataField(String name, MappingParserContext parserContext, Map<String, Object> fieldNode) {
            final Parameter<?>[] params = getParameters();
            Map<String, Parameter<?>> paramsMap = Maps.newHashMapWithExpectedSize(params.length);
            for (Parameter<?> param : params) {
                paramsMap.put(param.name, param);
            }
            for (Iterator<Map.Entry<String, Object>> iterator = fieldNode.entrySet().iterator(); iterator.hasNext();) {
                Map.Entry<String, Object> entry = iterator.next();
                final String propName = entry.getKey();
                final Object propNode = entry.getValue();
                Parameter<?> parameter = paramsMap.get(propName);
                if (parameter == null) {
                    IndexVersion indexVersionCreated = parserContext.indexVersionCreated();
                    if (indexVersionCreated.before(IndexVersions.UPGRADE_TO_LUCENE_10_0_0)
                        && UNSUPPORTED_PARAMETERS_8_6_0.contains(propName)) {
                        if (indexVersionCreated.onOrAfter(IndexVersions.V_8_6_0)) {
                            // silently ignore type, and a few other parameters: sadly we've been doing this for a long time
                            deprecationLogger.warn(
                                DeprecationCategory.API,
                                propName,
                                "Parameter [{}] has no effect on metadata field [{}] and will be removed in future",
                                propName,
                                name
                            );
                        }
                        iterator.remove();
                        continue;
                    }
                    throw new MapperParsingException("unknown parameter [" + propName + "] on metadata field [" + name + "]");
                }
                for (NodeFeature feature : parameter.requiredFeatures()) {
                    if (parserContext.clusterHasFeature(feature) == false) {
                        throw new MapperParsingException(
                            "parameter ["
                                + propName
                                + "] on metadata field ["
                                + name
                                + "] is not supported until all nodes in the cluster support it"
                        );
                    }
                }
                parameter.parse(name, parserContext, propNode);
                iterator.remove();
            }
            validate();
        }

        public abstract MetadataFieldMapper build();
    }

    protected MetadataFieldMapper(MappedFieldType mappedFieldType) {
        super(mappedFieldType.name(), mappedFieldType, BuilderParams.empty());
    }

    /**
     * A trivial builder for non-configurable metadata field mappers that have no parameters.
     * Wraps a built mapper and returns it unchanged from {@link #build()}.
     */
    static final class ConstantBuilder extends Builder {
        private final MetadataFieldMapper mapper;

        ConstantBuilder(MetadataFieldMapper mapper) {
            super(mapper.fullPath());
            this.mapper = mapper;
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return EMPTY_PARAMETERS;
        }

        @Override
        public MetadataFieldMapper build() {
            return mapper;
        }

        @Override
        public String contentType() {
            return mapper.typeName();
        }
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        throw new DocumentParsingException(
            context.parser().getTokenLocation(),
            "Field [" + fullPath() + "] is a metadata field and cannot be added inside a document. Use the index API request parameters."
        );
    }

    /**
     * Called before {@link FieldMapper#parse(DocumentParserContext)} on the {@link RootObjectMapper}.
     */
    public void preParse(DocumentParserContext context) throws IOException {
        // do nothing
    }

    /**
     * Called after {@link FieldMapper#parse(DocumentParserContext)} on the {@link RootObjectMapper}.
     */
    public void postParse(DocumentParserContext context) throws IOException {
        // do nothing
    }

    /**
     * Called once per batch, before any columnar field mapping, on the columnar bulk batch-mapping
     * path (see {@code ShardBatchMapper}). Only invoked when {@link #supportsColumnarParse(IndexSettings, Set)}
     * returns {@code true}; mirrors the role of {@link #preParse} in the row-major path, but reads
     * per-document values off {@link BatchMappingContext} and attaches a Lucene column spanning the
     * whole batch via {@link BatchMappingContext#addColumn} rather than adding a per-document
     * {@link org.apache.lucene.document.Field}. Defaults to a no-op.
     */
    public void preColumnarParse(BatchMappingContext context) throws IOException {
        // do nothing
    }

    /**
     * Called once per batch, after all columnar field mapping, on the columnar bulk batch-mapping
     * path (see {@code ShardBatchMapper}). Only invoked when {@link #supportsColumnarParse(IndexSettings, Set)}
     * returns {@code true}; mirrors the role of {@link #postParse} in the row-major path. Defaults
     * to a no-op.
     */
    public void postColumnarParse(BatchMappingContext context) throws IOException {
        // do nothing
    }

    /**
     * Called once for each nested path that has elements in the batch, after the field mappers have mapped the elements and before
     * {@link #postColumnarParse} of the documents of the batch. Mirrors what {@link #postParse} does to the nested documents
     * ({@code DocumentParserContext#nonRootDocuments}) on the row path: it adds the columns that the elements need to be indexed in the
     * same block as their parent. {@code nestedChildren} is the child scope of the nested path ({@link
     * BatchMappingContext#forNestedChildren}). Defaults to a no-op.
     */
    public void postColumnarParseNested(BatchMappingContext nestedChildren) throws IOException {
        // do nothing
    }

    /**
     * Whether this metadata mapper can participate in the columnar bulk batch-mapping path.
     */
    public boolean supportsColumnarMetadataParse(IndexSettings indexSettings) {
        // This allows some metadata mappers to not block columnar indexing but still force a fall back
        // if we do not supportsColumnarParse on specific fields
        return supportsColumnarParse(indexSettings, Set.of());
    }

    @Override
    protected final boolean isMetadataFieldMapper() {
        return true;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        return new SyntheticSourceSupport.Native(() -> SourceLoader.SyntheticFieldLoader.NOTHING);
    }
}
