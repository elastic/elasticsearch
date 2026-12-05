/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.mapper;

import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.cluster.metadata.InferenceFieldMetadata;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.common.Explicit;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.codec.columnar.ColumnarDocValuesFormatSelector;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.MultiValuedSortableBinaryDocValues;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.BinaryDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockSourceReader;
import org.elasticsearch.index.mapper.ColumnarBinaryDocValuesField;
import org.elasticsearch.index.mapper.ColumnarPayloadBinaryDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.InferenceFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperMergeContext;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.NestedObjectMapper;
import org.elasticsearch.index.mapper.ObjectMapper;
import org.elasticsearch.index.mapper.SimpleMappedFieldType;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.IndexOptions;
import org.elasticsearch.index.mapper.vectors.VectorsFormatProvider;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.ChunkingSettings;
import org.elasticsearch.inference.EndpointClusterState;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.VectorType;
import org.elasticsearch.inference.WeightedToken;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;
import org.elasticsearch.xpack.core.ml.inference.results.TextExpansionResults;
import org.elasticsearch.xpack.core.ml.search.SparseVectorQueryBuilder;
import org.elasticsearch.xpack.inference.highlight.SemanticTextHighlighter;
import org.elasticsearch.xpack.inference.registry.ModelRegistry;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.inference.TaskType.EMBEDDING;
import static org.elasticsearch.search.SearchService.DEFAULT_SIZE;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.CHUNKED_EMBEDDINGS_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.CHUNKED_OFFSET_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.CHUNKING_SETTINGS_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.CHUNKS_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.INFERENCE_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.INFERENCE_ID_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.MODEL_SETTINGS_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.SEARCH_INFERENCE_ID_FIELD;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.getChunksFieldName;
import static org.elasticsearch.xpack.inference.mapper.SemanticTextField.getEmbeddingsFieldName;

public class SemanticFieldMapper extends FieldMapper implements InferenceFieldMapper {
    private static final Logger logger = LogManager.getLogger(SemanticFieldMapper.class);

    public static final String CONTENT_TYPE = "semantic";

    public static final NodeFeature SEMANTIC_FIELD_MAPPER = new NodeFeature("semantic_field.semantic_field_mapper");

    public static final String CHUNKS_FORMAT = "chunks";
    public static final String EMBEDDINGS_FORMAT = "embeddings";

    static final String INDEX_OPTIONS_FIELD = "index_options";

    private static final DenseVectorMapperConfigurator DENSE_VECTOR_MAPPER_CONFIGURATOR = new DenseVectorMapperConfigurator(
        (indexVersion, modelElementType) -> defaultElementTypeToBfloat16(modelElementType)
            ? DenseVectorFieldMapper.ElementType.BFLOAT16
            : modelElementType,
        (indexVersion, modelSimilarity) -> modelSimilarity != null ? modelSimilarity.vectorSimilarity() : null,
        (indexVersion, modelSettings) -> null
    );

    public static TypeParser parser(Supplier<ModelRegistry> modelRegistry) {
        return new TypeParser(
            (n, c) -> new Builder(n, c::bitSetProducer, c.getIndexSettings(), modelRegistry.get(), c.getVectorsFormatProviders()),
            List.of(notFromDynamicTemplates(CONTENT_TYPE), restrictToNewIndices())
        );
    }

    private static BiConsumer<String, MappingParserContext> restrictToNewIndices() {
        return (name, context) -> {
            if (context.indexVersionCreated().before(IndexVersions.SEMANTIC_FIELD_TYPE)) {
                throw new MapperParsingException(
                    "Field ["
                        + name
                        + "] of type ["
                        + SemanticFieldMapper.CONTENT_TYPE
                        + "] is not supported on indices created before version ["
                        + IndexVersions.SEMANTIC_FIELD_TYPE
                        + "]. Please create a new index to use ["
                        + SemanticFieldMapper.CONTENT_TYPE
                        + "]"
                );
            }
        };
    }

    public static class Builder extends FieldMapper.Builder {
        protected final Function<Query, BitSetProducer> bitSetProducer;
        protected final ModelRegistry modelRegistry;
        protected final IndexSettings indexSettings;
        protected final IndexVersion indexVersionCreated;
        protected final boolean experimentalFeaturesEnabled;
        protected final List<VectorsFormatProvider> vectorsFormatProviders;

        protected final Parameter<String> inferenceId;
        protected final Parameter<String> searchInferenceId;
        protected final Parameter<EndpointClusterState> modelSettings;
        protected final Parameter<SemanticIndexOptions> indexOptions;
        protected final Parameter<ChunkingSettings> chunkingSettings;
        protected final Parameter<Map<String, String>> meta;

        private ObjectMapper.Builder inferenceFieldBuilder = null;

        public Builder(
            String name,
            Function<Query, BitSetProducer> bitSetProducer,
            IndexSettings indexSettings,
            ModelRegistry modelRegistry,
            List<VectorsFormatProvider> vectorsFormatProviders
        ) {
            super(name);
            this.bitSetProducer = bitSetProducer;
            this.modelRegistry = modelRegistry;
            this.indexSettings = indexSettings;
            this.indexVersionCreated = indexSettings.getIndexVersionCreated();
            this.experimentalFeaturesEnabled = IndexSettings.DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING.get(indexSettings.getSettings());
            this.vectorsFormatProviders = vectorsFormatProviders;

            this.inferenceId = configureInferenceIdParam();
            this.searchInferenceId = configureSearchInferenceIdParam();
            this.modelSettings = configureModelSettingsParam();
            this.indexOptions = configureIndexOptionsParam();
            this.chunkingSettings = configureChunkingSettingsParam();
            this.meta = configureMetaParam();
        }

        public Builder setInferenceId(String id) {
            this.inferenceId.setValue(id);
            return this;
        }

        public Builder setModelSettings(EndpointClusterState value) {
            this.modelSettings.setValue(value);
            return this;
        }

        /**
         * Set model configuration inferred from a document.
         *
         * @throws IllegalArgumentException if the settings conflict with those already set
         */
        public void inferModelSettings(EndpointClusterState value) {
            if (modelSettings.isSet()) {
                Conflicts conflicts = new Conflicts(leafName());
                canMergeModelSettings(modelSettings.getValue(), value, conflicts);
                conflicts.check();
            }
            setModelSettings(value);
        }

        public Builder setChunkingSettings(ChunkingSettings value) {
            this.chunkingSettings.setValue(value);
            return this;
        }

        protected Parameter<String> configureInferenceIdParam() {
            return Parameter.stringParam(INFERENCE_ID_FIELD, true, getDefaultInferenceId()).addValidator(v -> {
                if (Strings.isEmpty(v)) {
                    throw new IllegalArgumentException(
                        "[" + INFERENCE_ID_FIELD + "] on mapper [" + leafName() + "] of type [" + contentType() + "] must not be empty"
                    );
                }
            }).alwaysSerialize();
        }

        protected String getDefaultInferenceId() {
            return null;
        }

        protected Parameter<String> configureSearchInferenceIdParam() {
            return Parameter.stringParam(SEARCH_INFERENCE_ID_FIELD, true, null).acceptsNull().addValidator(v -> {
                if (v != null && Strings.isEmpty(v)) {
                    throw new IllegalArgumentException(
                        "["
                            + SEARCH_INFERENCE_ID_FIELD
                            + "] on mapper ["
                            + leafName()
                            + "] of type ["
                            + contentType()
                            + "] must not be empty"
                    );
                }
            });
        }

        protected Parameter<EndpointClusterState> configureModelSettingsParam() {
            return new Parameter<>(
                MODEL_SETTINGS_FIELD,
                true,
                () -> null,
                (n, c, o) -> SemanticTextField.parseModelSettingsFromMap(o),
                (b, n, v) -> {
                    if (v != null) {
                        b.field(MODEL_SETTINGS_FIELD, v, EndpointClusterState.withoutEndpointMetadata());
                    }
                },
                Objects::toString
            ).acceptsNull().setMergeValidator(SemanticFieldMapper::canMergeModelSettings);
        }

        protected Parameter<SemanticIndexOptions> configureIndexOptionsParam() {
            return buildIndexOptionsParam(SemanticFieldMapper::defaultIndexOptions, SemanticFieldMapper::defaultElementTypeToBfloat16);
        }

        /**
         * Builds the {@code index_options} parameter, resolving its serialized value from the current index options,
         * model settings, and the given hooks so subclasses can express only how they differ:
         * {@code defaultIndexOptionsResolver} computes the resolved defaults to serialize when no index options are
         * configured, and {@code bfloat16Resolver} decides whether an unconfigured {@code element_type} should default
         * to {@code bfloat16} when explicit dense_vector index options are set.
         */
        protected Parameter<SemanticIndexOptions> buildIndexOptionsParam(
            Function<EndpointClusterState, SemanticIndexOptions> defaultIndexOptionsResolver,
            Predicate<DenseVectorFieldMapper.ElementType> bfloat16Resolver
        ) {
            return new Parameter<>(
                INDEX_OPTIONS_FIELD,
                true,
                () -> null,
                (n, c, o) -> parseIndexOptionsFromMap(n, o, c, experimentalFeaturesEnabled),
                (b, n, v) -> {
                    throw new IllegalStateException("Serializer for [" + INDEX_OPTIONS_FIELD + "] should not be called");
                },
                Objects::toString
            ) {
                @Override
                protected void toXContent(XContentBuilder builder, boolean includeDefaults) throws IOException {
                    SemanticIndexOptions value = getValue();
                    if (includeDefaults || isConfigured()) {
                        EndpointClusterState resolvedModelSettings = getResolvedModelSettings(null, false);
                        if (value == null) {
                            // Default value, serialize resolved defaults
                            value = defaultIndexOptionsResolver.apply(resolvedModelSettings);
                        } else if (value.type() == SemanticIndexOptions.SupportedIndexOptions.DENSE_VECTOR) {
                            ExtendedDenseVectorIndexOptions innerIndexOptions = getExtendedDenseVectorIndexOptions(value);
                            DenseVectorFieldMapper.ElementType elementTypeOverride = innerIndexOptions.getElementType();
                            DenseVectorFieldMapper.DenseVectorIndexOptions dvio = innerIndexOptions.getBaseIndexOptions();

                            if (resolvedModelSettings == null) {
                                throw new IllegalStateException("Model settings should be resolvable when explicit index options are set");
                            }

                            if (includeDefaults
                                && elementTypeOverride == null
                                && bfloat16Resolver.test(resolvedModelSettings.elementType())) {
                                value = new SemanticIndexOptions(
                                    SemanticIndexOptions.SupportedIndexOptions.DENSE_VECTOR,
                                    new ExtendedDenseVectorIndexOptions(dvio, DenseVectorFieldMapper.ElementType.BFLOAT16)
                                );
                            }
                        }

                        builder.field(INDEX_OPTIONS_FIELD, value);
                    }
                }
            }.acceptsNull();
        }

        protected Parameter<ChunkingSettings> configureChunkingSettingsParam() {
            return new Parameter<>(
                CHUNKING_SETTINGS_FIELD,
                true,
                () -> null,
                (n, c, o) -> SemanticTextField.parseChunkingSettingsFromMap(o),
                XContentBuilder::field,
                Objects::toString
            ).acceptsNull();
        }

        protected Parameter<Map<String, String>> configureMetaParam() {
            return Parameter.metaParam();
        }

        protected ObjectMapper.Builder getInferenceFieldBuilder(MapperBuilderContext context) {
            var resolvedModelSettings = getResolvedModelSettings(context.getMergeReason(), false);
            return new ObjectMapper.Builder(INFERENCE_FIELD, Explicit.of(ObjectMapper.Subobjects.ENABLED)).dynamic(
                ObjectMapper.Dynamic.FALSE
            ).add(createChunksField(resolvedModelSettings));
        }

        /**
         * Returns the {@link EndpointClusterState} defined in this builder if set;
         * otherwise, resolves and returns the settings from the registry.
         * <p>
         * Returns {@code null} when the settings cannot be resolved (during mapping recovery, or when
         * the referenced inference endpoint is not registered). Callers decide how to handle this:
         * some defer (e.g. embedding field creation waits until the endpoint exists), while others
         * fail loudly (e.g. explicit index options validation requires a resolvable model).
         */
        protected EndpointClusterState getResolvedModelSettings(@Nullable MapperService.MergeReason mergeReason, boolean logWarning) {
            if (modelSettings.get() != null) {
                return modelSettings.get();
            }

            if (Objects.equals(mergeReason, MapperService.MergeReason.MAPPING_RECOVERY)) {
                // the model registry is not available yet
                return null;
            }

            try {
                return modelRegistry.getEndpointClusterState(inferenceId.get());
            } catch (ResourceNotFoundException exc) {
                if (logWarning) {
                    logger().warn(
                        "The field [{}] references an unknown inference ID [{}]. "
                            + "Indexing and querying this field will not work correctly until the corresponding "
                            + "inference endpoint is created.",
                        leafName(),
                        inferenceId.get()
                    );
                }
                return null;
            }
        }

        protected NestedObjectMapper.Builder createChunksField(@Nullable EndpointClusterState resolvedModelSettings) {
            NestedObjectMapper.Builder chunksField = new NestedObjectMapper.Builder(
                CHUNKS_FIELD,
                indexVersionCreated,
                bitSetProducer,
                indexSettings
            );
            chunksField.dynamic(ObjectMapper.Dynamic.FALSE);
            if (resolvedModelSettings != null) {
                chunksField.add(createEmbeddingsField(resolvedModelSettings));
            }
            chunksField.add(new OffsetSourceFieldMapper.Builder(CHUNKED_OFFSET_FIELD));
            return chunksField;
        }

        protected Mapper.Builder createEmbeddingsField(EndpointClusterState modelSettings) {
            if (modelSettings.taskType() != TaskType.EMBEDDING) {
                throw new IllegalArgumentException("Invalid task_type in model_settings [" + modelSettings.taskType() + "]");
            }

            DenseVectorFieldMapper.Builder denseVectorMapperBuilder = new DenseVectorFieldMapper.Builder(
                CHUNKED_EMBEDDINGS_FIELD,
                indexVersionCreated,
                indexSettings.getMode(),
                false,
                experimentalFeaturesEnabled,
                vectorsFormatProviders,
                false
            );
            ExtendedDenseVectorIndexOptions extendedIndexOptions = indexOptions.get() != null
                ? getExtendedDenseVectorIndexOptions(indexOptions.get())
                : null;
            DENSE_VECTOR_MAPPER_CONFIGURATOR.configure(denseVectorMapperBuilder, indexVersionCreated, modelSettings, extendedIndexOptions);

            return denseVectorMapperBuilder;
        }

        protected void setInferenceFieldBuilder(ObjectMapper.Builder inferenceFieldBuilder) {
            this.inferenceFieldBuilder = inferenceFieldBuilder;
        }

        @Override
        protected void mergeFromBuilder(FieldMapper.Builder incoming, Conflicts conflicts, MapperMergeContext mergeContext) {
            Builder semanticIncoming = (Builder) incoming;

            // Keep the existing inference_id when omitted: the default may now resolve to a different endpoint
            if (semanticIncoming.inferenceId.isSet() == false) {
                semanticIncoming.setInferenceId(inferenceId.get());
            }
            final boolean isInferenceIdUpdate = semanticIncoming.inferenceId.get().equals(inferenceId.get()) == false;
            final boolean hasExplicitModelSettings = modelSettings.get() != null;

            if (isInferenceIdUpdate && hasExplicitModelSettings) {
                validateModelsAreCompatibleWhenInferenceIdIsUpdated(semanticIncoming.inferenceId.get(), conflicts);
                // As the mapper previously had explicit model settings, we need to apply to the new merged mapper
                // the resolved model settings if not explicitly set.
                if (semanticIncoming.modelSettings.get() == null) {
                    semanticIncoming.setModelSettings(modelRegistry.getEndpointClusterState(semanticIncoming.inferenceId.get()));
                }
            } else if (semanticIncoming.modelSettings.get() == null && modelSettings.get() != null) {
                semanticIncoming.setModelSettings(modelSettings.get());
            }

            // We make sure to merge the inference field first to catch any model conflicts.
            // If inference_id is updated and there are no explicit model settings, we should be
            // able to switch to the new inference field without the need to check for conflicts.
            if (isInferenceIdUpdate == false || hasExplicitModelSettings) {
                mergeInferenceFieldFromBuilder(mergeContext, semanticIncoming);
            }

            super.mergeFromBuilder(incoming, conflicts, mergeContext);
            conflicts.check();
        }

        private void validateModelsAreCompatibleWhenInferenceIdIsUpdated(String newInferenceId, Conflicts conflicts) {
            EndpointClusterState currentModelSettings = modelSettings.get();
            EndpointClusterState updatedModelSettings = modelRegistry.getEndpointClusterState(newInferenceId);
            if (currentModelSettings != null && updatedModelSettings == null) {
                throw new IllegalArgumentException(
                    "Cannot update ["
                        + contentType()
                        + "] field ["
                        + leafName()
                        + "] because inference endpoint ["
                        + newInferenceId
                        + "] does not exist."
                );
            }
            if (canMergeModelSettings(currentModelSettings, updatedModelSettings, conflicts) == false) {
                throw new IllegalArgumentException(
                    "Cannot update ["
                        + contentType()
                        + "] field ["
                        + leafName()
                        + "] because inference endpoint ["
                        + inferenceId.get()
                        + "] with model settings ["
                        + currentModelSettings
                        + "] is not compatible with new inference endpoint ["
                        + newInferenceId
                        + "] with model settings ["
                        + updatedModelSettings
                        + "]."
                );
            }
        }

        private void mergeInferenceFieldFromBuilder(MapperMergeContext mapperMergeContext, Builder semanticIncoming) {
            try {
                var childContext = mapperMergeContext.createChildContext(semanticIncoming.leafName(), ObjectMapper.Dynamic.FALSE);
                var existingObjBuilder = getInferenceFieldBuilder(childContext.getMapperBuilderContext());
                var incomingObjBuilder = semanticIncoming.getInferenceFieldBuilder(childContext.getMapperBuilderContext());
                var mergedBuilder = (ObjectMapper.Builder) existingObjBuilder.mergeWith(incomingObjBuilder, childContext);
                setInferenceFieldBuilder(mergedBuilder);
            } catch (Exception e) {
                String errorMessage = e.getMessage() != null
                    ? e.getMessage().replaceAll(SemanticTextField.getEmbeddingsFieldName(""), "")
                    : "";
                throw new IllegalArgumentException(errorMessage, e);
            }
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { inferenceId, searchInferenceId, modelSettings, chunkingSettings, indexOptions, meta };
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public SemanticFieldMapper build(MapperBuilderContext context) {
            var resolvedModelSettings = getResolvedModelSettings(context.getMergeReason(), true);
            if (resolvedModelSettings != null) {
                validateTaskType(resolvedModelSettings);
            }

            // If index_options are specified by the user, we will validate them against the model settings to ensure compatibility.
            // We do not serialize or otherwise store model settings at this time, this happens when the underlying vector field is created.
            if (context.getMergeReason() != MapperService.MergeReason.MAPPING_RECOVERY) {
                validateIndexOptions(resolvedModelSettings);
            }

            final String fullName = context.buildFullName(leafName());
            if (context.isInNestedContext()) {
                // If we ever support inference fields in nested contexts, intercepted query rewriting will have to be adjusted accordingly.
                throw new IllegalArgumentException(contentType() + " field [" + fullName + "] cannot be nested");
            }

            var childContext = context.createChildContext(leafName(), ObjectMapper.Dynamic.FALSE);
            final ObjectMapper inferenceField = inferenceFieldBuilder != null
                ? inferenceFieldBuilder.build(childContext)
                : getInferenceFieldBuilder(childContext).build(childContext);

            return buildMapper(fullName, inferenceField, builderParams(this, context), context.isSourceColumnarStored());
        }

        protected void validateTaskType(EndpointClusterState modelSettings) {
            if (modelSettings.taskType() != EMBEDDING) {
                throw new IllegalArgumentException(
                    "Wrong [" + EndpointClusterState.TASK_TYPE_FIELD + "], expected " + EMBEDDING + ", got " + modelSettings.taskType()
                );
            }
        }

        protected void validateIndexOptions(EndpointClusterState modelSettings) {
            SemanticIndexOptions indexOptions = this.indexOptions.get();
            String inferenceId = this.inferenceId.get();

            if (indexOptions == null) {
                return;
            } else if (modelSettings == null) {
                throw new IllegalArgumentException(
                    "Model settings must be set to validate index options for inference ID [" + inferenceId + "]"
                );
            } else if (indexOptions.type() != SemanticIndexOptions.SupportedIndexOptions.DENSE_VECTOR) {
                throw new IllegalArgumentException(
                    "[" + contentType() + "] field [" + leafName() + "] does not support [" + indexOptions.type() + "] index options"
                );
            }

            DenseVectorFieldMapper.ElementType elementType = modelSettings.elementType();
            ExtendedDenseVectorIndexOptions innerIndexOptions = getExtendedDenseVectorIndexOptions(indexOptions);
            if (innerIndexOptions.getElementType() != null) {
                validateElementTypeOverride(elementType, innerIndexOptions.getElementType());
                elementType = innerIndexOptions.getElementType();
            }

            DenseVectorFieldMapper.DenseVectorIndexOptions denseVectorIndexOptions = innerIndexOptions.getBaseIndexOptions();
            if (denseVectorIndexOptions != null) {
                denseVectorIndexOptions.validate(elementType, modelSettings.dimensions(), true);
            }
        }

        protected SemanticFieldMapper buildMapper(
            String fullName,
            ObjectMapper inferenceField,
            BuilderParams builderParams,
            boolean sourceColumnarStored
        ) {
            return new SemanticFieldMapper(
                leafName(),
                new SemanticFieldType(
                    fullName,
                    inferenceId.getValue(),
                    searchInferenceId.getValue(),
                    modelSettings.getValue(),
                    chunkingSettings.getValue(),
                    indexOptions.getValue(),
                    inferenceField,
                    // the semantic field always stores its input in doc values (written and read only under synthetic source or columnar)
                    true,
                    ColumnarDocValuesFormatSelector.useColumnarCodec(indexSettings),
                    meta.getValue()
                ),
                builderParams,
                indexVersionCreated,
                indexSettings.getMode(),
                sourceColumnarStored
            );
        }

        protected Logger logger() {
            return SemanticFieldMapper.logger;
        }

        protected static void validateElementTypeOverride(
            DenseVectorFieldMapper.ElementType modelElementType,
            DenseVectorFieldMapper.ElementType overrideElementType
        ) {
            boolean valid;
            if (modelElementType == DenseVectorFieldMapper.ElementType.FLOAT) {
                valid = overrideElementType == DenseVectorFieldMapper.ElementType.FLOAT
                    || overrideElementType == DenseVectorFieldMapper.ElementType.BFLOAT16;
            } else {
                valid = overrideElementType == modelElementType;
            }

            if (valid == false) {
                throw new IllegalArgumentException(
                    "Model element type [" + modelElementType + "] is incompatible with element type override [" + overrideElementType + "]"
                );
            }
        }
    }

    protected final IndexVersion indexCreatedVersion;
    protected final IndexMode indexMode;
    /** Whether the original input is left out of the {@code columnar_stored} {@code _source} and patched back from doc values. */
    private final boolean patchedIntoSource;

    SemanticFieldMapper(
        String simpleName,
        SemanticFieldType mappedFieldType,
        BuilderParams builderParams,
        IndexVersion indexCreatedVersion,
        IndexMode indexMode,
        boolean sourceColumnarStored
    ) {
        super(simpleName, mappedFieldType, builderParams);
        ensureMultiFields(builderParams.multiFields().iterator());
        this.indexCreatedVersion = indexCreatedVersion;
        this.indexMode = indexMode;
        this.patchedIntoSource = sourceColumnarStored && mappedFieldType.storesOriginalValuesInDocValues;
    }

    private void ensureMultiFields(Iterator<FieldMapper> mappers) {
        while (mappers.hasNext()) {
            var mapper = mappers.next();
            if (mapper.leafName().equals(INFERENCE_FIELD)) {
                throw new IllegalArgumentException(
                    "Field ["
                        + mapper.fullPath()
                        + "] is already used by another field ["
                        + fullPath()
                        + "] internally. Please choose a different name."
                );
            }
        }
    }

    @Override
    public Iterator<Mapper> iterator() {
        List<Mapper> mappers = new ArrayList<>();
        Iterator<Mapper> m = super.iterator();
        while (m.hasNext()) {
            mappers.add(m.next());
        }
        mappers.add(fieldType().getInferenceField());
        return mappers.iterator();
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    public SemanticFieldType fieldType() {
        return (SemanticFieldType) super.fieldType();
    }

    @Override
    public InferenceFieldMetadata getMetadata(Set<String> sourcePaths) {
        String[] copyFields = sourcePaths.toArray(String[]::new);
        // ensure consistent order
        Arrays.sort(copyFields);
        ChunkingSettings fieldTypeChunkingSettings = fieldType().getChunkingSettings();
        Map<String, Object> asMap = fieldTypeChunkingSettings != null ? fieldTypeChunkingSettings.asMap() : null;

        return new InferenceFieldMetadata(fullPath(), fieldType().getInferenceId(), fieldType().getSearchInferenceId(), copyFields, asMap);
    }

    @Override
    protected void doValidate(MappingLookup mappers) {
        String fullPath = mappers.isMultiField(fullPath()) ? mappers.parentField(fullPath()) : fullPath();
        String leafName = mappers.getMapper(fullPath).leafName();
        int parentPathIndex = fullPath.lastIndexOf(leafName);
        if (parentPathIndex > 0) {
            String parentName = fullPath.substring(0, parentPathIndex - 1);
            // Check that the parent object field allows subobjects.
            // Subtract one from the parent path index to omit the trailing dot delimiter.
            ObjectMapper parentMapper = mappers.objectMappers().get(parentName);
            if (parentMapper == null) {
                throw new IllegalStateException(contentType() + " field [" + fullPath() + "] does not have a parent object mapper");
            }

            if (parentMapper.subobjects() == ObjectMapper.Subobjects.DISABLED) {
                throw new IllegalArgumentException(
                    contentType() + " field [" + fullPath() + "] cannot be in an object field with subobjects disabled"
                );
            }
        }
    }

    @Override
    protected boolean supportsParsingObject() {
        // A semantic value can be an object (an InferenceString, e.g. a base64 data URI image), so the field parses it itself rather
        // than have it flattened into dotted sub-fields under subobjects:false (which columnar index modes use).
        return true;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        // The inference results are parsed separately (via parseCreateFieldFromContext); here we only persist the field's original
        // input value(s) so that _source can be rebuilt from doc values in synthetic-source and columnar indices.
        if (storeOriginalValueForSyntheticSource(context) == false) {
            context.parser().skipChildren();
        }
    }

    /**
     * Stores the current field value in the internal binary doc values store when {@code _source} is reconstructed from doc values.
     * Returns {@code true} if the value was consumed (and stored), {@code false} if the caller should handle the value itself.
     */
    private boolean storeOriginalValueForSyntheticSource(DocumentParserContext context) throws IOException {
        if (storesOriginalValuesInDocValues() == false) {
            return false;
        }
        if (context.mappingLookup().isSourceSynthetic() == false && context.mappingLookup().isSourceColumnarStored() == false) {
            return false;
        }
        final XContentParser parser = context.parser();
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            return false;
        }
        // A semantic value is either raw text or an InferenceString object (e.g. a base64 data URI image). Parse the object directly
        // from the token stream (the document parser does not support map()).
        final Object value = parser.currentToken() == XContentParser.Token.START_OBJECT
            ? InferenceString.PARSER.parse(parser, null)
            : parser.text();
        recordOriginalValue(context, SemanticOriginalValueEncoder.encode(value));
        return true;
    }

    /**
     * Adds one original input value to the internal binary doc values store, in document order and keeping duplicates, so a
     * multi-valued field round-trips exactly.
     */
    protected final void recordOriginalValue(DocumentParserContext context, BytesRef value) {
        final String fieldName = SemanticTextField.getOriginalValuesFieldName(fullPath());
        final MultiValuedBinaryDocValuesField.ValueOrdering ordering = MultiValuedBinaryDocValuesField.ValueOrdering.UNSORTED;
        if (fieldType().columnarOriginalValues == false) {
            MultiValuedBinaryDocValuesField.addToBinaryFieldInDoc(context.doc(), fieldName, value, ordering, indexCreatedVersion);
        } else if (context.isPartOfArray()) {
            ColumnarBinaryDocValuesField.recordValue(context.doc(), fieldName, value, ordering);
        } else {
            ColumnarBinaryDocValuesField.recordSingleValue(context.doc(), fieldName, value, ordering);
        }
    }

    @Override
    public StringColumnOptions internalColumnarStringOptions(String fieldName) {
        return fieldType().columnarOriginalValues && fieldName.equals(SemanticTextField.getOriginalValuesFieldName(fullPath()))
            ? StringColumnOptions.PAYLOADS
            : null;
    }

    @Override
    public SourceLoader.SyntheticVectorsLoader syntheticVectorsLoader() {
        if (patchedIntoSource == false) {
            return null;
        }
        final CheckedFunction<BytesRef, Object, IOException> decoder = fieldType().inputDecoder();
        return context -> {
            final SortableBinaryDocValues values = fieldType().originalValues(context.reader());
            return (doc, acc) -> {
                if (values.advanceExact(doc) == false) {
                    return;
                }
                final int count = values.docValueCount();
                if (count == 1) {
                    acc.add(new SourceLoader.LeafSyntheticVectorPath(fullPath(), decoder.apply(values.nextValue())));
                    return;
                }
                final List<Object> list = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    list.add(decoder.apply(values.nextValue()));
                }
                acc.add(new SourceLoader.LeafSyntheticVectorPath(fullPath(), list));
            };
        };
    }

    /**
     * Whether this field stores its original input value(s) in an internal binary doc values store rather than {@code _source}.
     * The base {@code semantic} field always does; the value is only written and read under synthetic source or columnar.
     * Subclasses override this to gate on the index version when older indices kept the input in {@code _source}, as
     * {@code semantic_text} does.
     */
    protected boolean storesOriginalValuesInDocValues() {
        return true;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (storesOriginalValuesInDocValues()) {
            // _source is rebuilt from a single loader over the original input column only. The field's internal inference sub-fields
            // (the inference object, chunks, embeddings, offsets) are sub-mappers exposed via iterator() - like multi-fields, they are
            // not object-tree children, so synthetic source never reconstructs them into _source (_inference_fields is added
            // separately at fetch). columnar_stored runs this same loader at ingest, so it omits them identically.
            final String fieldName = SemanticTextField.getOriginalValuesFieldName(fullPath());
            return new SyntheticSourceSupport.Native(
                () -> new CompositeSyntheticFieldLoader(
                    leafName(),
                    fullPath(),
                    fieldType().columnarOriginalValues ? new ColumnarPayloadBinaryDocValuesSyntheticFieldLoaderLayer(fieldName) {
                        @Override
                        protected void writeValue(XContentBuilder b, BytesRef value) throws IOException {
                            writeOriginalValue(b, value);
                        }
                    } : new BinaryDocValuesSyntheticFieldLoaderLayer(fieldName, indexCreatedVersion) {
                        @Override
                        protected void writeValue(XContentBuilder b, BytesRef value) throws IOException {
                            writeOriginalValue(b, value);
                        }
                    }
                )
            );
        }
        return super.syntheticSourceSupport();
    }

    /**
     * Writes a single stored original value back to {@code _source} when it is rebuilt from doc values. The base {@code semantic} field
     * decodes the encoder's binary form (text or a data URI object); {@code semantic_text} overrides this to write its raw UTF-8 input.
     */
    protected void writeOriginalValue(XContentBuilder b, BytesRef value) throws IOException {
        SemanticOriginalValueEncoder.decodeAndWrite(value, b);
    }

    protected SemanticTextField.ParserContext getParserContext(DocumentParserContext context) {
        return new SemanticTextField.ParserContext(false, fullPath(), context.parser().contentType());
    }

    protected SemanticTextField parseSemanticTextField(DocumentParserContext context) throws IOException {
        XContentParser parser = context.parser();
        if (parser.currentToken() == XContentParser.Token.VALUE_NULL) {
            return null;
        }

        boolean isWithinLeaf = context.path().isWithinLeafObject();
        try {
            context.path().setWithinLeafObject(true);
            return SemanticTextField.parse(context.parser(), getParserContext(context));
        } finally {
            context.path().setWithinLeafObject(isWithinLeaf);
        }
    }

    protected void parseCreateFieldFromContext(DocumentParserContext context, SemanticTextField field, XContentLocation xContentLocation)
        throws IOException {
        final String fullFieldName = fieldType().name();
        if (field.inference().inferenceId().equals(fieldType().getInferenceId()) == false) {
            throw new DocumentParsingException(
                xContentLocation,
                Strings.format(
                    "The configured %s [%s] for field [%s] doesn't match the %s [%s] reported in the document.",
                    INFERENCE_ID_FIELD,
                    field.inference().inferenceId(),
                    fullFieldName,
                    INFERENCE_ID_FIELD,
                    fieldType().getInferenceId()
                )
            );
        }

        final SemanticFieldMapper mapper;
        if (fieldType().getModelSettings() == null && field.inference().modelSettings() != null) {
            mapper = addDynamicUpdate(context, field);
        } else {
            Conflicts conflicts = new Conflicts(fullFieldName);
            canMergeModelSettings(fieldType().getModelSettings(), field.inference().modelSettings(), conflicts);
            try {
                conflicts.check();
            } catch (Exception exc) {
                throw incompatibleModelSettings(xContentLocation, exc);
            }
            mapper = this;
        }

        if (mapper.fieldType().getModelSettings() == null) {
            for (var chunkList : field.inference().chunks().values()) {
                if (chunkList.isEmpty() == false) {
                    throw new DocumentParsingException(
                        xContentLocation,
                        "[" + MODEL_SETTINGS_FIELD + "] must be set for field [" + fullFieldName + "] when chunks are provided"
                    );
                }
            }
        }

        var chunksField = mapper.fieldType().getChunksField();
        var embeddingsField = mapper.fieldType().getEmbeddingsField();
        for (var entry : field.inference().chunks().entrySet()) {
            for (var chunk : entry.getValue()) {
                var nestedContext = context.createNestedContext(chunksField);
                try (
                    XContentParser subParser = XContentHelper.createParserNotCompressed(
                        XContentParserConfiguration.EMPTY,
                        chunk.rawEmbeddings(),
                        context.parser().contentType()
                    )
                ) {
                    DocumentParserContext subContext = nestedContext.switchParser(subParser);
                    subParser.nextToken();
                    var embeddingsParseResult = embeddingsField.parse(subContext);
                    assert embeddingsParseResult instanceof FieldMapper.ParseResult.Indexed;
                }

                parseChunkValueReference(nestedContext, mapper.fieldType(), entry.getKey(), chunk);
            }
        }
    }

    protected void parseChunkValueReference(
        DocumentParserContext context,
        SemanticFieldType fieldType,
        String fieldName,
        SemanticTextField.Chunk chunk
    ) throws IOException {
        XContentType contentType = context.parser().contentType();
        FieldMapper offsetsField = fieldType.getOffsetsField();
        try (XContentBuilder builder = XContentFactory.contentBuilder(contentType)) {
            builder.startObject();
            builder.field("field", fieldName);
            if (chunk.inputIndex() != null) {
                builder.field("input_index", chunk.inputIndex());
            } else {
                builder.field("start", chunk.startOffset());
                builder.field("end", chunk.endOffset());
            }
            builder.endObject();
            try (
                XContentParser subParser = XContentHelper.createParserNotCompressed(
                    XContentParserConfiguration.EMPTY,
                    BytesReference.bytes(builder),
                    contentType
                )
            ) {
                DocumentParserContext subContext = context.switchParser(subParser);
                subParser.nextToken();
                var offsetsParseResult = offsetsField.parse(subContext);
                assert offsetsParseResult instanceof FieldMapper.ParseResult.Indexed;
            }
        }
    }

    private DocumentParsingException incompatibleModelSettings(XContentLocation location, Exception cause) {
        return new DocumentParsingException(
            location,
            "Incompatible model settings for field ["
                + fullPath()
                + "]. Check that the "
                + INFERENCE_ID_FIELD
                + " is not using different model settings",
            cause
        );
    }

    protected SemanticFieldMapper addDynamicUpdate(DocumentParserContext context, SemanticTextField field) {
        context.path().remove();
        try {
            Builder update;
            try {
                update = (Builder) context.updateMapping(
                    fullPath(),
                    builder -> ((Builder) builder).setInferenceId(field.inference().inferenceId())
                        .inferModelSettings(field.inference().modelSettings())
                );
            } catch (IllegalArgumentException exc) {
                throw incompatibleModelSettings(context.parser().getTokenLocation(), exc);
            }
            if (context.mappingLookup().isMultiField(fullPath())) {
                var fieldName = context.path().remove();
                try {
                    return update.build(context.createDynamicMapperBuilderContext());
                } finally {
                    context.path().add(fieldName);
                }
            } else {
                return update.build(context.createDynamicMapperBuilderContext());
            }
        } finally {
            context.path().add(leafName());
        }
    }

    public static class SemanticFieldType extends SimpleMappedFieldType {
        protected final String inferenceId;
        protected final String searchInferenceId;
        protected final EndpointClusterState modelSettings;
        protected final ChunkingSettings chunkingSettings;
        protected final SemanticIndexOptions indexOptions;
        protected final ObjectMapper inferenceField;
        protected final boolean storesOriginalValuesInDocValues;
        /** Whether the original input is written as a ColumNAR payload column rather than with a {@code .counts} companion. */
        protected final boolean columnarOriginalValues;

        public SemanticFieldType(
            String name,
            String inferenceId,
            String searchInferenceId,
            EndpointClusterState modelSettings,
            ChunkingSettings chunkingSettings,
            SemanticIndexOptions indexOptions,
            ObjectMapper inferenceField,
            boolean storesOriginalValuesInDocValues,
            boolean columnarOriginalValues,
            Map<String, String> meta
        ) {
            super(name, IndexType.terms(true, false), false, meta);
            this.inferenceId = inferenceId;
            this.searchInferenceId = searchInferenceId;
            this.modelSettings = modelSettings;
            this.chunkingSettings = chunkingSettings;
            this.indexOptions = indexOptions;
            this.inferenceField = inferenceField;
            this.storesOriginalValuesInDocValues = storesOriginalValuesInDocValues;
            this.columnarOriginalValues = storesOriginalValuesInDocValues && columnarOriginalValues;
        }

        /** How the original input is framed in its internal binary doc values store. */
        protected BinaryDocValuesFormat originalValuesFormat() {
            return columnarOriginalValues ? BinaryDocValuesFormat.COLUMNAR_PAYLOAD : BinaryDocValuesFormat.SEPARATE_COUNT;
        }

        /** The original input values of one segment, in document order. */
        SortableBinaryDocValues originalValues(LeafReader reader) throws IOException {
            final String fieldName = SemanticTextField.getOriginalValuesFieldName(name());
            return columnarOriginalValues
                ? SortableBinaryDocValues.forFormat(reader, fieldName, IndexVersion.current(), BinaryDocValuesFormat.COLUMNAR_PAYLOAD)
                : MultiValuedSortableBinaryDocValues.fromMultiValued(reader, fieldName);
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public String getDefaultHighlighter() {
            return SemanticTextHighlighter.NAME;
        }

        public String getInferenceId() {
            return inferenceId;
        }

        public String getSearchInferenceId() {
            return searchInferenceId == null ? inferenceId : searchInferenceId;
        }

        public EndpointClusterState getModelSettings() {
            return modelSettings;
        }

        public ChunkingSettings getChunkingSettings() {
            return chunkingSettings;
        }

        public SemanticIndexOptions getIndexOptions() {
            return indexOptions;
        }

        public ObjectMapper getInferenceField() {
            return inferenceField;
        }

        public NestedObjectMapper getChunksField() {
            return (NestedObjectMapper) inferenceField.getMapper(CHUNKS_FIELD);
        }

        public FieldMapper getEmbeddingsField() {
            return (FieldMapper) getChunksField().getMapper(CHUNKED_EMBEDDINGS_FIELD);
        }

        public FieldMapper getOffsetsField() {
            return (FieldMapper) getChunksField().getMapper(CHUNKED_OFFSET_FIELD);
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            throw new IllegalArgumentException(typeName() + " fields do not support term query");
        }

        @Override
        public Query existsQuery(SearchExecutionContext context) {
            // If this field has never seen inference results (no model settings), there are no values yet
            if (modelSettings == null) {
                return Queries.NO_DOCS_INSTANCE;
            }

            return NestedQueryBuilder.toQuery(
                (c -> getEmbeddingsField().fieldType().existsQuery(c)),
                getChunksFieldName(name()),
                ScoreMode.None,
                false,
                context
            );
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            throw new IllegalArgumentException("[" + typeName() + "] fields do not support sorting, scripting or aggregating");
        }

        @Override
        public boolean fieldHasValue(FieldInfos fieldInfos) {
            return fieldInfos.fieldInfo(getEmbeddingsFieldName(name())) != null;
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            if (format == null) {
                return valueFetcher(context);
            }

            return switch (format) {
                case CHUNKS_FORMAT -> new ChunkValuesSemanticFieldValueFetcher(this, getChunksField().bitsetProducer(), context.searcher());
                case EMBEDDINGS_FORMAT -> new EmbeddingsSemanticFieldValueFetcher(
                    this,
                    getChunksField().bitsetProducer(),
                    context.searcher()
                );
                default -> throw new IllegalArgumentException(
                    "Unknown format ["
                        + format
                        + "] for field ["
                        + name()
                        + "], only ["
                        + CHUNKS_FORMAT
                        + "] and ["
                        + EMBEDDINGS_FORMAT
                        + "] are supported."
                );
            };
        }

        @Override
        public FieldAndFormat embeddingsFieldAndFormat(@Nullable VectorType vectorType) {
            // The vector type this field produces is determined by the inference endpoint's task type. When there are no model settings
            // the field has no indexed values and has never seen inference results from the endpoint; the fetcher will short-circuit at
            // fetch time and return empty.
            if (vectorType != null && modelSettings != null) {
                VectorType producedVectorType = VectorType.fromTaskType(modelSettings.taskType());
                if (producedVectorType == null) {
                    throw new IllegalStateException(
                        "Field ["
                            + name()
                            + "] is configured to use an inference endpoint with an unsupported task type ["
                            + modelSettings.taskType()
                            + "]"
                    );
                }

                if (vectorType != producedVectorType) {
                    throw new IllegalArgumentException(
                        "Field ["
                            + name()
                            + "] of type ["
                            + typeName()
                            + "] produces incompatible embeddings (requested: ["
                            + vectorType
                            + "], produced: ["
                            + producedVectorType
                            + "])"
                    );
                }
            }

            return new FieldAndFormat(name(), EMBEDDINGS_FORMAT);
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            return new BlockSourceReader.BytesRefsBlockLoader(valueFetcher(blContext), BlockSourceReader.lookupMatchingAll());
        }

        protected ValueFetcher valueFetcher(SearchExecutionContext context) {
            if (readsOriginalValuesFromDocValues(context)) {
                // When _source is rebuilt from doc values, read the original value straight from the binary store so retrieval does not
                // have to rebuild _source.
                return new OriginalValuesDocValuesFetcher(this, inputDecoder());
            }
            return new OriginalValuesSemanticFieldValueFetcher(name(), context);
        }

        /**
         * Fetches the field's original values without expanding its source paths to include {@code copy_to} sources. A multi-field's
         * binary input store can still inherit values copied to its parent; chunk readers must select the representation through
         * {@link SemanticFieldContent#chunkContentSource} first.
         */
        protected ValueFetcher directValueFetcher(SearchExecutionContext context) {
            return directValueFetcher(
                readsOriginalValuesFromDocValues(context),
                context.isSourceEnabled(),
                context.parentPath(name()),
                context.getIndexSettings().getIgnoredSourceFormat()
            );
        }

        /**
         * Same as {@link #directValueFetcher(SearchExecutionContext)}, for block loaders, which have no {@link SearchExecutionContext}.
         * It deliberately does not use {@link MappedFieldType.BlockLoaderContext#sourcePaths}, which also names {@code copy_to} sources.
         */
        ValueFetcher directValueFetcher(MappedFieldType.BlockLoaderContext blContext) {
            return directValueFetcher(
                readsOriginalValuesFromDocValues(blContext),
                blContext.mappingLookup().isSourceEnabled(),
                blContext.parentField(name()),
                blContext.indexSettings().getIgnoredSourceFormat()
            );
        }

        private ValueFetcher directValueFetcher(
            boolean readsFromDocValues,
            boolean sourceEnabled,
            @Nullable String parentPath,
            IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat
        ) {
            if (readsFromDocValues) {
                // Direct copies are excluded, but a multi-field can inherit values copied to its parent. Chunk readers must
                // select the preserved parent source for those documents before choosing this fetcher.
                return new OriginalValuesDocValuesFetcher(this, inputDecoder());
            }

            final Set<String> sourcePaths;
            if (sourceEnabled) {
                // A multi-field's values live under its parent's path in _source
                sourcePaths = Set.of(parentPath != null ? parentPath : name());
            } else {
                sourcePaths = Set.of();
            }

            return new OriginalValuesSemanticFieldValueFetcher(sourcePaths, ignoredSourceFormat);
        }

        protected boolean readsOriginalValuesFromDocValues(SearchExecutionContext context) {
            return readsOriginalValuesFromDocValues(context.getMappingLookup());
        }

        /** Same decision as {@link #readsOriginalValuesFromDocValues(SearchExecutionContext)}, for block loaders. */
        boolean readsOriginalValuesFromDocValues(MappedFieldType.BlockLoaderContext blContext) {
            return readsOriginalValuesFromDocValues(blContext.mappingLookup());
        }

        boolean readsOriginalValuesFromDocValues(MappingLookup mappingLookup) {
            return storesOriginalValuesInDocValues && (mappingLookup.isSourceSynthetic() || mappingLookup.isSourceColumnarStored());
        }

        /** Decodes a value stored in the binary doc-values store into its {@code _source} form; {@code semantic} uses the encoder. */
        protected CheckedFunction<BytesRef, Object, IOException> inputDecoder() {
            return SemanticOriginalValueEncoder::decode;
        }

        protected ValueFetcher valueFetcher(MappedFieldType.BlockLoaderContext blContext) {
            return new OriginalValuesSemanticFieldValueFetcher(
                blContext.sourcePaths(name()),
                blContext.indexSettings().getIgnoredSourceFormat()
            );
        }

        /**
         * Build a {@link QueryBuilder} that executes a semantic search for the given inference results against this field.
         * The query wraps a task-type-appropriate child query (KNN or sparse vector) inside a {@link NestedQueryBuilder}.
         */
        public QueryBuilder semanticQuery(InferenceResults inferenceResults, Integer requestSize, float boost, String queryName) {
            String nestedFieldPath = getChunksFieldName(name());
            String inferenceResultsFieldName = getEmbeddingsFieldName(name());
            QueryBuilder childQueryBuilder;

            if (modelSettings == null) {
                // No inference results have been indexed yet
                childQueryBuilder = new MatchNoneQueryBuilder();
            } else {
                childQueryBuilder = switch (modelSettings.taskType()) {
                    case SPARSE_EMBEDDING -> {
                        yield new SparseVectorQueryBuilder(
                            inferenceResultsFieldName,
                            sparseQueryTokens(inferenceResults),
                            null,
                            null,
                            null,
                            null
                        );
                    }
                    case TEXT_EMBEDDING, EMBEDDING -> {
                        float[] inference = denseQueryVector(inferenceResults);

                        Integer k = requestSize;
                        if (k != null) {
                            // Ensure that k is at least the default size so that aggregations work when size is set to 0 in the request
                            k = Math.max(k, DEFAULT_SIZE);
                        }

                        yield new KnnVectorQueryBuilder(inferenceResultsFieldName, inference, k, null, null, null, null)
                            .setAutoPrefilteringEnabled(true);
                    }
                    default -> throw new IllegalStateException(
                        "Field ["
                            + name()
                            + "] is configured to use an inference endpoint with an unsupported task type ["
                            + modelSettings.taskType()
                            + "]"
                    );
                };
            }

            return new NestedQueryBuilder(nestedFieldPath, childQueryBuilder, ScoreMode.Max).boost(boost).queryName(queryName);
        }

        /**
         * The query vector of dense inference results, after checking that the results are dense and have the dimensions this field's
         * model settings declare. Shared by every caller that builds a vector query from inference results, so that all of them reject the
         * same mismatches.
         */
        public float[] denseQueryVector(InferenceResults inferenceResults) {
            if (inferenceResults instanceof MlDenseEmbeddingResults == false) {
                throw new IllegalArgumentException(
                    generateQueryInferenceResultsTypeMismatchMessage(inferenceResults, MlDenseEmbeddingResults.NAME)
                );
            }

            float[] inference = ((MlDenseEmbeddingResults) inferenceResults).getInferenceAsFloat();
            int dimensions = modelSettings.elementType().dims(inference.length);
            assert modelSettings.dimensions() != null : "Model settings should have dimensions set by now for text embedding models";
            if (dimensions != modelSettings.dimensions()) {
                throw new IllegalArgumentException(generateDimensionCountMismatchMessage(dimensions, modelSettings.dimensions()));
            }
            return inference;
        }

        /** The weighted tokens of sparse inference results, after checking that the results are sparse. */
        public List<WeightedToken> sparseQueryTokens(InferenceResults inferenceResults) {
            if (inferenceResults instanceof TextExpansionResults == false) {
                throw new IllegalArgumentException(
                    generateQueryInferenceResultsTypeMismatchMessage(inferenceResults, TextExpansionResults.NAME)
                );
            }
            return ((TextExpansionResults) inferenceResults).getWeightedTokens();
        }

        private String generateQueryInferenceResultsTypeMismatchMessage(InferenceResults inferenceResults, String expectedResultsType) {
            StringBuilder sb = new StringBuilder(
                "Field ["
                    + name()
                    + "] expected query inference results to be of type ["
                    + expectedResultsType
                    + "],"
                    + " got ["
                    + inferenceResults.getWriteableName()
                    + "]."
            );

            return generateInvalidQueryInferenceResultsMessage(sb);
        }

        private String generateDimensionCountMismatchMessage(int inferenceDimCount, int expectedDimCount) {
            StringBuilder sb = new StringBuilder(
                "Field ["
                    + name()
                    + "] expected query inference results with "
                    + expectedDimCount
                    + " dimensions, got "
                    + inferenceDimCount
                    + " dimensions."
            );

            return generateInvalidQueryInferenceResultsMessage(sb);
        }

        private String generateInvalidQueryInferenceResultsMessage(StringBuilder baseMessageBuilder) {
            if (searchInferenceId != null && searchInferenceId.equals(inferenceId) == false) {
                baseMessageBuilder.append(" Is the search inference endpoint [")
                    .append(searchInferenceId)
                    .append("] compatible with the inference endpoint [")
                    .append(inferenceId)
                    .append("]?");
            } else {
                baseMessageBuilder.append(" Has the configuration for inference endpoint [").append(inferenceId).append("] changed?");
            }

            return baseMessageBuilder.toString();
        }
    }

    public static boolean canMergeModelSettings(EndpointClusterState previous, EndpointClusterState current, Conflicts conflicts) {
        if (previous != null && current != null && previous.canMergeWith(current)) {
            return true;
        }
        if (previous == null || current == null) {
            return true;
        }
        conflicts.addConflict("model_settings", "");
        return false;
    }

    protected static SemanticIndexOptions parseIndexOptionsFromMap(
        String fieldName,
        Object node,
        MappingParserContext context,
        boolean experimentalFeaturesEnabled
    ) {
        if (node == null) {
            return null;
        }

        Map<String, Object> map = XContentMapValues.nodeMapValue(node, INDEX_OPTIONS_FIELD);
        if (map.size() != 1) {
            throw new IllegalArgumentException("Too many index options provided, found [" + map.keySet() + "]");
        }
        Map.Entry<String, Object> entry = map.entrySet().iterator().next();
        SemanticIndexOptions.SupportedIndexOptions indexOptions = SemanticIndexOptions.SupportedIndexOptions.fromValue(entry.getKey());
        @SuppressWarnings("unchecked")
        Map<String, Object> indexOptionsMap = (Map<String, Object>) entry.getValue();
        return new SemanticIndexOptions(
            indexOptions,
            indexOptions.parseIndexOptions(fieldName, indexOptionsMap, context, experimentalFeaturesEnabled)
        );
    }

    protected static ExtendedDenseVectorIndexOptions getExtendedDenseVectorIndexOptions(SemanticIndexOptions indexOptions) {
        IndexOptions innerIndexOptions = indexOptions.indexOptions();
        if (innerIndexOptions instanceof ExtendedDenseVectorIndexOptions edvio) {
            return edvio;
        }

        throw new IllegalStateException("Unexpected inner index options type [" + innerIndexOptions.getClass().getSimpleName() + "]");
    }

    private static boolean defaultElementTypeToBfloat16(DenseVectorFieldMapper.ElementType modelElementType) {
        return modelElementType == DenseVectorFieldMapper.ElementType.FLOAT;
    }

    private static SemanticIndexOptions defaultIndexOptions(EndpointClusterState modelSettings) {
        if (modelSettings != null && defaultElementTypeToBfloat16(modelSettings.elementType())) {
            return new SemanticIndexOptions(
                SemanticIndexOptions.SupportedIndexOptions.DENSE_VECTOR,
                new ExtendedDenseVectorIndexOptions(null, DenseVectorFieldMapper.ElementType.BFLOAT16)
            );
        }
        return null;
    }
}
