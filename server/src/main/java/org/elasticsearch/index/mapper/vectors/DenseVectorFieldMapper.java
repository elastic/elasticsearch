/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.vectors;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.KnnVectorsWriter;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.FloatDocValuesField;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentWriteState;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.knn.KnnSearchStrategy;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.search.SearchSliceMissingException;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.LuceneLongColumn;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.codec.vectors.BFloat16;
import org.elasticsearch.index.codec.vectors.diskbbq.AshConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfAutoCalibration;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfAutoCalibrationProfile;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfFlushConfigSource;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfMergeConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfQueryConfigResolver;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.index.codec.vectors.diskbbq.QuantEncoding;
import org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es97.ES970DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.es93.ES93BinaryQuantizedVectorsFormat;
import org.elasticsearch.index.codec.vectors.es93.ES93FlatVectorFormat;
import org.elasticsearch.index.codec.vectors.es93.ES93HnswBinaryQuantizedVectorsFormat;
import org.elasticsearch.index.codec.vectors.es93.ES93HnswVectorsFormat;
import org.elasticsearch.index.codec.vectors.es94.ES94HnswScalarQuantizedVectorsFormat;
import org.elasticsearch.index.codec.vectors.es94.ES94ScalarQuantizedVectorsFormat;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockSourceReader;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperFeatures;
import org.elasticsearch.index.mapper.MapperMergeContext;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MappingParser;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.SimpleMappedFieldType;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.DenseVectorBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.DenseVectorBlockLoaderProcessor;
import org.elasticsearch.index.mapper.blockloader.docvalues.DenseVectorFromBinaryBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.VectorType;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.search.vectors.CachingEnableFilterQuery;
import org.elasticsearch.search.vectors.DenseVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingChildrenIVFKnnByteSlicedVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingChildrenIVFKnnByteVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingChildrenIVFKnnFloatSlicedVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingChildrenIVFKnnFloatVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingParentBlockQuery;
import org.elasticsearch.search.vectors.ESDiversifyingChildrenByteKnnVectorQuery;
import org.elasticsearch.search.vectors.ESDiversifyingChildrenFloatKnnVectorQuery;
import org.elasticsearch.search.vectors.ESKnnByteVectorQuery;
import org.elasticsearch.search.vectors.ESKnnFloatVectorQuery;
import org.elasticsearch.search.vectors.IVFKnnByteSlicedVectorQuery;
import org.elasticsearch.search.vectors.IVFKnnByteVectorQuery;
import org.elasticsearch.search.vectors.IVFKnnFloatSlicedVectorQuery;
import org.elasticsearch.search.vectors.IVFKnnFloatVectorQuery;
import org.elasticsearch.search.vectors.PostFilterKnnQuery;
import org.elasticsearch.search.vectors.PostFilterableKnnQuery;
import org.elasticsearch.search.vectors.RescoreKnnVectorQuery;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.search.vectors.VectorSimilarityQuery;
import org.elasticsearch.simdvec.ESVectorUtil;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.FloatNarrowing;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParser.Token;
import org.elasticsearch.xcontent.XContentString;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_INDEX_VERSION_CREATED;
import static org.elasticsearch.common.Strings.format;
import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureExpectedToken;
import static org.elasticsearch.index.IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING;
import static org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat.MAX_VECTORS_PER_CLUSTER;
import static org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat.MIN_VECTORS_PER_CLUSTER;

/**
 * A {@link FieldMapper} for indexing a dense vector of floats.
 */
public class DenseVectorFieldMapper extends FieldMapper {
    public static final String COSINE_MAGNITUDE_FIELD_SUFFIX = "._magnitude";
    public static final int BBQ_MIN_DIMS = 64;
    public static final String CONFIDENCE_INTERVAL_DEPRECATION_MESSAGE =
        "Parameter [confidence_interval] in [index_options] for dense_vector field [{}] "
            + "is deprecated and will be removed in a future version";

    private static final int DEFAULT_BBQ_IVF_QUANTIZE_BITS = 1;

    /**
     * The heuristic to utilize when executing a filtered search against vectors indexed in an HNSW graph.
     */
    public enum FilterHeuristic {
        /**
         * This heuristic searches the entire graph, doing vector comparisons in all immediate neighbors
         * but only collects vectors that match the filtering criteria.
         */
        FANOUT {
            static final KnnSearchStrategy FANOUT_STRATEGY = new KnnSearchStrategy.Hnsw(0);

            @Override
            public KnnSearchStrategy getKnnSearchStrategy() {
                return FANOUT_STRATEGY;
            }
        },
        /**
         * This heuristic will only compare vectors that match the filtering criteria.
         */
        ACORN {
            static final KnnSearchStrategy ACORN_STRATEGY = new KnnSearchStrategy.Hnsw(60);

            @Override
            public KnnSearchStrategy getKnnSearchStrategy() {
                return ACORN_STRATEGY;
            }
        };

        public abstract KnnSearchStrategy getKnnSearchStrategy();
    }

    public static final Setting<FilterHeuristic> HNSW_FILTER_HEURISTIC = Setting.enumSetting(FilterHeuristic.class, s -> {
        IndexVersion version = SETTING_INDEX_VERSION_CREATED.get(s);
        if (version.onOrAfter(IndexVersions.DEFAULT_TO_ACORN_HNSW_FILTER_HEURISTIC)) {
            return FilterHeuristic.ACORN.toString();
        }
        return FilterHeuristic.FANOUT.toString();
    },
        "index.dense_vector.hnsw_filter_heuristic",
        fh -> {},
        Setting.Property.IndexScope,
        Setting.Property.ServerlessPublic,
        Setting.Property.Dynamic
    );

    public static final Setting<Boolean> HNSW_EARLY_TERMINATION = Setting.boolSetting(
        "index.dense_vector.hnsw_enable_early_termination",
        s -> {
            IndexVersion version = SETTING_INDEX_VERSION_CREATED.get(s);
            return String.valueOf(version.onOrAfter(IndexVersions.DEFAULT_HNSW_EARLY_TERMINATION));
        },
        Setting.Property.IndexScope,
        Setting.Property.ServerlessPublic,
        Setting.Property.Dynamic
    );

    /**
     * Selectivity threshold above which a filtered knn query is routed through the post-filter
     * pipeline: the vector search runs unfiltered, the filter is applied to the raw candidate set, and a
     * single retry round runs if the candidate pool is not filled (HNSW seeds that retry from its
     * round-0 matches; IVF just excludes the docs it already saw). Below this threshold the query stays
     * on the pre-filter path. Applies to both HNSW and {@code bbq_disk} (IVF) fields. The default
     * is {@link PostFilterKnnQuery#DEFAULT_POST_FILTERING_THRESHOLD}; {@code 1.0} turns post-filtering off.
     */
    public static final Setting<Float> POST_FILTER_SELECTIVITY_THRESHOLD = new Setting<>(
        "index.dense_vector.post_filter_selectivity_threshold",
        Float.toString(PostFilterKnnQuery.DEFAULT_POST_FILTERING_THRESHOLD),
        s -> {
            float value = Float.parseFloat(s);
            if ((value >= 0.0f && value <= 1.0f) == false) {
                throw new IllegalArgumentException(
                    "Failed to parse value ["
                        + s
                        + "] for setting [index.dense_vector.post_filter_selectivity_threshold] must be in [0.0, 1.0]"
                );
            }
            return value;
        },
        Setting.Property.IndexScope,
        Setting.Property.Dynamic,
        Setting.Property.ServerlessPublic
    );

    private static boolean hasRescoreIndexVersion(IndexVersion version) {
        return version.onOrAfter(IndexVersions.ADD_RESCORE_PARAMS_TO_QUANTIZED_VECTORS)
            || version.between(IndexVersions.ADD_RESCORE_PARAMS_TO_QUANTIZED_VECTORS_BACKPORT_8_X, IndexVersions.UPGRADE_TO_LUCENE_10_0_0);
    }

    private static boolean allowsZeroRescore(IndexVersion version) {
        return version.onOrAfter(IndexVersions.RESCORE_PARAMS_ALLOW_ZERO_TO_QUANTIZED_VECTORS)
            || version.between(
                IndexVersions.RESCORE_PARAMS_ALLOW_ZERO_TO_QUANTIZED_VECTORS_BACKPORT_8_X,
                IndexVersions.UPGRADE_TO_LUCENE_10_0_0
            );
    }

    private static boolean defaultOversampleForBBQ(IndexVersion version) {
        return version.onOrAfter(IndexVersions.DEFAULT_OVERSAMPLE_VALUE_FOR_BBQ)
            || version.between(IndexVersions.DEFAULT_OVERSAMPLE_VALUE_FOR_BBQ_BACKPORT_8_X, IndexVersions.UPGRADE_TO_LUCENE_10_0_0);
    }

    public static final IndexVersion MAGNITUDE_STORED_INDEX_VERSION = IndexVersions.V_7_5_0;
    public static final IndexVersion INDEXED_BY_DEFAULT_INDEX_VERSION = IndexVersions.FIRST_DETACHED_INDEX_VERSION;
    public static final IndexVersion NORMALIZE_COSINE = IndexVersions.NORMALIZED_VECTOR_COSINE;
    public static final IndexVersion DEFAULT_TO_INT8 = IndexVersions.DEFAULT_DENSE_VECTOR_TO_INT8_HNSW;
    public static final IndexVersion DEFAULT_TO_BBQ = IndexVersions.DEFAULT_DENSE_VECTOR_TO_BBQ_HNSW;
    public static final IndexVersion DEFAULT_TO_BBQ_DISK = IndexVersions.DEFAULT_DENSE_VECTOR_TO_BBQ_DISK;
    public static final IndexVersion LITTLE_ENDIAN_FLOAT_STORED_INDEX_VERSION = IndexVersions.V_8_9_0;
    public static final IndexVersion BFLOAT16_DEFAULT_INDEX_OPTIONS = IndexVersions.DENSE_VECTOR_BFLOAT16_DEFAULT_INDEX_OPTIONS;
    public static final IndexVersion BFLOAT16_DEFAULT_INDEX_OPTIONS_BACKPORT =
        IndexVersions.DENSE_VECTOR_BFLOAT16_DEFAULT_INDEX_OPTIONS_BACKPORT;
    public static final IndexVersion ES_VERSION_94 = IndexVersions.KEYWORD_FIELDS_KEEP_DUPLICATES_IN_BINARY_DOC_VALUES;

    public static final String CONTENT_TYPE = "dense_vector";
    public static final short MAX_DIMS_COUNT = 4096; // maximum allowed number of dimensions
    public static final int MAX_DIMS_COUNT_BIT = 4096 * Byte.SIZE; // maximum allowed number of dimensions

    // minimum number of dims for floats to be dynamically mapped to vector
    public static final short MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING = 128;
    // lower threshold used for vectordb index mode
    public static final short MIN_DIMS_FOR_DYNAMIC_FLOAT_MAPPING_VECTORDB = 32;
    public static final int MAGNITUDE_BYTES = 4;
    public static final int OVERSAMPLE_LIMIT = 10_000; // Max oversample allowed
    public static final float DEFAULT_OVERSAMPLE = 3.0F; // Default oversample value
    public static final boolean DEFAULT_ON_DISK_RESCORE = true;
    public static final int BBQ_DIMS_DEFAULT_THRESHOLD = 384; // Lower bound for dimensions for using bbq_hnsw as default index options

    private static DenseVectorFieldMapper toType(FieldMapper in) {
        return (DenseVectorFieldMapper) in;
    }

    public static class Builder extends FieldMapper.Builder {

        private final Parameter<ElementType> elementType;
        private final Parameter<Integer> dims;
        private final Parameter<VectorSimilarity> similarity;

        private final Parameter<DenseVectorIndexOptions> indexOptions;

        private final Parameter<Boolean> indexed;
        private final Parameter<Map<String, String>> meta = Parameter.metaParam();

        final IndexVersion indexVersionCreated;
        final IndexMode indexMode;
        final boolean isExcludeSourceVectors;
        final boolean experimentalFeaturesEnabled;
        private final List<VectorsFormatProvider> vectorsFormatProviders;

        private final boolean indexDisabledByDefault;

        public Builder(
            String name,
            IndexVersion indexVersionCreated,
            IndexMode indexMode,
            boolean isExcludeSourceVectors,
            boolean experimentalFeaturesEnabled,
            List<VectorsFormatProvider> vectorsFormatProviders,
            boolean indexDisabledByDefault
        ) {
            super(name);
            this.indexVersionCreated = indexVersionCreated;
            this.indexMode = indexMode == null ? IndexMode.STANDARD : indexMode;
            this.experimentalFeaturesEnabled = experimentalFeaturesEnabled;
            this.vectorsFormatProviders = vectorsFormatProviders;
            final ElementType defaultElementType = this.indexMode.isVectorDb() ? ElementType.BFLOAT16 : ElementType.FLOAT;
            this.elementType = new Parameter<>("element_type", false, () -> defaultElementType, (n, c, o) -> {
                ElementType elementType = namesToElementType.get((String) o);
                if (elementType == null) {
                    throw new MapperParsingException(
                        "invalid element_type [" + o + "]; available types are " + namesToElementType.keySet()
                    );
                }
                return elementType;
            }, XContentBuilder::field, Objects::toString);
            if (this.indexMode.isVectorDb()) {
                this.elementType.alwaysSerialize();
            }
            // This is defined as updatable because it can be updated once, from [null] to a valid dim size,
            // by a dynamic mapping update. Once it has been set, however, the value cannot be changed.
            this.dims = new Parameter<>("dims", true, () -> null, (n, c, o) -> {
                if (o instanceof Integer == false) {
                    throw new MapperParsingException("Property [dims] on field [" + n + "] must be an integer but got [" + o + "]");
                }

                return XContentMapValues.nodeIntegerValue(o);
            }, XContentBuilder::field, Objects::toString).setSerializerCheck((id, ic, v) -> v != null)
                .setMergeValidator((previous, current, c) -> previous == null || Objects.equals(previous, current))
                .addValidator(dims -> {
                    if (dims == null) {
                        return;
                    }
                    int maxDims = elementType.getValue() == ElementType.BIT ? MAX_DIMS_COUNT_BIT : MAX_DIMS_COUNT;
                    int minDims = elementType.getValue() == ElementType.BIT ? Byte.SIZE : 1;
                    if (dims < minDims || dims > maxDims) {
                        throw new MapperParsingException(
                            "The number of dimensions should be in the range [" + minDims + ", " + maxDims + "] but was [" + dims + "]"
                        );
                    }
                    if (elementType.getValue() == ElementType.BIT) {
                        if (dims % Byte.SIZE != 0) {
                            throw new MapperParsingException(
                                "The number of dimensions for should be a multiple of 8 but was [" + dims + "]"
                            );
                        }
                    }
                });
            this.isExcludeSourceVectors = isExcludeSourceVectors;
            final boolean indexedByDefaultVersionCheck = indexVersionCreated.onOrAfter(INDEXED_BY_DEFAULT_INDEX_VERSION);
            final boolean defaultInt8Hnsw = indexVersionCreated.onOrAfter(IndexVersions.DEFAULT_DENSE_VECTOR_TO_INT8_HNSW);
            final boolean defaultBBQHnsw = indexVersionCreated.onOrAfter(IndexVersions.DEFAULT_DENSE_VECTOR_TO_BBQ_HNSW);
            final boolean defaultBBQDisk = indexVersionCreated.onOrAfter(IndexVersions.DEFAULT_DENSE_VECTOR_TO_BBQ_DISK);
            this.indexed = Parameter.indexParam(
                indexedByDefaultVersionCheck && (indexDisabledByDefault == false || this.indexMode.isSearchOptimizedColumnar())
            );
            if (indexedByDefaultVersionCheck) {
                // Only serialize on newer index versions to prevent breaking existing indices when upgrading
                this.indexed.alwaysSerialize();
            }
            this.similarity = Parameter.enumParam("similarity", false, (Supplier<VectorSimilarity>) () -> {
                if (indexedByDefaultVersionCheck && indexed.getValue()) {
                    return defaultSimilarity();
                }
                return null;
            }, VectorSimilarity.class).acceptsNull().setSerializerCheck((id, ic, v) -> v != null).addValidator(vectorSim -> {
                if (vectorSim == null) {
                    return;
                }
                if (elementType.getValue() == ElementType.BIT && vectorSim != VectorSimilarity.L2_NORM) {
                    throw new IllegalArgumentException(
                        "The [" + VectorSimilarity.L2_NORM + "] similarity is the only supported similarity for bit vectors"
                    );
                }
            });
            this.indexOptions = new Parameter<>(
                "index_options",
                true,
                () -> defaultIndexOptions(defaultInt8Hnsw, defaultBBQHnsw, defaultBBQDisk),
                (n, c, o) -> o == null ? null : parseIndexOptions(n, o, c, experimentalFeaturesEnabled),
                (b, n, v) -> {
                    if (v != null) {
                        b.field(n, v);
                    }
                },
                Objects::toString
            ).setSerializerCheck((id, ic, v) -> v != null).addValidator(v -> {
                if (v != null && dims.isConfigured() && dims.get() != null) {
                    v.validateDimension(dims.get());
                }
                if (v != null) {
                    v.validateElementType(elementType.getValue());
                    if (v.getType() == VectorIndexType.BBQ_DISK
                        && elementType.getValue() == ElementType.BYTE
                        && indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT) == false) {
                        throw new IllegalArgumentException(
                            "[element_type] [byte] is not supported with index type ["
                                + VectorIndexType.BBQ_DISK
                                + "] on indices created before version "
                                + IndexVersions.DISK_BBQ_ES970_FORMAT.toReleaseVersion()
                        );
                    }
                    if (v.getType() == VectorIndexType.BBQ_DISK
                        && elementType.getValue() == ElementType.BYTE
                        && similarity.getValue() == VectorSimilarity.COSINE) {
                        throw new IllegalArgumentException(
                            "[similarity] [cosine] is not supported with [element_type] [byte] and index type ["
                                + VectorIndexType.BBQ_DISK
                                + "], use [dot_product], [l2_norm] or [max_inner_product]"
                        );
                    }
                }
            })
                .acceptsNull()
                .setMergeValidator(
                    (previous, current, c) -> previous == null
                        || current == null
                        || Objects.equals(previous, current)
                        || previous.updatableTo(current)
                );
            if (defaultBBQDisk) {
                this.indexOptions.alwaysSerialize();
            } else if (defaultInt8Hnsw || defaultBBQHnsw) {
                if (defaultBBQHnsw == false || (dims != null && dims.isConfigured())) {
                    this.indexOptions.alwaysSerialize();
                }
            }
            this.indexed.addValidator(v -> {
                if (v) {
                    if (similarity.getValue() == null) {
                        throw new IllegalArgumentException("Field [index] requires field [similarity] to be configured and not null");
                    }
                } else {
                    if (similarity.isConfigured() && similarity.getValue() != null) {
                        throw new IllegalArgumentException(
                            "Field [similarity] can only be specified for a field of type [dense_vector] when it is indexed"
                        );
                    }
                    if (indexOptions.isConfigured() && indexOptions.getValue() != null) {
                        throw new IllegalArgumentException(
                            "Field [index_options] can only be specified for a field of type [dense_vector] when it is indexed"
                        );
                    }
                }
            });

            this.indexDisabledByDefault = indexDisabledByDefault;
        }

        private boolean isVectorIndexTypeAllowedByProviders(VectorIndexType indexType) {
            // null or empty implies not licensed for DiskBBQ, so return false
            if (vectorsFormatProviders == null || vectorsFormatProviders.isEmpty()) {
                return false;
            }
            for (VectorsFormatProvider vectorsFormatProvider : vectorsFormatProviders) {
                if (vectorsFormatProvider.isVectorIndexTypeAllowed(indexVersionCreated, indexType)) {
                    return true;
                }
            }
            return false;
        }

        private VectorSimilarity defaultSimilarity() {
            // diskbbq rejects bytes with cosine similarity, hence defaults to dot_product for that case
            if (elementType.getValue() == ElementType.BYTE
                && indexOptions.getValue() != null
                && indexOptions.getValue().getType() == VectorIndexType.BBQ_DISK) {
                return VectorSimilarity.DOT_PRODUCT;
            }
            return elementType.getValue().defaultSimilarity();
        }

        private DenseVectorIndexOptions defaultIndexOptions(boolean defaultInt8Hnsw, boolean defaultBBQHnsw, boolean defaultBBQDisk) {
            if (elementTypesWithDefaultIndexOptions().contains(elementType.getValue()) == false || indexed.getValue() == false) {
                return null;
            }

            boolean dimIsConfigured = dims != null && dims.isConfigured();
            if ((defaultBBQHnsw || defaultBBQDisk) && dimIsConfigured == false) {
                // Delay selecting the default index options until dimensions are configured.
                // This applies only to indices that are eligible to use BBQ as the default,
                // since prior to this change, the default was selected eagerly.
                return null;
            }
            if (defaultBBQDisk && isVectorIndexTypeAllowedByProviders(VectorIndexType.BBQ_DISK)) {
                int bits = dims.getValue() < BBQ_DIMS_DEFAULT_THRESHOLD ? 4 : 1;
                return new BBQIVFIndexOptions(
                    ES940DiskBBQVectorsFormat.DEFAULT_VECTORS_PER_CLUSTER,
                    -1,
                    0d,
                    DEFAULT_ON_DISK_RESCORE,
                    new RescoreVector(DEFAULT_OVERSAMPLE),
                    indexVersionCreated,
                    false,
                    bits,
                    experimentalFeaturesEnabled,
                    null,
                    BBQIVFIndexOptions.QuantizationType.OSQ,
                    false
                );
            }

            if (defaultBBQHnsw && dims.getValue() >= BBQ_DIMS_DEFAULT_THRESHOLD) {
                return new BBQHnswIndexOptions(
                    Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN,
                    Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH,
                    DEFAULT_ON_DISK_RESCORE,
                    new RescoreVector(DEFAULT_OVERSAMPLE),
                    -1,
                    false
                );
            }
            if (defaultInt8Hnsw) {
                return new Int8HnswIndexOptions(
                    Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN,
                    Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH,
                    DEFAULT_ON_DISK_RESCORE,
                    null,
                    -1,
                    false
                );
            }
            return null;
        }

        private Set<ElementType> elementTypesWithDefaultIndexOptions() {
            if (indexVersionCreated.onOrAfter(BFLOAT16_DEFAULT_INDEX_OPTIONS)
                || indexVersionCreated.between(BFLOAT16_DEFAULT_INDEX_OPTIONS_BACKPORT, ES_VERSION_94)) {
                return Set.of(ElementType.FLOAT, ElementType.BFLOAT16);
            } else {
                return Set.of(ElementType.FLOAT);
            }
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { elementType, dims, indexed, similarity, indexOptions, meta };
        }

        @Override
        protected void mergeFromBuilder(FieldMapper.Builder incoming, Conflicts conflicts, MapperMergeContext mergeContext) {
            // Must read both values before super, which overwrites indexOptions with the incoming value
            if (mergeContext.clusterHasFeature(MapperFeatures.BBQ_DISK_UPDATABLE_AUTO_CALIBRATE) == false
                && indexOptions.getValue() instanceof BBQIVFIndexOptions previous
                && ((Builder) incoming).indexOptions.getValue() instanceof BBQIVFIndexOptions current
                && previous.autoCalibrationProfile() != current.autoCalibrationProfile()) {
                conflicts.addConflict("index_options", "cannot update [auto_calibrate] until all nodes in the cluster support it");
            }
            super.mergeFromBuilder(incoming, conflicts, mergeContext);
        }

        public Builder similarity(VectorSimilarity vectorSimilarity) {
            similarity.setValue(vectorSimilarity);
            return this;
        }

        public Builder dimensions(int dimensions) {
            this.dims.setValue(dimensions);
            return this;
        }

        /**
         * Sets dimensions inferred from a Document. Throws an error if the dimensions have been previously
         * set to a different value.
         */
        public void dimensionsFromDocument(int dimensions) {
            if (dims.isSet() && Objects.equals(dims.getValue(), dimensions) == false) {
                throw new IllegalArgumentException(
                    "Field [" + leafName() + "] of type [dense_vector] cannot be indexed with vectors of different dimensions"
                );
            }
            dimensions(dimensions);
        }

        public Builder elementType(ElementType elementType) {
            this.elementType.setValue(elementType);
            return this;
        }

        public Builder indexOptions(DenseVectorIndexOptions indexOptions) {
            this.indexOptions.setValue(indexOptions);
            return this;
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        @Override
        public DenseVectorFieldMapper build(MapperBuilderContext context) {
            // Validate again here because the dimensions or element type could have been set programmatically,
            // which affects index option validity
            validate();
            boolean isExcludeSourceVectorsFinal = isExcludeSourceVectors && (context.isSourceStored() || context.isSourceColumnarStored());
            return new DenseVectorFieldMapper(
                leafName(),
                new DenseVectorFieldType(
                    context.buildFullName(leafName()),
                    indexVersionCreated,
                    elementType.getValue(),
                    dims.getValue(),
                    indexed.getValue(),
                    similarity.getValue(),
                    indexOptions.getValue(),
                    meta.getValue(),
                    context.isSourceSynthetic()
                ),
                builderParams(this, context),
                indexOptions.getValue(),
                indexVersionCreated,
                isExcludeSourceVectors,
                isExcludeSourceVectorsFinal,
                experimentalFeaturesEnabled,
                vectorsFormatProviders,
                indexDisabledByDefault
            );
        }
    }

    public enum VectorFormat {
        ARRAY,
        BINARY;

        public static Optional<VectorFormat> fromString(String name) {
            return Arrays.stream(values()).filter(f -> f.toString().equals(name)).findFirst();
        }

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    public enum ElementType {
        BYTE(VectorSimilarity.COSINE),
        FLOAT(VectorSimilarity.COSINE),
        BFLOAT16(VectorSimilarity.COSINE),
        BIT(VectorSimilarity.L2_NORM);

        private final VectorSimilarity defaultSimilarity;

        ElementType(VectorSimilarity defaultSimilarity) {
            this.defaultSimilarity = defaultSimilarity;
        }

        final VectorSimilarity defaultSimilarity() {
            return defaultSimilarity;
        }

        /**
         * Calculate the vector length. Vector length is the number of distinct components in the vector, usually measured via the
         * size/length of the vector array/list.
         *
         * @param dims Dimension count
         * @return The vector length
         */
        public final int vectorLength(int dims) {
            return switch (this) {
                case FLOAT, BFLOAT16, BYTE -> dims;
                case BIT -> {
                    assert dims % Byte.SIZE == 0;
                    yield dims / Byte.SIZE;
                }
            };
        }

        /**
         * Calculate the dimension count given a vector length. Vector length is the number of distinct components in the vector,
         * usually measured via the size/length of the vector array/list.
         *
         * @param vectorLength The vector length
         * @return The dimension count
         */
        public final int dims(int vectorLength) {
            return switch (this) {
                case FLOAT, BFLOAT16, BYTE -> vectorLength;
                case BIT -> vectorLength * Byte.SIZE;
            };
        }

        public static ElementType fromString(String name) {
            return valueOf(name.toUpperCase(Locale.ROOT));
        }

        @Override
        public String toString() {
            return super.toString().toLowerCase(Locale.ROOT);
        }
    }

    public static final Element BYTE_ELEMENT = new ByteElement();
    public static final Element FLOAT_ELEMENT = new FloatElement();
    public static final Element BFLOAT16_ELEMENT = new BFloat16Element();
    public static final Element BIT_ELEMENT = new BitElement();

    public static final Map<String, ElementType> namesToElementType = Map.of(
        ElementType.BYTE.toString(),
        ElementType.BYTE,
        ElementType.FLOAT.toString(),
        ElementType.FLOAT,
        ElementType.BFLOAT16.toString(),
        ElementType.BFLOAT16,
        ElementType.BIT.toString(),
        ElementType.BIT
    );

    /**
     * A query vector already known to be a float or byte array.
     *
     * <p>{@code denormalize} is {@code true} when a non-cosine similarity override is used against cosine; see
     * {@link DenseVectorQuery.Floats#rawScored}.
     */
    sealed interface ResolvedVector permits ResolvedVector.Floats, ResolvedVector.Bytes, ResolvedVector.Bits {

        /** Builds the indexed exact-KNN query: codec-bound when {@code useQuantized}, else raw-scored. */
        Query createExactKnnQuery(String field, VectorSimilarityFunction function, boolean useQuantized);

        /** Builds the exact-KNN query for a non-indexed (index:false) field, scored from binary doc values. */
        Query createDocValuesExactKnnQuery(
            String field,
            VectorSimilarityFunction function,
            ElementType elementType,
            IndexVersion indexVersion
        );

        record Floats(float[] values, boolean denormalize) implements ResolvedVector {
            @Override
            public Query createExactKnnQuery(String field, VectorSimilarityFunction function, boolean useQuantized) {
                return useQuantized
                    ? DenseVectorQuery.Floats.codecScored(values, field)
                    : DenseVectorQuery.Floats.rawScored(values, field, function, denormalize);
            }

            @Override
            public Query createDocValuesExactKnnQuery(
                String field,
                VectorSimilarityFunction function,
                ElementType elementType,
                IndexVersion indexVersion
            ) {
                return new DenseVectorQuery.DocValuesFloats(values, field, function, elementType, indexVersion);
            }
        }

        record Bytes(byte[] values) implements ResolvedVector {
            @Override
            public Query createExactKnnQuery(String field, VectorSimilarityFunction function, boolean useQuantized) {
                return useQuantized
                    ? DenseVectorQuery.Bytes.codecScored(values, field)
                    : DenseVectorQuery.Bytes.rawScored(values, field, function);
            }

            @Override
            public Query createDocValuesExactKnnQuery(
                String field,
                VectorSimilarityFunction function,
                ElementType elementType,
                IndexVersion indexVersion
            ) {
                return new DenseVectorQuery.DocValuesBytes(values, field, function, false);
            }
        }

        record Bits(byte[] values) implements ResolvedVector {
            @Override
            public Query createExactKnnQuery(String field, VectorSimilarityFunction function, boolean useQuantized) {
                return DenseVectorQuery.Bytes.codecScored(values, field);
            }

            @Override
            public Query createDocValuesExactKnnQuery(
                String field,
                VectorSimilarityFunction function,
                ElementType elementType,
                IndexVersion indexVersion
            ) {
                return new DenseVectorQuery.DocValuesBytes(values, field, function, true);
            }
        }
    }

    public abstract static class Element {

        public static Element getElement(ElementType elementType) {
            return switch (elementType) {
                case FLOAT -> FLOAT_ELEMENT;
                case BFLOAT16 -> BFLOAT16_ELEMENT;
                case BYTE -> BYTE_ELEMENT;
                case BIT -> BIT_ELEMENT;
            };
        }

        /**
         * Checks the input {@code vector} is one of the {@code possibleTypes},
         * and returns the first type that it matches
         */
        public static ElementType checkValidVector(float[] vector, ElementType... possibleTypes) {
            assert possibleTypes.length != 0;
            // we're looking for one valid allowed type
            // assume the types are in order of specificity
            StringBuilder[] errors = new StringBuilder[possibleTypes.length];
            for (int i = 0; i < possibleTypes.length; i++) {
                StringBuilder error = getElement(possibleTypes[i]).checkVectorErrors(vector);
                if (error == null) {
                    // this one works - use it
                    return possibleTypes[i];
                } else {
                    errors[i] = error;
                }
            }

            // oh dear, none of the possible types work with this vector. Generate the error message and throw.
            StringBuilder message = new StringBuilder();
            for (int i = 0; i < possibleTypes.length; i++) {
                if (i > 0) {
                    message.append(" ");
                }
                message.append("Vector is not a ").append(possibleTypes[i]).append(" vector: ").append(errors[i]);
            }
            throw new IllegalArgumentException(FloatElement.appendErrorElements(message, vector).toString());
        }

        public abstract ElementType elementType();

        abstract ResolvedVector resolveAndValidate(
            VectorData queryVector,
            Integer dims,
            VectorSimilarity effectiveSimilarity,
            boolean isOverridden,
            boolean isNormalized
        );

        Query createDocValuesExactKnnQuery(
            VectorData queryVector,
            Integer dims,
            VectorSimilarity effectiveSimilarity,
            String field,
            IndexVersion indexVersion
        ) {
            return resolveAndValidate(queryVector, dims, effectiveSimilarity, false, false).createDocValuesExactKnnQuery(
                field,
                effectiveSimilarity.defaultVectorSimilarityFunction(),
                elementType(),
                indexVersion
            );
        }

        public abstract void writeValues(ByteBuffer byteBuffer, float[] values);

        public abstract void readAndWriteValue(ByteBuffer byteBuffer, XContentBuilder b) throws IOException;

        /**
         * Reads a single element from {@code byteBuffer}, advancing its position, and returns it boxed. Used to rebuild a
         * vector held in binary doc values as a list.
         */
        public abstract Number readValue(ByteBuffer byteBuffer);

        abstract IndexFieldData.Builder fielddataBuilder(DenseVectorFieldType denseVectorFieldType, FieldDataContext fieldDataContext);

        abstract void parseKnnVectorAndIndex(DocumentParserContext context, DenseVectorFieldMapper fieldMapper) throws IOException;

        public abstract VectorData parseKnnVector(
            DocumentParserContext context,
            int dims,
            IntBooleanConsumer dimChecker,
            VectorSimilarity similarity
        ) throws IOException;

        public abstract int getNumBytes(int dimensions);

        public abstract ByteBuffer createByteBuffer(IndexVersion indexVersion, int numBytes);

        public boolean isUnitVector(float squaredMagnitude) {
            return Math.abs(squaredMagnitude - 1.0f) < 1e-3f;
        }

        public void checkVectorBounds(float[] vector) {
            StringBuilder errors = checkVectorErrors(vector);
            if (errors != null) {
                throw new IllegalArgumentException(FloatElement.appendErrorElements(errors, vector).toString());
            }
        }

        StringBuilder checkVectorErrors(float[] vector) {
            return checkNanAndInfinite(vector);
        }

        abstract void checkVectorMagnitude(VectorSimilarity similarity, UnaryOperator<StringBuilder> appender, float squaredMagnitude);

        public abstract double computeSquaredMagnitude(VectorData vectorData);

        public void checkDimensions(Integer dvDims, int qvDims) {
            if (dvDims != null && dvDims != qvDims) {
                throw new IllegalArgumentException(
                    "The query vector has a different number of dimensions [" + qvDims + "] than the document vectors [" + dvDims + "]."
                );
            }
        }

        public int parseDimensionCount(DocumentParserContext context) throws IOException {
            int index = 0;
            for (Token token = context.parser().nextToken(); token != Token.END_ARRAY; token = context.parser().nextToken()) {
                index++;
            }
            return index;
        }

        StringBuilder checkNanAndInfinite(float[] vector) {
            StringBuilder errorBuilder = null;

            for (int index = 0; index < vector.length; ++index) {
                float value = vector[index];

                if (Float.isNaN(value)) {
                    errorBuilder = new StringBuilder(
                        "element_type ["
                            + elementType()
                            + "] vectors do not support NaN values but found ["
                            + value
                            + "] at dim ["
                            + index
                            + "];"
                    );
                    break;
                }

                if (Float.isInfinite(value)) {
                    errorBuilder = new StringBuilder(
                        "element_type ["
                            + elementType()
                            + "] vectors do not support infinite values but found ["
                            + value
                            + "] at dim ["
                            + index
                            + "];"
                    );
                    break;
                }
            }

            return errorBuilder;
        }
    }

    private static class ByteElement extends Element {

        @Override
        public ElementType elementType() {
            return ElementType.BYTE;
        }

        @Override
        ResolvedVector resolveAndValidate(
            VectorData queryVector,
            Integer dims,
            VectorSimilarity effectiveSimilarity,
            boolean isOverridden,
            boolean isNormalized
        ) {
            byte[] vector = queryVector.asByteVector();
            checkDimensions(dims, vector.length);
            if (effectiveSimilarity == VectorSimilarity.DOT_PRODUCT || effectiveSimilarity == VectorSimilarity.COSINE) {
                float squaredMagnitude = ESVectorUtil.dotProduct(vector, vector);
                checkVectorMagnitude(effectiveSimilarity, errorElementsAppender(vector), squaredMagnitude);
            }
            return new ResolvedVector.Bytes(vector);
        }

        @Override
        public void writeValues(ByteBuffer byteBuffer, float[] values) {
            for (float f : values) {
                byteBuffer.put((byte) f);
            }
        }

        @Override
        public void readAndWriteValue(ByteBuffer byteBuffer, XContentBuilder b) throws IOException {
            b.value(byteBuffer.get());
        }

        @Override
        public Number readValue(ByteBuffer byteBuffer) {
            return byteBuffer.get();
        }

        private KnnByteVectorField createKnnVectorField(String name, byte[] vector, VectorSimilarityFunction function) {
            if (vector == null) {
                throw new IllegalArgumentException("vector value must not be null");
            }
            FieldType denseVectorFieldType = new FieldType();
            denseVectorFieldType.setVectorAttributes(vector.length, VectorEncoding.BYTE, function);
            denseVectorFieldType.freeze();
            return new KnnByteVectorField(name, vector, denseVectorFieldType);
        }

        @Override
        IndexFieldData.Builder fielddataBuilder(DenseVectorFieldType denseVectorFieldType, FieldDataContext fieldDataContext) {
            return new VectorIndexFieldData.Builder(
                denseVectorFieldType.name(),
                CoreValuesSourceType.KEYWORD,
                denseVectorFieldType.indexVersionCreated,
                elementType(),
                denseVectorFieldType.dims,
                denseVectorFieldType.indexed,
                r -> r
            );
        }

        @Override
        StringBuilder checkVectorErrors(float[] vector) {
            StringBuilder errors = super.checkNanAndInfinite(vector);
            if (errors != null) {
                return errors;
            }

            for (int index = 0; index < vector.length; ++index) {
                float value = vector[index];

                if (value % 1.0f != 0.0f) {
                    errors = new StringBuilder(
                        "element_type ["
                            + elementType()
                            + "] vectors only support non-decimal values but found decimal value ["
                            + value
                            + "] at dim ["
                            + index
                            + "];"
                    );
                    break;
                }

                if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE) {
                    errors = new StringBuilder(
                        "element_type ["
                            + elementType()
                            + "] vectors only support integers between ["
                            + Byte.MIN_VALUE
                            + ", "
                            + Byte.MAX_VALUE
                            + "] but found ["
                            + value
                            + "] at dim ["
                            + index
                            + "];"
                    );
                    break;
                }
            }

            return errors;
        }

        @Override
        void checkVectorMagnitude(VectorSimilarity similarity, UnaryOperator<StringBuilder> appender, float squaredMagnitude) {
            StringBuilder errorBuilder = null;

            if (similarity == VectorSimilarity.COSINE && Math.sqrt(squaredMagnitude) == 0.0f) {
                errorBuilder = new StringBuilder(
                    "The [" + VectorSimilarity.COSINE + "] similarity does not support vectors with zero magnitude."
                );
            }

            if (errorBuilder != null) {
                throw new IllegalArgumentException(appender.apply(errorBuilder).toString());
            }
        }

        @Override
        public double computeSquaredMagnitude(VectorData vectorData) {
            return ESVectorUtil.dotProduct(vectorData.asByteVector(), vectorData.asByteVector());
        }

        @Override
        public void parseKnnVectorAndIndex(DocumentParserContext context, DenseVectorFieldMapper fieldMapper) throws IOException {
            VectorData vectorData = parseKnnVector(context, fieldMapper.fieldType().dims, (i, end) -> {
                if (end) {
                    fieldMapper.checkDimensionMatches(i, context);
                } else {
                    fieldMapper.checkDimensionExceeded(i, context);
                }
            }, fieldMapper.fieldType().similarity);
            Field field = createKnnVectorField(
                fieldMapper.fieldType().name(),
                vectorData.asByteVector(),
                fieldMapper.fieldType().similarity.vectorSimilarityFunction(fieldMapper.indexCreatedVersion, elementType())
            );
            context.doc().addWithKey(fieldMapper.fieldType().name(), field);
        }

        VectorData parseVectorArray(DocumentParserContext context, int dims, IntBooleanConsumer dimChecker, VectorSimilarity similarity)
            throws IOException {
            int index = 0;
            byte[] vector = new byte[dims];
            float squaredMagnitude = 0;
            for (XContentParser.Token token = context.parser().nextToken(); token != Token.END_ARRAY; token = context.parser()
                .nextToken()) {
                dimChecker.accept(index, false);
                ensureExpectedToken(Token.VALUE_NUMBER, token, context.parser());
                final int value;
                if (context.parser().numberType() != XContentParser.NumberType.INT) {
                    float floatValue = context.parser().floatValue(true);
                    if (floatValue % 1.0f != 0.0f) {
                        throw new IllegalArgumentException(
                            "element_type ["
                                + elementType()
                                + "] vectors only support non-decimal values but found decimal value ["
                                + floatValue
                                + "] at dim ["
                                + index
                                + "];"
                        );
                    }
                    value = (int) floatValue;
                } else {
                    value = context.parser().intValue(true);
                }
                if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE) {
                    throw new IllegalArgumentException(
                        "element_type ["
                            + elementType()
                            + "] vectors only support integers between ["
                            + Byte.MIN_VALUE
                            + ", "
                            + Byte.MAX_VALUE
                            + "] but found ["
                            + value
                            + "] at dim ["
                            + index
                            + "];"
                    );
                }
                vector[index++] = (byte) value;
                squaredMagnitude += value * value;
            }
            dimChecker.accept(index, true);
            checkVectorMagnitude(similarity, errorElementsAppender(vector), squaredMagnitude);
            return VectorData.fromBytes(vector);
        }

        VectorData parseEncodedVector(DocumentParserContext context, int dims, VectorSimilarity similarity) throws IOException {
            XContentString.UTF8Bytes utfBytes = context.parser().optimizedText().bytes();
            byte[] decoded;
            try {
                decoded = DecodedVector.decode(utfBytes, elementType(), dims).bytes();
            } catch (IllegalArgumentException e) {
                throw new ParsingException(context.parser().getTokenLocation(), e.getMessage());
            }

            VectorData vectorData = VectorData.fromBytes(decoded);
            checkVectorMagnitude(similarity, errorElementsAppender(decoded), (float) computeSquaredMagnitude(vectorData));
            return vectorData;
        }

        @Override
        public VectorData parseKnnVector(
            DocumentParserContext context,
            int dims,
            IntBooleanConsumer dimChecker,
            VectorSimilarity similarity
        ) throws IOException {
            XContentParser.Token token = context.parser().currentToken();
            return switch (token) {
                case START_ARRAY -> parseVectorArray(context, dims, dimChecker, similarity);
                case VALUE_STRING -> parseEncodedVector(context, dims, similarity);
                default -> throw new ParsingException(
                    context.parser().getTokenLocation(),
                    format("Unsupported type [%s] for provided value [%s]", token, context.parser().text())
                );
            };
        }

        @Override
        public int getNumBytes(int dimensions) {
            return dimensions;
        }

        @Override
        public ByteBuffer createByteBuffer(IndexVersion indexVersion, int numBytes) {
            return ByteBuffer.wrap(new byte[numBytes]);
        }

        @Override
        public int parseDimensionCount(DocumentParserContext context) throws IOException {
            XContentParser.Token currentToken = context.parser().currentToken();
            return switch (currentToken) {
                case START_ARRAY -> {
                    int index = 0;
                    for (Token token = context.parser().nextToken(); token != Token.END_ARRAY; token = context.parser().nextToken()) {
                        index++;
                    }
                    yield index;
                }
                case VALUE_STRING -> {
                    String v = context.parser().text();
                    // Base64 is always divisible by 4, so if it's not try hex
                    if (v.length() % 4 != 0) {
                        try {
                            yield HexFormat.of().parseHex(v).length;
                        } catch (IllegalArgumentException e) {
                            yield Base64.getDecoder().decode(v).length;
                        }
                    } else {
                        try {
                            yield Base64.getDecoder().decode(v).length;
                        } catch (IllegalArgumentException e) {
                            yield HexFormat.of().parseHex(v).length;
                        }
                    }
                }
                default -> throw new ParsingException(
                    context.parser().getTokenLocation(),
                    format("Unsupported type [%s] for provided value [%s]", currentToken, context.parser().text())
                );
            };
        }

        static StringBuilder appendErrorElements(StringBuilder errorBuilder, byte[] vector) {
            // Include the first five elements of the invalid vector in the error message
            errorBuilder.append(" Preview of invalid vector: [");
            for (int i = 0; i < Math.min(5, vector.length); i++) {
                if (i > 0) {
                    errorBuilder.append(", ");
                }
                errorBuilder.append(vector[i]);
            }
            if (vector.length >= 5) {
                errorBuilder.append(", ...");
            }
            errorBuilder.append("]");
            return errorBuilder;
        }

        static UnaryOperator<StringBuilder> errorElementsAppender(byte[] vector) {
            return sb -> appendErrorElements(sb, vector);
        }
    }

    private static class FloatElement extends Element {

        @Override
        public ElementType elementType() {
            return ElementType.FLOAT;
        }

        @Override
        ResolvedVector resolveAndValidate(
            VectorData queryVector,
            Integer dims,
            VectorSimilarity effectiveSimilarity,
            boolean isOverridden,
            boolean isNormalized
        ) {
            float[] vector = queryVector.asFloatVector();
            checkDimensions(dims, vector.length);
            checkVectorBounds(vector);
            if (effectiveSimilarity == VectorSimilarity.DOT_PRODUCT || effectiveSimilarity == VectorSimilarity.COSINE) {
                float squaredMagnitude = ESVectorUtil.dotProduct(vector, vector);
                checkVectorMagnitude(effectiveSimilarity, errorElementsAppender(vector), squaredMagnitude);
                // Normalize the query only on the non-override path: a normalized-cosine field is scored with
                // DOT_PRODUCT against unit-stored vectors, so the query must be unit-length too. An override uses
                // the literal function, which normalizes both operands itself, so normalizing here would be wrong.
                if (isOverridden == false && isNormalized && isUnitVector(squaredMagnitude) == false) {
                    vector = DenseVectorFieldType.normalizeQueryVector(vector, squaredMagnitude);
                }
            }
            // A non-cosine override on a normalized-cosine field must score against the original (denormalized) vectors.
            boolean denormalize = isOverridden && isNormalized && effectiveSimilarity != VectorSimilarity.COSINE;
            return new ResolvedVector.Floats(vector, denormalize);
        }

        @Override
        public void writeValues(ByteBuffer byteBuffer, float[] values) {
            byteBuffer.asFloatBuffer().put(values);
            byteBuffer.position(byteBuffer.position() + (values.length * Float.BYTES));
        }

        @Override
        public void readAndWriteValue(ByteBuffer byteBuffer, XContentBuilder b) throws IOException {
            b.value(byteBuffer.getFloat());
        }

        @Override
        public Number readValue(ByteBuffer byteBuffer) {
            return byteBuffer.getFloat();
        }

        private KnnFloatVectorField createKnnVectorField(String name, float[] vector, VectorSimilarityFunction function) {
            if (vector == null) {
                throw new IllegalArgumentException("vector value must not be null");
            }
            FieldType denseVectorFieldType = new FieldType();
            denseVectorFieldType.setVectorAttributes(vector.length, VectorEncoding.FLOAT32, function);
            denseVectorFieldType.freeze();
            return new KnnFloatVectorField(name, vector, denseVectorFieldType);
        }

        @Override
        IndexFieldData.Builder fielddataBuilder(DenseVectorFieldType denseVectorFieldType, FieldDataContext fieldDataContext) {
            return new VectorIndexFieldData.Builder(
                denseVectorFieldType.name(),
                CoreValuesSourceType.KEYWORD,
                denseVectorFieldType.indexVersionCreated,
                elementType(),
                denseVectorFieldType.dims,
                denseVectorFieldType.indexed,
                denseVectorFieldType.isNormalized() && denseVectorFieldType.indexed ? r -> new FilterLeafReader(r) {
                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return r.getCoreCacheHelper();
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return r.getReaderCacheHelper();
                    }

                    @Override
                    public FloatVectorValues getFloatVectorValues(String fieldName) throws IOException {
                        return denormalized(fieldName, in.getFloatVectorValues(fieldName));
                    }

                    @Override
                    public FloatVectorValues getFloatVectorValues(String fieldName, DataAccessHint access) throws IOException {
                        return denormalized(fieldName, in.getFloatVectorValues(fieldName, access));
                    }

                    private FloatVectorValues denormalized(String fieldName, FloatVectorValues values) throws IOException {
                        if (values == null) {
                            return null;
                        }
                        return new DenormalizedCosineFloatVectorValues(
                            values,
                            in.getNumericDocValues(fieldName + COSINE_MAGNITUDE_FIELD_SUFFIX)
                        );
                    }
                } : r -> r
            );
        }

        @Override
        void checkVectorMagnitude(VectorSimilarity similarity, UnaryOperator<StringBuilder> appender, float squaredMagnitude) {
            StringBuilder errorBuilder = null;

            if (Float.isNaN(squaredMagnitude) || Float.isInfinite(squaredMagnitude)) {
                errorBuilder = new StringBuilder(
                    "NaN or Infinite magnitude detected, this usually means the vector values are too extreme to fit within a float."
                );
            }
            if (errorBuilder != null) {
                throw new IllegalArgumentException(appender.apply(errorBuilder).toString());
            }

            if (similarity == VectorSimilarity.DOT_PRODUCT && isUnitVector(squaredMagnitude) == false) {
                errorBuilder = new StringBuilder(
                    "The [" + VectorSimilarity.DOT_PRODUCT + "] similarity can only be used with unit-length vectors."
                );
            } else if (similarity == VectorSimilarity.COSINE && Math.sqrt(squaredMagnitude) == 0.0f) {
                errorBuilder = new StringBuilder(
                    "The [" + VectorSimilarity.COSINE + "] similarity does not support vectors with zero magnitude."
                );
            }

            if (errorBuilder != null) {
                throw new IllegalArgumentException(appender.apply(errorBuilder).toString());
            }
        }

        @Override
        public double computeSquaredMagnitude(VectorData vectorData) {
            return ESVectorUtil.dotProduct(vectorData.asFloatVector(), vectorData.asFloatVector());
        }

        @Override
        public int parseDimensionCount(DocumentParserContext context) throws IOException {
            XContentParser.Token currentToken = context.parser().currentToken();
            return switch (currentToken) {
                case START_ARRAY -> {
                    int index = 0;
                    for (Token token = context.parser().nextToken(); token != Token.END_ARRAY; token = context.parser().nextToken()) {
                        index++;
                    }
                    yield index;
                }
                case VALUE_STRING -> {
                    byte[] decodedVectorBytes = Base64.getDecoder().decode(context.parser().text());
                    if (decodedVectorBytes.length % Float.BYTES != 0) {
                        throw new ParsingException(
                            context.parser().getTokenLocation(),
                            "Failed to parse object: Base64 decoded vector byte length ["
                                + decodedVectorBytes.length
                                + "] is not a multiple of ["
                                + Float.BYTES
                                + "]"
                        );
                    }
                    yield decodedVectorBytes.length / Float.BYTES;
                }
                default -> throw new ParsingException(
                    context.parser().getTokenLocation(),
                    format("Unsupported type [%s] for provided value [%s]", currentToken, context.parser().text())
                );
            };
        }

        @Override
        public void parseKnnVectorAndIndex(DocumentParserContext context, DenseVectorFieldMapper fieldMapper) throws IOException {
            var vandm = parseFloatVectorInput(context, fieldMapper.fieldType().dims, (i, end) -> {
                if (end) {
                    fieldMapper.checkDimensionMatches(i, context);
                } else {
                    fieldMapper.checkDimensionExceeded(i, context);
                }
            });
            checkVectorBounds(vandm.vectorData.asFloatVector());
            checkVectorMagnitude(
                fieldMapper.fieldType().similarity,
                errorElementsAppender(vandm.vectorData().floatVector()),
                vandm.squaredMagnitude
            );
            float[] vector = vandm.vectorData.asFloatVector();
            if (fieldMapper.fieldType().isNormalized() && isUnitVector(vandm.squaredMagnitude) == false) {
                float length = (float) Math.sqrt(vandm.squaredMagnitude);
                for (int i = 0; i < vector.length; i++) {
                    vector[i] /= length;
                }
                final String fieldName = fieldMapper.fieldType().name() + COSINE_MAGNITUDE_FIELD_SUFFIX;
                Field magnitudeField = new FloatDocValuesField(fieldName, length);
                context.doc().addWithKey(fieldName, magnitudeField);
            }
            Field field = createKnnVectorField(
                fieldMapper.fieldType().name(),
                vector,
                fieldMapper.fieldType().similarity.vectorSimilarityFunction(fieldMapper.indexCreatedVersion, elementType())
            );
            context.doc().addWithKey(fieldMapper.fieldType().name(), field);
        }

        @Override
        public VectorData parseKnnVector(
            DocumentParserContext context,
            int dims,
            IntBooleanConsumer dimChecker,
            VectorSimilarity similarity
        ) throws IOException {
            var v = parseFloatVectorInput(context, dims, (i, end) -> {
                if (end) {
                    dimChecker.accept(i, true);
                } else {
                    dimChecker.accept(i, false);
                }
            });
            checkVectorBounds(v.vectorData.asFloatVector());
            checkVectorMagnitude(similarity, errorElementsAppender(v.vectorData.asFloatVector()), v.squaredMagnitude);
            return v.vectorData;
        }

        VectorDataAndMagnitude parseFloatVectorInput(DocumentParserContext context, int dims, IntBooleanConsumer dimChecker)
            throws IOException {
            XContentParser.Token token = context.parser().currentToken();
            return switch (token) {
                case START_ARRAY -> parseVectorArray(context, dimChecker, dims);
                case VALUE_STRING -> parseBase64EncodedVector(context, dims);
                default -> throw new ParsingException(
                    context.parser().getTokenLocation(),
                    format("Unsupported type [%s] for provided value [%s]", token, context.parser().text())
                );
            };
        }

        VectorDataAndMagnitude parseVectorArray(DocumentParserContext context, IntBooleanConsumer dimChecker, int dims) throws IOException {
            int index = 0;
            float[] vector = new float[dims];
            float squaredMagnitude = 0;
            for (XContentParser.Token token = context.parser().nextToken(); token != Token.END_ARRAY; token = context.parser()
                .nextToken()) {
                dimChecker.accept(index, false);
                ensureExpectedToken(Token.VALUE_NUMBER, token, context.parser());
                float value = context.parser().floatValue(true);
                vector[index++] = value;
                squaredMagnitude += value * value;
            }
            dimChecker.accept(index, true);
            return new VectorDataAndMagnitude(VectorData.fromFloats(vector), squaredMagnitude);
        }

        VectorDataAndMagnitude parseBase64EncodedVector(DocumentParserContext context, int dims) throws IOException {
            XContentString.UTF8Bytes utfBytes = context.parser().optimizedText().bytes();
            float[] decodedVector;
            try {
                decodedVector = DecodedVector.decode(utfBytes, elementType(), dims, false).toFloatArray();
            } catch (IllegalArgumentException e) {
                throw new ParsingException(context.parser().getTokenLocation(), e.getMessage());
            }

            VectorData vectorData = VectorData.fromFloats(decodedVector);
            return new VectorDataAndMagnitude(vectorData, (float) computeSquaredMagnitude(vectorData));
        }

        record VectorDataAndMagnitude(VectorData vectorData, float squaredMagnitude) {}

        @Override
        public int getNumBytes(int dimensions) {
            return dimensions * Float.BYTES;
        }

        @Override
        public ByteBuffer createByteBuffer(IndexVersion indexVersion, int numBytes) {
            return indexVersion.onOrAfter(LITTLE_ENDIAN_FLOAT_STORED_INDEX_VERSION)
                ? ByteBuffer.wrap(new byte[numBytes]).order(ByteOrder.LITTLE_ENDIAN)
                : ByteBuffer.wrap(new byte[numBytes]);
        }

        static StringBuilder appendErrorElements(StringBuilder errorBuilder, float[] vector) {
            // Include the first five elements of the invalid vector in the error message
            errorBuilder.append(" Preview of invalid vector: [");
            for (int i = 0; i < Math.min(5, vector.length); i++) {
                if (i > 0) {
                    errorBuilder.append(", ");
                }
                errorBuilder.append(vector[i]);
            }
            if (vector.length >= 5) {
                errorBuilder.append(", ...");
            }
            errorBuilder.append("]");
            return errorBuilder;
        }

        static UnaryOperator<StringBuilder> errorElementsAppender(float[] vector) {
            return sb -> appendErrorElements(sb, vector);
        }
    }

    private static class BFloat16Element extends FloatElement {

        @Override
        public ElementType elementType() {
            return ElementType.BFLOAT16;
        }

        @Override
        public void writeValues(ByteBuffer byteBuffer, float[] values) {
            // ByteBuffer created by FloatElement.createByteBuffer, so will always wrap an array
            BFloat16.floatToBFloat16(values, 0, byteBuffer.array(), byteBuffer.position(), values.length, byteBuffer.order());
            byteBuffer.position(byteBuffer.position() + (values.length * BFloat16.BYTES));
        }

        @Override
        public void readAndWriteValue(ByteBuffer byteBuffer, XContentBuilder b) throws IOException {
            b.value(BFloat16.bFloat16ToFloat(byteBuffer.getShort()));
        }

        @Override
        public Number readValue(ByteBuffer byteBuffer) {
            return BFloat16.bFloat16ToFloat(byteBuffer.getShort());
        }

        @Override
        public boolean isUnitVector(float squaredMagnitude) {
            // bfloat16 needs to be more lenient
            return Math.abs(squaredMagnitude - 1.0f) < 0.02f;
        }

        @Override
        public int getNumBytes(int dimensions) {
            return dimensions * BFloat16.BYTES;
        }
    }

    private static class BitElement extends ByteElement {

        @Override
        public ElementType elementType() {
            return ElementType.BIT;
        }

        @Override
        public ResolvedVector resolveAndValidate(
            VectorData queryVector,
            Integer dims,
            VectorSimilarity effectiveSimilarity,
            boolean isOverridden,
            boolean isNormalized
        ) {
            byte[] vector = queryVector.asByteVector();
            checkDimensions(dims, vector.length);
            return new ResolvedVector.Bits(vector);
        }

        @Override
        void checkVectorMagnitude(VectorSimilarity similarity, UnaryOperator<StringBuilder> appender, float squaredMagnitude) {}

        @Override
        public double computeSquaredMagnitude(VectorData vectorData) {
            int count = 0;
            int i = 0;
            byte[] byteBits = vectorData.asByteVector();
            for (int upperBound = byteBits.length & -8; i < upperBound; i += 8) {
                count += Long.bitCount((long) BitUtil.VH_NATIVE_LONG.get(byteBits, i));
            }

            while (i < byteBits.length) {
                count += Integer.bitCount(byteBits[i] & 255);
                ++i;
            }
            return count;
        }

        @Override
        VectorData parseVectorArray(DocumentParserContext context, int dims, IntBooleanConsumer dimChecker, VectorSimilarity similarity)
            throws IOException {
            return super.parseVectorArray(
                context,
                dims / Byte.SIZE,
                (value, isComplete) -> dimChecker.accept(value * Byte.SIZE, isComplete),
                similarity
            );
        }

        @Override
        public int getNumBytes(int dimensions) {
            assert dimensions % Byte.SIZE == 0;
            return dimensions / Byte.SIZE;
        }

        @Override
        public int parseDimensionCount(DocumentParserContext context) throws IOException {
            return super.parseDimensionCount(context) * Byte.SIZE;
        }

        @Override
        public void checkDimensions(Integer dvDims, int qvDims) {
            super.checkDimensions(dvDims, qvDims * Byte.SIZE);
        }
    }

    public enum VectorSimilarity {
        L2_NORM {
            @Override
            float score(float similarity, ElementType elementType, int dim) {
                return switch (elementType) {
                    case BYTE, FLOAT, BFLOAT16 -> 1f / (1f + similarity * similarity);
                    case BIT -> (dim - similarity) / dim;
                };
            }

            @Override
            public VectorSimilarityFunction vectorSimilarityFunction(IndexVersion indexVersion, ElementType elementType) {
                return VectorSimilarityFunction.EUCLIDEAN;
            }

            @Override
            public VectorSimilarityFunction defaultVectorSimilarityFunction() {
                return VectorSimilarityFunction.EUCLIDEAN;
            }
        },
        COSINE {
            @Override
            float score(float similarity, ElementType elementType, int dim) {
                assert elementType != ElementType.BIT;
                return switch (elementType) {
                    case BYTE, FLOAT, BFLOAT16 -> (1 + similarity) / 2f;
                    default -> throw new IllegalArgumentException("Unsupported element type [" + elementType + "]");
                };
            }

            @Override
            public VectorSimilarityFunction vectorSimilarityFunction(IndexVersion indexVersion, ElementType elementType) {
                return indexVersion.onOrAfter(NORMALIZE_COSINE) && (elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16)
                    ? VectorSimilarityFunction.DOT_PRODUCT
                    : VectorSimilarityFunction.COSINE;
            }

            @Override
            public VectorSimilarityFunction defaultVectorSimilarityFunction() {
                return VectorSimilarityFunction.COSINE;
            }
        },
        DOT_PRODUCT {
            @Override
            float score(float similarity, ElementType elementType, int dim) {
                return switch (elementType) {
                    case BYTE -> 0.5f + similarity / (float) (dim * (1 << 15));
                    case FLOAT, BFLOAT16 -> (1 + similarity) / 2f;
                    default -> throw new IllegalArgumentException("Unsupported element type [" + elementType + "]");
                };
            }

            @Override
            public VectorSimilarityFunction vectorSimilarityFunction(IndexVersion indexVersion, ElementType elementType) {
                return VectorSimilarityFunction.DOT_PRODUCT;
            }

            @Override
            public VectorSimilarityFunction defaultVectorSimilarityFunction() {
                return VectorSimilarityFunction.DOT_PRODUCT;
            }
        },
        MAX_INNER_PRODUCT {
            @Override
            float score(float similarity, ElementType elementType, int dim) {
                return switch (elementType) {
                    case BYTE, FLOAT, BFLOAT16 -> similarity < 0 ? 1 / (1 + -1 * similarity) : similarity + 1;
                    default -> throw new IllegalArgumentException("Unsupported element type [" + elementType + "]");
                };
            }

            @Override
            public VectorSimilarityFunction vectorSimilarityFunction(IndexVersion indexVersion, ElementType elementType) {
                return VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT;
            }

            @Override
            public VectorSimilarityFunction defaultVectorSimilarityFunction() {
                return VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT;
            }
        };

        @Override
        public final String toString() {
            return name().toLowerCase(Locale.ROOT);
        }

        abstract float score(float similarity, ElementType elementType, int dim);

        public abstract VectorSimilarityFunction vectorSimilarityFunction(IndexVersion indexVersion, ElementType elementType);

        /** Used for raw scoring where there is no index to consult, e.g. per-query overrides or non-indexed fields. */
        public abstract VectorSimilarityFunction defaultVectorSimilarityFunction();
    }

    public abstract static class DenseVectorIndexOptions extends IndexOptions {
        final VectorIndexType type;
        /** whether merges use direct I/O for this field's raw vectors (the {@code on_disk_merge} option) */
        final boolean onDiskMerge;

        DenseVectorIndexOptions(VectorIndexType type, boolean onDiskMerge) {
            this.type = type;
            this.onDiskMerge = onDiskMerge;
        }

        public boolean isOnDiskMerge() {
            return onDiskMerge;
        }

        /**
         * Whether searches read the raw vectors kept to rescore with random or sequential advice ({@code on_disk_rescore}).
         * Types without the option use its default.
         */
        public boolean isOnDiskRescore() {
            return DEFAULT_ON_DISK_RESCORE;
        }

        abstract KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        );

        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService,
            @Nullable String sliceField
        ) {
            return getVectorsFormat(elementType, mergingExecutorService, numMergeWorkers, quantizerExecutorService);
        }

        public boolean validate(ElementType elementType, int dim, boolean throwOnError) {
            return validateElementType(elementType, throwOnError) && validateDimension(dim, throwOnError);
        }

        public boolean validateElementType(ElementType elementType) {
            return validateElementType(elementType, true);
        }

        final boolean validateElementType(ElementType elementType, boolean throwOnError) {
            boolean validElementType = type.supportsElementType(elementType);
            if (throwOnError && validElementType == false) {
                throw new IllegalArgumentException(
                    "[element_type] cannot be [" + elementType.toString() + "] when using index type [" + type + "]"
                );
            }
            return validElementType;
        }

        public abstract boolean updatableTo(DenseVectorIndexOptions update);

        public boolean validateDimension(int dim) {
            return validateDimension(dim, true);
        }

        public boolean validateDimension(int dim, boolean throwOnError) {
            boolean supportsDimension = type.supportsDimension(dim);
            if (throwOnError && supportsDimension == false) {
                throw new IllegalArgumentException(type.name + " only supports even dimensions; provided=" + dim);
            }
            return supportsDimension;
        }

        abstract boolean doEquals(DenseVectorIndexOptions other);

        abstract int doHashCode();

        abstract void doXContentFragment(XContentBuilder builder, Params params) throws IOException;

        @Override
        public final void toXContentFragment(XContentBuilder builder, Params params) throws IOException {
            doXContentFragment(builder, params);
            if (onDiskMerge) {
                builder.field("on_disk_merge", true);
            }
        }

        public VectorIndexType getType() {
            return type;
        }

        @Override
        public final boolean equals(Object other) {
            if (other == this) {
                return true;
            }
            if (other == null || other.getClass() != getClass()) {
                return false;
            }
            DenseVectorIndexOptions otherOptions = (DenseVectorIndexOptions) other;
            return Objects.equals(type, otherOptions.type) && onDiskMerge == otherOptions.onDiskMerge && doEquals(otherOptions);
        }

        @Override
        public final int hashCode() {
            return Objects.hash(type, onDiskMerge, doHashCode());
        }

        /**
         * Indicates whether the underlying vector search is performed using a flat (exhaustive) approach.
         * <p>
         * When {@code true}, it means the search does not use any approximate nearest neighbor (ANN)
         * acceleration structures such as HNSW or IVF. Instead, it performs a brute-force comparison
         * against all candidate vectors. This information can be used by higher-level components
         * to decide whether additional acceleration or optimization is necessary.
         *
         * @return {@code true} if the vector search is flat (exhaustive), {@code false} if it uses ANN structures
         */
        public abstract boolean isFlat();
    }

    abstract static class QuantizedIndexOptions extends DenseVectorIndexOptions {
        final RescoreVector rescoreVector;
        final Float confidenceInterval;

        QuantizedIndexOptions(VectorIndexType type, RescoreVector rescoreVector, boolean onDiskMerge) {
            this(type, rescoreVector, null, onDiskMerge);
        }

        QuantizedIndexOptions(VectorIndexType type, RescoreVector rescoreVector, Float confidenceInterval, boolean onDiskMerge) {
            super(type, onDiskMerge);
            this.rescoreVector = rescoreVector;
            this.confidenceInterval = confidenceInterval;
        }

        public Float confidenceInterval() {
            return confidenceInterval;
        }

        public RescoreVector rescoreVector() {
            return rescoreVector;
        }
    }

    public enum VectorIndexType {
        HNSW("hnsw", false) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object mNode = indexOptionsMap.remove("m");
                Object efConstructionNode = indexOptionsMap.remove("ef_construction");
                Object flatIndexThresholdNode = indexOptionsMap.remove("flat_index_threshold");
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");

                int m = XContentMapValues.nodeIntegerValue(mNode, Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN);
                int efConstruction = XContentMapValues.nodeIntegerValue(efConstructionNode, Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH);
                int flatIndexThreshold = XContentMapValues.nodeIntegerValue(flatIndexThresholdNode, -1);
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, false);
                if (onDiskRescore) {
                    throw new IllegalArgumentException("on_disk_rescore is only supported for indexed and quantized vector types");
                }
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);

                return new HnswIndexOptions(m, efConstruction, flatIndexThreshold, onDiskMerge);
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return true;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return true;
            }
        },
        INT8_HNSW("int8_hnsw", true) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                IndexVersion indexVersion = context.indexVersionCreated();
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object mNode = indexOptionsMap.remove("m");
                Object efConstructionNode = indexOptionsMap.remove("ef_construction");
                Float confidenceInterval = parseConfidenceInterval(fieldName, indexOptionsMap, indexVersion);
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                Object flatIndexThresholdNode = indexOptionsMap.remove("flat_index_threshold");

                int m = XContentMapValues.nodeIntegerValue(mNode, Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN);
                int efConstruction = XContentMapValues.nodeIntegerValue(efConstructionNode, Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH);
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, DEFAULT_ON_DISK_RESCORE);
                int flatIndexThreshold = XContentMapValues.nodeIntegerValue(flatIndexThresholdNode, -1);

                RescoreVector rescoreVector = null;
                if (hasRescoreIndexVersion(indexVersion)) {
                    rescoreVector = RescoreVector.fromIndexOptions(indexOptionsMap, indexVersion);
                }
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);
                return new Int8HnswIndexOptions(
                    m,
                    efConstruction,
                    onDiskRescore,
                    rescoreVector,
                    flatIndexThreshold,
                    confidenceInterval,
                    onDiskMerge
                );
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return true;
            }
        },
        INT4_HNSW("int4_hnsw", true) {
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                IndexVersion indexVersion = context.indexVersionCreated();
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object mNode = indexOptionsMap.remove("m");
                Object efConstructionNode = indexOptionsMap.remove("ef_construction");
                Float confidenceInterval = parseConfidenceInterval(fieldName, indexOptionsMap, indexVersion);
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                Object flatIndexThresholdNode = indexOptionsMap.remove("flat_index_threshold");

                int m = XContentMapValues.nodeIntegerValue(mNode, Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN);
                int efConstruction = XContentMapValues.nodeIntegerValue(efConstructionNode, Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH);
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, DEFAULT_ON_DISK_RESCORE);
                int flatIndexThreshold = XContentMapValues.nodeIntegerValue(flatIndexThresholdNode, -1);

                RescoreVector rescoreVector = null;
                if (hasRescoreIndexVersion(indexVersion)) {
                    rescoreVector = RescoreVector.fromIndexOptions(indexOptionsMap, indexVersion);
                }
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);

                return new Int4HnswIndexOptions(
                    m,
                    efConstruction,
                    onDiskRescore,
                    rescoreVector,
                    flatIndexThreshold,
                    confidenceInterval,
                    onDiskMerge
                );
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return dims % 2 == 0;
            }
        },
        FLAT("flat", false) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, false);
                if (onDiskRescore) {
                    throw new IllegalArgumentException("on_disk_rescore is only supported for indexed and quantized vector types");
                }
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);
                return new FlatIndexOptions(onDiskMerge);
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return true;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return true;
            }
        },
        INT8_FLAT("int8_flat", true) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                IndexVersion indexVersion = context.indexVersionCreated();
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                Float confidenceInterval = parseConfidenceInterval(fieldName, indexOptionsMap, indexVersion);
                RescoreVector rescoreVector = null;
                if (hasRescoreIndexVersion(indexVersion)) {
                    rescoreVector = RescoreVector.fromIndexOptions(indexOptionsMap, indexVersion);
                }
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, false);
                if (onDiskRescore) {
                    throw new IllegalArgumentException("on_disk_rescore is only supported for indexed and quantized vector types");
                }
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);
                return new Int8FlatIndexOptions(rescoreVector, confidenceInterval, onDiskMerge);
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return true;
            }
        },
        INT4_FLAT("int4_flat", true) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                IndexVersion indexVersion = context.indexVersionCreated();
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                Float confidenceInterval = parseConfidenceInterval(fieldName, indexOptionsMap, indexVersion);
                RescoreVector rescoreVector = null;
                if (hasRescoreIndexVersion(indexVersion)) {
                    rescoreVector = RescoreVector.fromIndexOptions(indexOptionsMap, indexVersion);
                }
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, false);
                if (onDiskRescore) {
                    throw new IllegalArgumentException("on_disk_rescore is only supported for indexed and quantized vector types");
                }
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);
                return new Int4FlatIndexOptions(rescoreVector, confidenceInterval, onDiskMerge);
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return dims % 2 == 0;
            }
        },
        BBQ_HNSW("bbq_hnsw", true) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                IndexVersion indexVersion = context.indexVersionCreated();
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object mNode = indexOptionsMap.remove("m");
                Object efConstructionNode = indexOptionsMap.remove("ef_construction");
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                Object flatIndexThresholdNode = indexOptionsMap.remove("flat_index_threshold");

                int m = XContentMapValues.nodeIntegerValue(mNode, Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN);
                int efConstruction = XContentMapValues.nodeIntegerValue(efConstructionNode, Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH);
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, DEFAULT_ON_DISK_RESCORE);
                int flatIndexThreshold = XContentMapValues.nodeIntegerValue(flatIndexThresholdNode, -1);

                RescoreVector rescoreVector = null;
                if (hasRescoreIndexVersion(indexVersion)) {
                    rescoreVector = RescoreVector.fromIndexOptions(indexOptionsMap, indexVersion);
                    if (rescoreVector == null && defaultOversampleForBBQ(indexVersion)) {
                        rescoreVector = new RescoreVector(DEFAULT_OVERSAMPLE);
                    }
                }

                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);
                return new BBQHnswIndexOptions(m, efConstruction, onDiskRescore, rescoreVector, flatIndexThreshold, onDiskMerge);
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return dims >= BBQ_MIN_DIMS;
            }
        },
        BBQ_FLAT("bbq_flat", true) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                IndexVersion indexVersion = context.indexVersionCreated();
                RescoreVector rescoreVector = null;
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                if (hasRescoreIndexVersion(indexVersion)) {
                    rescoreVector = RescoreVector.fromIndexOptions(indexOptionsMap, indexVersion);
                    if (rescoreVector == null && defaultOversampleForBBQ(indexVersion)) {
                        rescoreVector = new RescoreVector(DEFAULT_OVERSAMPLE);
                    }
                }
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, false);
                if (onDiskRescore) {
                    throw new IllegalArgumentException("on_disk_rescore is only supported for indexed and quantized vector types");
                }
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);
                return new BBQFlatIndexOptions(rescoreVector, onDiskMerge);
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return dims >= BBQ_MIN_DIMS;
            }
        },
        BBQ_DISK("bbq_disk", true) {
            @Override
            public DenseVectorIndexOptions parseIndexOptions(
                String fieldName,
                Map<String, ?> indexOptionsMap,
                MappingParserContext context,
                boolean experimentalFeaturesEnabled
            ) {
                IndexVersion indexVersion = context.indexVersionCreated();
                boolean onDiskMerge = parseOnDiskMerge(indexOptionsMap);
                Object clusterSizeNode = indexOptionsMap.remove("cluster_size");
                int clusterSize = ES940DiskBBQVectorsFormat.DEFAULT_VECTORS_PER_CLUSTER;
                if (clusterSizeNode != null) {
                    clusterSize = XContentMapValues.nodeIntegerValue(clusterSizeNode);
                    if (clusterSize < MIN_VECTORS_PER_CLUSTER || clusterSize > MAX_VECTORS_PER_CLUSTER) {
                        throw new IllegalArgumentException(
                            "cluster_size must be between "
                                + MIN_VECTORS_PER_CLUSTER
                                + " and "
                                + MAX_VECTORS_PER_CLUSTER
                                + ", got: "
                                + clusterSize
                        );
                    }
                }

                RescoreVector rescoreVector = RescoreVector.fromIndexOptions(indexOptionsMap, indexVersion);

                Object flatIndexBuildThresholdNode = indexOptionsMap.remove("flat_index_threshold");
                int flatIndexThreshold = -1;
                if (flatIndexBuildThresholdNode != null) {
                    flatIndexThreshold = XContentMapValues.nodeIntegerValue(flatIndexBuildThresholdNode);
                    if (flatIndexThreshold < -1) {
                        throw new IllegalArgumentException(
                            "flat_index_threshold must be -1 (dynamic), 0 (disabled), or > 0, got: "
                                + flatIndexThreshold
                                + " for field ["
                                + fieldName
                                + "]"
                        );
                    }
                }

                Object visitPercentageNode = indexOptionsMap.remove("default_visit_percentage");
                double visitPercentage = 0d;
                if (visitPercentageNode != null) {
                    visitPercentage = (float) XContentMapValues.nodeDoubleValue(visitPercentageNode);
                    if (visitPercentage < 0d || visitPercentage > 100d) {
                        throw new IllegalArgumentException(
                            "default_visit_percentage must be between 0.0 and 100.0, got: "
                                + visitPercentage
                                + " for field ["
                                + fieldName
                                + "]"
                        );
                    }
                }

                Object onDiskRescoreNode = indexOptionsMap.remove("on_disk_rescore");
                boolean onDiskRescore = XContentMapValues.nodeBooleanValue(onDiskRescoreNode, DEFAULT_ON_DISK_RESCORE);

                BBQIVFIndexOptions.QuantizationType quantizationType;
                if (BBQIVFIndexOptions.ASH_QUANTIZATION_FEATURE_FLAG.isEnabled()) {
                    // Parse quantization_type before bits so we can set the correct default
                    String quantizationTypeString = XContentMapValues.nodeStringValue(indexOptionsMap.remove("quantization_type"), "osq");
                    quantizationType = BBQIVFIndexOptions.QuantizationType.fromString(quantizationTypeString);
                } else {
                    quantizationType = BBQIVFIndexOptions.QuantizationType.OSQ;
                }
                if (quantizationType == BBQIVFIndexOptions.QuantizationType.ASH
                    && indexVersion.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT) == false) {
                    throw new IllegalArgumentException(
                        "quantization_type 'ash' is not supported on indices created before version "
                            + IndexVersions.DISK_BBQ_ES970_FORMAT.toReleaseVersion()
                            + " for field ["
                            + fieldName
                            + "]"
                    );
                }
                // ASH is not written without experimental features, so reject it here rather than write an OSQ format the
                // mapping does not ask for
                if (quantizationType == BBQIVFIndexOptions.QuantizationType.ASH && experimentalFeaturesEnabled == false) {
                    throw new IllegalArgumentException(
                        "quantization_type 'ash' requires ["
                            + IndexSettings.DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING.getKey()
                            + "] to be enabled for field ["
                            + fieldName
                            + "]"
                    );
                }

                boolean isAsh = quantizationType == BBQIVFIndexOptions.QuantizationType.ASH;
                Object quantizeBitsNode = indexOptionsMap.remove("bits");
                // ASH leaves unset bits to be derived from the vector dimension when the field is written, see
                // IvfSegmentConfig.AshConfig#forDims
                Integer quantizeBits = quantizeBitsNode == null && isAsh
                    ? null
                    : XContentMapValues.nodeIntegerValue(quantizeBitsNode, DEFAULT_BBQ_IVF_QUANTIZE_BITS);
                if (quantizeBits != null) {
                    if (isAsh) {
                        if (IvfSegmentConfig.AshConfig.isValidBitsPerDim(quantizeBits) == false) {
                            throw new IllegalArgumentException(
                                "'bits' must be one of "
                                    + IvfSegmentConfig.AshConfig.supportedBitsPerDim()
                                    + " for ASH quantization, got: "
                                    + quantizeBits
                                    + " for field ["
                                    + fieldName
                                    + "]"
                            );
                        }
                    } else {
                        // check the range before narrowing, so that e.g. 257 is not accepted as 1
                        if (quantizeBits < 0
                            || quantizeBits > Byte.MAX_VALUE
                            || QuantEncoding.isValidBits(quantizeBits.byteValue()) == false) {
                            throw new IllegalArgumentException(
                                "'bits' must be 1, 2, 4 or 7, got: " + quantizeBits + " for field [" + fieldName + "]"
                            );
                        }
                    }
                    if (rescoreVector == null) {
                        rescoreVector = BBQIVFIndexOptions.defaultRescoreVector(quantizeBits);
                    }
                }

                Object autoCalibrateMapValue = indexOptionsMap.remove(DenseVectorAutoCalibrate.NAME);
                DenseVectorAutoCalibrate autoCalibrate;
                if (autoCalibrateMapValue == null && isAsh) {
                    // Disable autocalibration by default when using ASH
                    autoCalibrate = DenseVectorAutoCalibrate.DEFAULT_DISABLED;
                } else {
                    autoCalibrate = DenseVectorAutoCalibrate.parse(
                        autoCalibrateMapValue,
                        indexVersion,
                        context::clusterHasFeature,
                        fieldName
                    );
                }
                if (isAsh && autoCalibrate.enabled()) {
                    throw new IllegalArgumentException(
                        "'auto_calibrate' is not supported with 'quantization_type' 'ash' for field [" + fieldName + "]"
                    );
                }

                boolean doPrecondition = XContentMapValues.nodeBooleanValue(indexOptionsMap.remove("precondition"), false);
                MappingParser.checkNoRemainingFields(fieldName, indexOptionsMap);
                return new BBQIVFIndexOptions(
                    clusterSize,
                    flatIndexThreshold,
                    visitPercentage,
                    onDiskRescore,
                    rescoreVector,
                    indexVersion,
                    doPrecondition,
                    quantizeBits,
                    experimentalFeaturesEnabled,
                    autoCalibrate,
                    quantizationType,
                    onDiskMerge
                );
            }

            @Override
            public boolean supportsElementType(ElementType elementType) {
                return elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16 || elementType == ElementType.BYTE;
            }

            @Override
            public boolean supportsDimension(int dims) {
                return true;
            }
        };

        public static Optional<VectorIndexType> fromString(String type) {
            return Stream.of(VectorIndexType.values()).filter(vectorIndexType -> vectorIndexType.name.equals(type)).findFirst();
        }

        private final String name;
        private final boolean quantized;

        VectorIndexType(String name, boolean quantized) {
            this.name = name;
            this.quantized = quantized;
        }

        public abstract DenseVectorIndexOptions parseIndexOptions(
            String fieldName,
            Map<String, ?> indexOptionsMap,
            MappingParserContext context,
            boolean experimentalFeaturesEnabled
        );

        public abstract boolean supportsElementType(ElementType elementType);

        public abstract boolean supportsDimension(int dims);

        public boolean isQuantized() {
            return quantized;
        }

        public String getName() {
            return name;
        }

        @Override
        public String toString() {
            return name;
        }
    }

    static class Int8FlatIndexOptions extends QuantizedIndexOptions {
        Int8FlatIndexOptions(RescoreVector rescoreVector, boolean onDiskMerge) {
            this(rescoreVector, null, onDiskMerge);
        }

        Int8FlatIndexOptions(RescoreVector rescoreVector, Float confidenceInterval, boolean onDiskMerge) {
            super(VectorIndexType.INT8_FLAT, rescoreVector, confidenceInterval, onDiskMerge);
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            if (confidenceInterval != null) {
                builder.field("confidence_interval", confidenceInterval);
            }
            if (rescoreVector != null) {
                rescoreVector.toXContent(builder, params);
            }
        }

        @Override
        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            assert elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            return new ES94ScalarQuantizedVectorsFormat(elementType, 7);
        }

        @Override
        boolean doEquals(DenseVectorIndexOptions o) {
            Int8FlatIndexOptions that = (Int8FlatIndexOptions) o;
            return Objects.equals(rescoreVector, that.rescoreVector) && Objects.equals(confidenceInterval, that.confidenceInterval);
        }

        @Override
        int doHashCode() {
            return Objects.hash(rescoreVector, confidenceInterval);
        }

        @Override
        public boolean isFlat() {
            return true;
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            return update.type.equals(this.type)
                || update.type.equals(VectorIndexType.HNSW)
                || update.type.equals(VectorIndexType.INT8_HNSW)
                || update.type.equals(VectorIndexType.INT4_HNSW)
                || update.type.equals(VectorIndexType.BBQ_HNSW)
                || update.type.equals(VectorIndexType.INT4_FLAT)
                || update.type.equals(VectorIndexType.BBQ_FLAT);
        }
    }

    static class FlatIndexOptions extends DenseVectorIndexOptions {

        FlatIndexOptions(boolean onDiskMerge) {
            super(VectorIndexType.FLAT, onDiskMerge);
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
        }

        @Override
        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            return new ES93FlatVectorFormat(elementType);
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            return true;
        }

        @Override
        public boolean doEquals(DenseVectorIndexOptions o) {
            return o instanceof FlatIndexOptions;
        }

        @Override
        public int doHashCode() {
            return Objects.hash(type);
        }

        @Override
        public boolean isFlat() {
            return true;
        }
    }

    public static class Int4HnswIndexOptions extends QuantizedIndexOptions {
        private final int m;
        private final int efConstruction;
        private final boolean onDiskRescore;
        private final int flatIndexThreshold;

        public Int4HnswIndexOptions(
            int m,
            int efConstruction,
            boolean onDiskRescore,
            RescoreVector rescoreVector,
            int flatIndexThreshold,
            boolean onDiskMerge
        ) {
            this(m, efConstruction, onDiskRescore, rescoreVector, flatIndexThreshold, null, onDiskMerge);
        }

        public Int4HnswIndexOptions(
            int m,
            int efConstruction,
            boolean onDiskRescore,
            RescoreVector rescoreVector,
            int flatIndexThreshold,
            Float confidenceInterval,
            boolean onDiskMerge
        ) {
            super(VectorIndexType.INT4_HNSW, rescoreVector, confidenceInterval, onDiskMerge);
            this.m = m;
            this.efConstruction = efConstruction;
            this.onDiskRescore = onDiskRescore;
            this.flatIndexThreshold = flatIndexThreshold;
        }

        @Override
        public KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            assert elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            return new ES94HnswScalarQuantizedVectorsFormat(
                m,
                efConstruction,
                elementType,
                4,
                numMergeWorkers,
                mergingExecutorService,
                flatIndexThreshold
            );
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            builder.field("m", m);
            builder.field("ef_construction", efConstruction);
            if (confidenceInterval != null) {
                builder.field("confidence_interval", confidenceInterval);
            }
            if (onDiskRescore != DEFAULT_ON_DISK_RESCORE) {
                builder.field("on_disk_rescore", onDiskRescore);
            }
            if (rescoreVector != null) {
                rescoreVector.toXContent(builder, params);
            }
            if (flatIndexThreshold >= 0) {
                builder.field("flat_index_threshold", flatIndexThreshold);
            }
        }

        @Override
        public boolean doEquals(DenseVectorIndexOptions o) {
            Int4HnswIndexOptions that = (Int4HnswIndexOptions) o;
            return m == that.m
                && efConstruction == that.efConstruction
                && onDiskRescore == that.onDiskRescore
                && Objects.equals(rescoreVector, that.rescoreVector)
                && Objects.equals(confidenceInterval, that.confidenceInterval)
                && flatIndexThreshold == that.flatIndexThreshold;
        }

        @Override
        public int doHashCode() {
            return Objects.hash(m, efConstruction, onDiskRescore, rescoreVector, confidenceInterval, flatIndexThreshold);
        }

        @Override
        public boolean isFlat() {
            return false;
        }

        @Override
        public boolean isOnDiskRescore() {
            return onDiskRescore;
        }

        public int flatIndexThreshold() {
            return flatIndexThreshold;
        }

        @Override
        public String toString() {
            return "{type="
                + type
                + ", m="
                + m
                + ", ef_construction="
                + efConstruction
                + ", on_disk_rescore="
                + onDiskRescore
                + ", rescore_vector="
                + (rescoreVector == null ? "none" : rescoreVector)
                + ", flat_index_threshold="
                + flatIndexThreshold
                + ", on_disk_merge="
                + onDiskMerge
                + "}";
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            boolean updatable = false;
            if (update.type.equals(VectorIndexType.INT4_HNSW)) {
                Int4HnswIndexOptions int4HnswIndexOptions = (Int4HnswIndexOptions) update;
                // fewer connections would break assumptions on max number of connections (based on largest previous graph) during merge
                updatable = int4HnswIndexOptions.m >= this.m;
            } else if (update.type.equals(VectorIndexType.BBQ_HNSW)) {
                updatable = ((BBQHnswIndexOptions) update).m >= m;
            }
            return updatable;
        }
    }

    static class Int4FlatIndexOptions extends QuantizedIndexOptions {
        Int4FlatIndexOptions(RescoreVector rescoreVector, boolean onDiskMerge) {
            this(rescoreVector, null, onDiskMerge);
        }

        Int4FlatIndexOptions(RescoreVector rescoreVector, Float confidenceInterval, boolean onDiskMerge) {
            super(VectorIndexType.INT4_FLAT, rescoreVector, confidenceInterval, onDiskMerge);
        }

        @Override
        public KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            assert elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            return new ES94ScalarQuantizedVectorsFormat(elementType, 4);
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            if (confidenceInterval != null) {
                builder.field("confidence_interval", confidenceInterval);
            }
            if (rescoreVector != null) {
                rescoreVector.toXContent(builder, params);
            }
        }

        @Override
        public boolean doEquals(DenseVectorIndexOptions o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Int4FlatIndexOptions that = (Int4FlatIndexOptions) o;
            return Objects.equals(rescoreVector, that.rescoreVector) && Objects.equals(confidenceInterval, that.confidenceInterval);
        }

        @Override
        public int doHashCode() {
            return Objects.hash(rescoreVector, confidenceInterval);
        }

        @Override
        public boolean isFlat() {
            return true;
        }

        @Override
        public String toString() {
            return "{type=" + type + ", rescore_vector=" + rescoreVector + ", on_disk_merge=" + onDiskMerge + "}";
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            // TODO: add support for updating from flat, hnsw, and int8_hnsw and updating params
            return update.type.equals(this.type)
                || update.type.equals(VectorIndexType.HNSW)
                || update.type.equals(VectorIndexType.INT8_HNSW)
                || update.type.equals(VectorIndexType.INT4_HNSW)
                || update.type.equals(VectorIndexType.BBQ_HNSW)
                || update.type.equals(VectorIndexType.BBQ_FLAT);
        }
    }

    public static class Int8HnswIndexOptions extends QuantizedIndexOptions {
        private final int m;
        private final int efConstruction;
        private final boolean onDiskRescore;
        private final int flatIndexThreshold;

        public Int8HnswIndexOptions(
            int m,
            int efConstruction,
            boolean onDiskRescore,
            RescoreVector rescoreVector,
            int flatIndexThreshold,
            boolean onDiskMerge
        ) {
            this(m, efConstruction, onDiskRescore, rescoreVector, flatIndexThreshold, null, onDiskMerge);
        }

        public Int8HnswIndexOptions(
            int m,
            int efConstruction,
            boolean onDiskRescore,
            RescoreVector rescoreVector,
            int flatIndexThreshold,
            Float confidenceInterval,
            boolean onDiskMerge
        ) {
            super(VectorIndexType.INT8_HNSW, rescoreVector, confidenceInterval, onDiskMerge);
            this.m = m;
            this.efConstruction = efConstruction;
            this.onDiskRescore = onDiskRescore;
            this.flatIndexThreshold = flatIndexThreshold;
        }

        @Override
        public KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            assert elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            return new ES94HnswScalarQuantizedVectorsFormat(
                m,
                efConstruction,
                elementType,
                7,
                numMergeWorkers,
                mergingExecutorService,
                flatIndexThreshold
            );
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            builder.field("m", m);
            builder.field("ef_construction", efConstruction);
            if (confidenceInterval != null) {
                builder.field("confidence_interval", confidenceInterval);
            }
            if (onDiskRescore != DEFAULT_ON_DISK_RESCORE) {
                builder.field("on_disk_rescore", onDiskRescore);
            }
            if (rescoreVector != null) {
                rescoreVector.toXContent(builder, params);
            }
            if (flatIndexThreshold >= 0) {
                builder.field("flat_index_threshold", flatIndexThreshold);
            }
        }

        @Override
        public boolean doEquals(DenseVectorIndexOptions o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Int8HnswIndexOptions that = (Int8HnswIndexOptions) o;
            return m == that.m
                && efConstruction == that.efConstruction
                && onDiskRescore == that.onDiskRescore
                && Objects.equals(rescoreVector, that.rescoreVector)
                && Objects.equals(confidenceInterval, that.confidenceInterval)
                && flatIndexThreshold == that.flatIndexThreshold;
        }

        @Override
        public int doHashCode() {
            return Objects.hash(m, efConstruction, onDiskRescore, rescoreVector, confidenceInterval, flatIndexThreshold);
        }

        @Override
        public boolean isFlat() {
            return false;
        }

        public int m() {
            return m;
        }

        public int efConstruction() {
            return efConstruction;
        }

        @Override
        public boolean isOnDiskRescore() {
            return onDiskRescore;
        }

        public int flatIndexThreshold() {
            return flatIndexThreshold;
        }

        public Float confidenceInterval() {
            return confidenceInterval;
        }

        @Override
        public String toString() {
            return "{type="
                + type
                + ", m="
                + m
                + ", ef_construction="
                + efConstruction
                + ", on_disk_rescore="
                + onDiskRescore
                + ", rescore_vector="
                + (rescoreVector == null ? "none" : rescoreVector)
                + ", flat_index_threshold="
                + flatIndexThreshold
                + ", on_disk_merge="
                + onDiskMerge
                + "}";
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            boolean updatable;
            if (update.type.equals(this.type)) {
                Int8HnswIndexOptions int8HnswIndexOptions = (Int8HnswIndexOptions) update;
                // fewer connections would break assumptions on max number of connections (based on largest previous graph) during merge
                updatable = int8HnswIndexOptions.m >= this.m;
            } else {
                updatable = update.type.equals(VectorIndexType.INT4_HNSW) && ((Int4HnswIndexOptions) update).m >= this.m
                    || (update.type.equals(VectorIndexType.BBQ_HNSW) && ((BBQHnswIndexOptions) update).m >= m);
            }
            return updatable;
        }
    }

    public static class HnswIndexOptions extends DenseVectorIndexOptions {
        private final int m;
        private final int efConstruction;
        private final int flatIndexThreshold;

        HnswIndexOptions(int m, int efConstruction, int flatIndexThreshold, boolean onDiskMerge) {
            super(VectorIndexType.HNSW, onDiskMerge);
            this.m = m;
            this.efConstruction = efConstruction;
            this.flatIndexThreshold = flatIndexThreshold;
        }

        @Override
        public KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            return new ES93HnswVectorsFormat(m, efConstruction, elementType, numMergeWorkers, mergingExecutorService, flatIndexThreshold);
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            boolean updatable = update.type.equals(this.type);
            if (updatable) {
                // fewer connections would break assumptions on max number of connections (based on largest previous graph) during merge
                HnswIndexOptions hnswIndexOptions = (HnswIndexOptions) update;
                updatable = hnswIndexOptions.m >= this.m;
            }
            return updatable
                || (update.type.equals(VectorIndexType.INT8_HNSW) && ((Int8HnswIndexOptions) update).m >= m)
                || (update.type.equals(VectorIndexType.INT4_HNSW) && ((Int4HnswIndexOptions) update).m >= m)
                || (update.type.equals(VectorIndexType.BBQ_HNSW) && ((BBQHnswIndexOptions) update).m >= m);
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            builder.field("m", m);
            builder.field("ef_construction", efConstruction);
            if (flatIndexThreshold >= 0) {
                builder.field("flat_index_threshold", flatIndexThreshold);
            }
        }

        @Override
        public boolean doEquals(DenseVectorIndexOptions o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            HnswIndexOptions that = (HnswIndexOptions) o;
            return m == that.m && efConstruction == that.efConstruction && flatIndexThreshold == that.flatIndexThreshold;
        }

        @Override
        public int doHashCode() {
            return Objects.hash(m, efConstruction, flatIndexThreshold);
        }

        @Override
        public boolean isFlat() {
            return false;
        }

        public int m() {
            return m;
        }

        public int efConstruction() {
            return efConstruction;
        }

        public int flatIndexThreshold() {
            return flatIndexThreshold;
        }

        @Override
        public String toString() {
            return "{type="
                + type
                + ", m="
                + m
                + ", ef_construction="
                + efConstruction
                + ", flat_index_threshold="
                + flatIndexThreshold
                + ", on_disk_merge="
                + onDiskMerge
                + "}";
        }
    }

    public static class BBQHnswIndexOptions extends QuantizedIndexOptions {
        private final int m;
        private final int efConstruction;
        private final boolean onDiskRescore;
        private final int flatIndexThreshold;

        public BBQHnswIndexOptions(
            int m,
            int efConstruction,
            boolean onDiskRescore,
            RescoreVector rescoreVector,
            int flatIndexThreshold,
            boolean onDiskMerge
        ) {
            super(VectorIndexType.BBQ_HNSW, rescoreVector, onDiskMerge);
            this.m = m;
            this.efConstruction = efConstruction;
            this.onDiskRescore = onDiskRescore;
            this.flatIndexThreshold = flatIndexThreshold;
        }

        @Override
        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            assert elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            return new ES93HnswBinaryQuantizedVectorsFormat(
                m,
                efConstruction,
                elementType,
                numMergeWorkers,
                mergingExecutorService,
                flatIndexThreshold
            );
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            return update.type.equals(this.type) && ((BBQHnswIndexOptions) update).m >= this.m;
        }

        @Override
        boolean doEquals(DenseVectorIndexOptions other) {
            BBQHnswIndexOptions that = (BBQHnswIndexOptions) other;
            return m == that.m
                && efConstruction == that.efConstruction
                && onDiskRescore == that.onDiskRescore
                && Objects.equals(rescoreVector, that.rescoreVector)
                && flatIndexThreshold == that.flatIndexThreshold;
        }

        @Override
        int doHashCode() {
            return Objects.hash(m, efConstruction, onDiskRescore, rescoreVector, flatIndexThreshold);
        }

        @Override
        public boolean isFlat() {
            return false;
        }

        public int m() {
            return m;
        }

        public int efConstruction() {
            return efConstruction;
        }

        @Override
        public boolean isOnDiskRescore() {
            return onDiskRescore;
        }

        public int flatIndexThreshold() {
            return flatIndexThreshold;
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            builder.field("m", m);
            builder.field("ef_construction", efConstruction);
            if (onDiskRescore != DEFAULT_ON_DISK_RESCORE) {
                builder.field("on_disk_rescore", onDiskRescore);
            }
            if (rescoreVector != null) {
                rescoreVector.toXContent(builder, params);
            }
            if (flatIndexThreshold >= 0) {
                builder.field("flat_index_threshold", flatIndexThreshold);
            }
        }

        @Override
        public boolean validateDimension(int dim, boolean throwOnError) {
            boolean supportsDimension = type.supportsDimension(dim);
            if (throwOnError && supportsDimension == false) {
                throw new IllegalArgumentException(
                    type.name + " does not support dimensions fewer than " + BBQ_MIN_DIMS + "; provided=" + dim
                );
            }
            return supportsDimension;
        }
    }

    static class BBQFlatIndexOptions extends QuantizedIndexOptions {
        private final int CLASS_NAME_HASH = this.getClass().getName().hashCode();

        BBQFlatIndexOptions(RescoreVector rescoreVector, boolean onDiskMerge) {
            super(VectorIndexType.BBQ_FLAT, rescoreVector, onDiskMerge);
        }

        @Override
        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            assert elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16;
            return new ES93BinaryQuantizedVectorsFormat(elementType);
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            return update.type.equals(this.type) || update.type.equals(VectorIndexType.BBQ_HNSW);
        }

        @Override
        boolean doEquals(DenseVectorIndexOptions other) {
            return other instanceof BBQFlatIndexOptions;
        }

        @Override
        int doHashCode() {
            return CLASS_NAME_HASH;
        }

        @Override
        public boolean isFlat() {
            return true;
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            if (rescoreVector != null) {
                rescoreVector.toXContent(builder, params);
            }
        }

        @Override
        public boolean validateDimension(int dim, boolean throwOnError) {
            boolean supportsDimension = type.supportsDimension(dim);
            if (throwOnError && supportsDimension == false) {
                throw new IllegalArgumentException(
                    type.name + " does not support dimensions fewer than " + BBQ_MIN_DIMS + "; provided=" + dim
                );
            }
            return supportsDimension;
        }

    }

    public static class BBQIVFIndexOptions extends QuantizedIndexOptions {

        /**
         * Gates {@code quantization_type: ash}, which also needs {@code index.dense_vector.experimental_features}.
         * The flag is on in snapshot builds and can be turned on in release builds with
         * {@code -Des.ash_quantization_feature_flag_enabled=true}.
         * TODO: consider dropping this feature flag before 9.7.0 is released, making ASH available to all 970 indices.
         */
        public static final FeatureFlag ASH_QUANTIZATION_FEATURE_FLAG = new FeatureFlag("ash_quantization");

        final int clusterSize;
        final int flatIndexThreshold;
        final double defaultVisitPercentage;
        final boolean onDiskRescore;
        final IndexVersion indexVersionCreated;
        /** The configured bits; only {@code null} for ASH, which then derives them from the vector dimension. */
        @Nullable
        final Integer bits;
        final boolean doPrecondition;
        final boolean experimentalFeaturesEnabled;
        final DenseVectorAutoCalibrate autoCalibrate;
        final QuantizationType quantizationType;

        public enum QuantizationType {
            OSQ("osq"),
            ASH("ash");

            private final String name;

            QuantizationType(String name) {
                this.name = name;
            }

            @Override
            public String toString() {
                return name;
            }

            public static QuantizationType fromString(String name) {
                for (QuantizationType type : QuantizationType.values()) {
                    if (type.name.equalsIgnoreCase(name)) {
                        return type;
                    }
                }
                throw new IllegalArgumentException(
                    "Unknown quantization type: " + name + " must be one of " + Arrays.toString(QuantizationType.values())
                );
            }
        }

        public BBQIVFIndexOptions(
            int clusterSize,
            int flatIndexThreshold,
            double defaultVisitPercentage,
            boolean onDiskRescore,
            RescoreVector rescoreVector,
            IndexVersion indexVersionCreated,
            boolean doPrecondition,
            @Nullable Integer bits,
            boolean experimentalFeaturesEnabled,
            @Nullable DenseVectorAutoCalibrate autoCalibrate,
            QuantizationType quantizationType,
            boolean onDiskMerge
        ) {
            super(VectorIndexType.BBQ_DISK, rescoreVector, onDiskMerge);
            if (bits == null && quantizationType != QuantizationType.ASH) {
                throw new IllegalArgumentException("bits must be set for quantization type [" + quantizationType + "]");
            }
            this.clusterSize = clusterSize;
            this.flatIndexThreshold = flatIndexThreshold;
            this.defaultVisitPercentage = defaultVisitPercentage;
            this.onDiskRescore = onDiskRescore;
            this.indexVersionCreated = indexVersionCreated;
            this.bits = bits;
            this.doPrecondition = doPrecondition;
            this.experimentalFeaturesEnabled = experimentalFeaturesEnabled;
            this.autoCalibrate = autoCalibrate == null ? DenseVectorAutoCalibrate.defaultAutoCalibrate(indexVersionCreated) : autoCalibrate;
            this.quantizationType = quantizationType;
        }

        @Override
        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService
        ) {
            return getVectorsFormat(elementType, mergingExecutorService, numMergeWorkers, quantizerExecutorService, null);
        }

        @Override
        KnnVectorsFormat getVectorsFormat(
            ElementType elementType,
            ExecutorService mergingExecutorService,
            int numMergeWorkers,
            ExecutorService quantizerExecutorService,
            @Nullable String sliceField
        ) {
            assert elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16 || elementType == ElementType.BYTE;
            if (indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_LICENSE_ENFORCEMENT)) {
                // if we got here, this means we didn't get the plugin installed, so we should throw an exception
                throw new ElasticsearchSecurityException(
                    "current license is non-compliant for [{}]",
                    RestStatus.FORBIDDEN,
                    VectorIndexType.BBQ_DISK.name
                );
            }
            if (indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT)
                && experimentalFeaturesEnabled
                && Build.current().isSnapshot()) {
                if (usesAshFormat()) {
                    return new ESNextDiskASHVectorsFormat(
                        ashConfigResolver(),
                        clusterSize,
                        ESNextDiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                        elementType,
                        mergingExecutorService,
                        numMergeWorkers,
                        quantizerExecutorService,
                        flatIndexThreshold,
                        sliceField,
                        IvfFlushConfigSource.empty(),
                        IvfMergeConfigResolver.useCodecDefault(),
                        NoopCircuitBreaker.INSTANCE
                    );
                }
                IvfMergeConfigResolver nextMergeConfigResolver = autoCalibrate()
                    ? IvfAutoCalibration.mergeConfigResolver(clusterSize, autoCalibrationProfile())
                    : IvfMergeConfigResolver.useCodecDefault();
                return new ESNextDiskBBQVectorsFormat(
                    QuantEncoding.fromBits((byte) resolve(null).bits()),
                    clusterSize,
                    ESNextDiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                    elementType,
                    mergingExecutorService,
                    numMergeWorkers,
                    doPrecondition,
                    ESNextDiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                    flatIndexThreshold,
                    sliceField,
                    IvfFlushConfigSource.empty(),
                    nextMergeConfigResolver
                );
            } else if (indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT)) {
                if (usesAshFormat()) {
                    return new ES970DiskASHVectorsFormat(
                        ashConfigResolver(),
                        clusterSize,
                        ES970DiskASHVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                        elementType,
                        mergingExecutorService,
                        numMergeWorkers,
                        quantizerExecutorService,
                        flatIndexThreshold,
                        sliceField,
                        IvfFlushConfigSource.empty(),
                        IvfMergeConfigResolver.useCodecDefault(),
                        NoopCircuitBreaker.INSTANCE
                    );
                } else {
                    IvfMergeConfigResolver mergeConfigResolver = autoCalibrate()
                        ? IvfAutoCalibration.mergeConfigResolver(clusterSize, autoCalibrationProfile())
                        : IvfMergeConfigResolver.useCodecDefault();
                    return new ES970DiskBBQVectorsFormat(
                        QuantEncoding.fromBits((byte) resolve(null).bits()),
                        clusterSize,
                        ES970DiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                        elementType,
                        mergingExecutorService,
                        numMergeWorkers,
                        doPrecondition,
                        ES970DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                        flatIndexThreshold,
                        sliceField,
                        IvfFlushConfigSource.empty(),
                        mergeConfigResolver
                    );
                }
            } else if (indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES950_AUTO_CALIBRATE)) {
                IvfMergeConfigResolver mergeConfigResolver = autoCalibrate()
                    ? IvfAutoCalibration.mergeConfigResolver(clusterSize, autoCalibrationProfile())
                    : IvfMergeConfigResolver.useCodecDefault();
                return new ES950DiskBBQVectorsFormat(
                    QuantEncoding.fromBits((byte) resolve(null).bits()),
                    clusterSize,
                    ES950DiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                    elementType,
                    mergingExecutorService,
                    numMergeWorkers,
                    doPrecondition,
                    ES950DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                    flatIndexThreshold,
                    IvfFlushConfigSource.empty(),
                    mergeConfigResolver
                );
            } else {
                return new ES940DiskBBQVectorsFormat(
                    ES940DiskBBQVectorsFormat.QuantEncoding.fromBits((byte) resolve(null).bits()),
                    clusterSize,
                    ES940DiskBBQVectorsFormat.DEFAULT_CENTROIDS_PER_PARENT_CLUSTER,
                    elementType,
                    mergingExecutorService,
                    numMergeWorkers,
                    doPrecondition,
                    ES940DiskBBQVectorsFormat.DEFAULT_PRECONDITIONING_BLOCK_DIMENSION,
                    flatIndexThreshold,
                    ES940DiskBBQVectorsFormat.VERSION_CURRENT
                );
            }
        }

        @Override
        public boolean updatableTo(DenseVectorIndexOptions update) {
            if (update.type.equals(this.type) == false) {
                return false;
            }
            BBQIVFIndexOptions that = (BBQIVFIndexOptions) update;
            return this.doPrecondition == that.doPrecondition && Objects.equals(this.quantizationType, that.quantizationType);
        }

        @Override
        boolean doEquals(DenseVectorIndexOptions other) {
            BBQIVFIndexOptions that = (BBQIVFIndexOptions) other;
            return clusterSize == that.clusterSize
                && flatIndexThreshold == that.flatIndexThreshold
                && defaultVisitPercentage == that.defaultVisitPercentage
                && onDiskRescore == that.onDiskRescore
                && Objects.equals(bits, that.bits)
                && doPrecondition == that.doPrecondition
                && Objects.equals(autoCalibrate, that.autoCalibrate)
                && Objects.equals(quantizationType, that.quantizationType)
                && Objects.equals(rescoreVector, that.rescoreVector);
        }

        @Override
        int doHashCode() {
            return Objects.hash(
                clusterSize,
                flatIndexThreshold,
                defaultVisitPercentage,
                onDiskRescore,
                bits,
                doPrecondition,
                autoCalibrate,
                quantizationType,
                rescoreVector
            );
        }

        @Override
        public boolean isFlat() {
            return false;
        }

        @Override
        void doXContentFragment(XContentBuilder builder, Params params) throws IOException {
            builder.field("type", type);
            builder.field("cluster_size", clusterSize);
            builder.field("flat_index_threshold", flatIndexThreshold);
            builder.field("default_visit_percentage", defaultVisitPercentage);
            if (onDiskRescore != DEFAULT_ON_DISK_RESCORE) {
                builder.field("on_disk_rescore", onDiskRescore);
            }
            if (rescoreVector != null) {
                rescoreVector.toXContent(builder, params);
            }
            if (bits != null) {
                builder.field("bits", bits);
            }
            if (doPrecondition) {
                builder.field("precondition", doPrecondition);
            }
            autoCalibrate.toXContent(builder, params);
            if (quantizationType == QuantizationType.ASH) {
                builder.field("quantization_type", quantizationType);
            }
        }

        public int getClusterSize() {
            return clusterSize;
        }

        public int getFlatIndexThreshold() {
            return flatIndexThreshold;
        }

        public double getDefaultVisitPercentage() {
            return defaultVisitPercentage;
        }

        @Override
        public boolean isOnDiskRescore() {
            return onDiskRescore;
        }

        public boolean doPrecondition() {
            return doPrecondition;
        }

        public boolean autoCalibrate() {
            return autoCalibrate.enabled();
        }

        public IvfAutoCalibrationProfile autoCalibrationProfile() {
            return autoCalibrate.profile();
        }

        /**
         * Returns the configured bits, or {@code null} when ASH is left to derive them from the vector dimension. Use
         * {@link #resolve} for the bits a field of a given dimension is quantized with.
         */
        @Nullable
        public Integer getBits() {
            return bits;
        }

        /**
         * Whether fields with these options are written with an ASH format rather than OSQ. Both the mapper and
         * {@code DiskBBQPlugin} choose the format through this method, so that the bits a field is written with and
         * the bits its queries expect stay in agreement.
         */
        public boolean usesAshFormat() {
            return quantizationType == QuantizationType.ASH
                && ASH_QUANTIZATION_FEATURE_FLAG.isEnabled()
                && experimentalFeaturesEnabled
                && indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT);
        }

        /**
         * The bits a field is quantized with and the rescore oversampling it gets by default, see {@link #resolve}.
         *
         * @param rescoreVector the rescore oversampling, or {@code null} for none
         */
        public record Quantization(int bits, @Nullable RescoreVector rescoreVector) {}

        /**
         * Resolves the bits a field with {@code dims} dimensions is quantized with, and its rescore oversampling.
         * <ul>
         *     <li>Configured bits are used as they are, with the configured oversampling, which the parser already
         *     defaults for them.</li>
         *     <li>Otherwise, which only happens for ASH, the bits are derived from the dimension when the field is
         *     written with the ASH format. When it falls back to an OSQ format, see {@link #usesAshFormat}, or when
         *     {@code dims} is {@code null} because no vectors have been indexed yet, they are the fixed ASH default.
         *     The oversampling is the configured one, or the default for those bits.</li>
         * </ul>
         * The OSQ formats are built without the dimension, and resolve with {@code null}.
         */
        public Quantization resolve(@Nullable Integer dims) {
            if (bits != null) {
                return new Quantization(bits, rescoreVector);
            }
            int derivedBits = usesAshFormat() && dims != null
                ? IvfSegmentConfig.AshConfig.defaultBitsPerDim(dims)
                : IvfSegmentConfig.AshConfig.DEFAULT_BITS_PER_DIM;
            return new Quantization(derivedBits, rescoreVector != null ? rescoreVector : defaultRescoreVector(derivedBits));
        }

        /**
         * The rescore oversampling a field gets when none is configured, which depends on how coarsely it is quantized.
         * There is no oversampling above 2 bits.
         */
        @Nullable
        private static RescoreVector defaultRescoreVector(int bits) {
            return switch (bits) {
                case 1 -> new RescoreVector(DEFAULT_OVERSAMPLE);
                case 2 -> new RescoreVector(1.5f);
                case 3, 4, 7, 8 -> null;
                default -> throw new IllegalArgumentException("unsupported bits [" + bits + "]");
            };
        }

        /**
         * Returns how the ASH codec picks the configuration for each field: from the configured bits, or with bits
         * derived from the vector dimension when none are configured. The projected dimensions always follow from the
         * vector dimension.
         */
        public AshConfigResolver ashConfigResolver() {
            assert usesAshFormat();
            return AshConfigResolver.dimsDerived(bits);
        }

        public QuantizationType getQuantizationType() {
            return quantizationType;
        }

        @Override
        public String toString() {
            return "{type="
                + type
                + ", cluster_size="
                + clusterSize
                + ", flat_index_threshold="
                + flatIndexThreshold
                + ", default_visit_percentage="
                + defaultVisitPercentage
                + ", on_disk_rescore="
                + onDiskRescore
                + ", rescore_vector="
                + (rescoreVector == null ? "none" : rescoreVector)
                + ", precondition="
                + doPrecondition
                + ", bits="
                + bits
                + ", auto_calibrate="
                + autoCalibrate
                + ", on_disk_merge="
                + onDiskMerge
                + "}";
        }
    }

    public record RescoreVector(float oversample) implements ToXContentObject {
        static final String NAME = "rescore_vector";
        static final String OVERSAMPLE = "oversample";

        static RescoreVector fromIndexOptions(Map<String, ?> indexOptionsMap, IndexVersion indexVersion) {
            Object rescoreVectorNode = indexOptionsMap.remove(NAME);
            if (rescoreVectorNode == null) {
                return null;
            }
            Map<String, Object> mappedNode = XContentMapValues.nodeMapValue(rescoreVectorNode, NAME);
            Object oversampleNode = mappedNode.get(OVERSAMPLE);
            if (oversampleNode == null) {
                throw new IllegalArgumentException("Invalid rescore_vector value. Missing required field " + OVERSAMPLE);
            }
            float oversampleValue = (float) XContentMapValues.nodeDoubleValue(oversampleNode);
            if (oversampleValue == 0 && allowsZeroRescore(indexVersion) == false) {
                throw new IllegalArgumentException("oversample must be greater than 1");
            }
            if (oversampleValue < 1 && oversampleValue != 0) {
                throw new IllegalArgumentException("oversample must be greater than 1 or exactly 0");
            } else if (oversampleValue > 10) {
                throw new IllegalArgumentException("oversample must be less than or equal to 10");
            }
            return new RescoreVector(oversampleValue);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            builder.field(OVERSAMPLE, oversample);
            builder.endObject();
            return builder;
        }
    }

    public static final TypeParser PARSER = new TypeParser(
        (n, c) -> new Builder(
            n,
            c.getIndexSettings().getIndexVersionCreated(),
            c.getIndexSettings().getMode(),
            INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.get(c.getIndexSettings().getSettings()),
            IndexSettings.DENSE_VECTOR_EXPERIMENTAL_FEATURES_SETTING.get(c.getIndexSettings().getSettings()),
            c.getVectorsFormatProviders(),
            c.getIndexSettings().isIndexDisabledByDefault()
        ),
        notInMultiFields(CONTENT_TYPE)
    );

    public static final class DenseVectorFieldType extends SimpleMappedFieldType {
        private final Element element;
        private final Integer dims;
        private final boolean indexed;
        private final VectorSimilarity similarity;
        private final IndexVersion indexVersionCreated;
        private final DenseVectorIndexOptions indexOptions;
        private final boolean isSyntheticSource;

        public DenseVectorFieldType(
            String name,
            IndexVersion indexVersionCreated,
            ElementType elementType,
            Integer dims,
            boolean indexed,
            VectorSimilarity similarity,
            DenseVectorIndexOptions indexOptions,
            Map<String, String> meta,
            boolean isSyntheticSource
        ) {
            super(name, indexed ? IndexType.vectors() : IndexType.docValuesOnly(), false, meta);
            this.element = Element.getElement(elementType);
            this.dims = dims;
            this.indexed = indexed;
            this.similarity = similarity;
            this.indexVersionCreated = indexVersionCreated;
            this.indexOptions = indexOptions;
            this.isSyntheticSource = isSyntheticSource;
        }

        public VectorSimilarity similarity() {
            return similarity;
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            VectorFormat vectorFormat = format == null ? VectorFormat.ARRAY : parseFormat(format);
            if (dims == null) {
                // No values indexed
                return ValueFetcher.EMPTY;
            }

            // Always read from _source, even when it does not hold the vector (synthetic source, or
            // index.mapping.exclude_source_vectors). Doc values cannot serve fields under a nested object, since
            // NestedValueFetcher delegates with the root doc id rather than the nested document holding the vector. They would
            // save nothing either: ShardGetService#maybeExcludeVectorFields keeps a vector requested through the fields API in
            // the loaded _source, so it is patched back in regardless and doc values would only be read a second time.
            return new DenseVectorSourceValueFetcher(name(), context, element.elementType(), dims, vectorFormat);
        }

        @Override
        public DocValueFormat docValueFormat(String format, ZoneId timeZone) {
            if (format == null) {
                return DocValueFormat.DENSE_VECTOR;
            }
            return switch (parseFormat(format)) {
                case ARRAY -> DocValueFormat.DENSE_VECTOR;
                case BINARY -> DocValueFormat.BINARY;
            };
        }

        private VectorFormat parseFormat(String format) {
            return VectorFormat.fromString(format)
                .orElseThrow(
                    () -> new IllegalArgumentException(
                        "Field ["
                            + name()
                            + "] of type ["
                            + typeName()
                            + "] doesn't support format ["
                            + format
                            + "]. Supported formats are "
                            + Arrays.toString(VectorFormat.values())
                            + "."
                    )
                );
        }

        @Override
        public boolean isSearchable() {
            return indexed;
        }

        @Override
        public boolean isAggregatable() {
            return false;
        }

        @Override
        public boolean isVectorEmbedding() {
            return true;
        }

        @Override
        public FieldAndFormat embeddingsFieldAndFormat(@Nullable VectorType vectorType) {
            if (vectorType != null && vectorType != VectorType.DENSE_VECTOR) {
                throw unsupportedEmbeddings(vectorType);
            }
            return new FieldAndFormat(name(), null);
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            return element.fielddataBuilder(this, fieldDataContext);
        }

        @Override
        public Query existsQuery(SearchExecutionContext context) {
            return new FieldExistsQuery(name());
        }

        @Override
        public Query termQuery(Object value, SearchExecutionContext context) {
            throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] doesn't support term queries");
        }

        public VectorData resolveQueryVector(VectorData queryVector) {
            if (queryVector == null || queryVector.isStringVector() == false) {
                return queryVector;
            }
            return VectorData.decodeQueryVector(queryVector.stringVector(), element.elementType(), dims);
        }

        /**
         * Builds an exact (brute-force) kNN query, that requires an index to exist. Whether it scores against the
         * quantized or the full-precision vectors follows whether rescoring is needed: rescoring means the approximate
         * path produces full-precision scores, so this query uses full-precision vectors too; otherwise both stay
         * quantized. That keeps callers such as {@code inner_hits} in the same score domain as the query phase.
         *
         * @param oversample the query-time {@code rescore_vector.oversample} override, or {@code null} to use whatever
         *                   the field's index options specify
         */
        public Query createIndexedExactKnnQuery(VectorData queryVector, Float vectorSimilarity, @Nullable Float oversample) {
            if (indexed == false) {
                throw new IllegalArgumentException(
                    "to perform knn search on field [" + name() + "], its mapping must have [index] set to [true]"
                );
            }
            return createExactKnnQuery(queryVector, vectorSimilarity, null, needsRescore(effectiveOversample(oversample)) == false);
        }

        /**
         * Resolves the oversample the approximate path would apply: the query-time override when given, otherwise the
         * value configured on the field's index options. Mirrors the resolution in {@link #createKnnFloatQuery}.
         */
        private Float effectiveOversample(@Nullable Float queryOversample) {
            if (queryOversample != null) {
                return queryOversample;
            }
            RescoreVector rescoreVector = mappingRescoreVector();
            return rescoreVector != null ? rescoreVector.oversample : null;
        }

        /**
         * The rescore oversampling the index options ask for, including any default that depends on the vector dimension.
         */
        @Nullable
        private RescoreVector mappingRescoreVector() {
            return switch (indexOptions) {
                case BBQIVFIndexOptions bbqIndexOptions -> bbqIndexOptions.resolve(dims).rescoreVector();
                case QuantizedIndexOptions quantizedIndexOptions -> quantizedIndexOptions.rescoreVector;
                // index options that are not quantized have nothing to rescore
                case null, default -> null;
            };
        }

        /**
         * Builds an exact (brute-force) kNN query, supporting non-indexed (index:false) fields.
         *
         * @param queryVector the query vector
         * @param vectorSimilarityThreshold optional minimum similarity threshold; results scoring below this
         *                                  in the user-domain are filtered out
         * @param similarityOverride optional override of the scoring metric; if {@code null}, the field's
         *                           configured similarity is used
         * @param useQuantized indicates if quantized vectors should be used for scoring. Cannot be true when {@code similarityOverride} is
         *                     provided
         */
        public Query createExactKnnQuery(
            VectorData queryVector,
            Float vectorSimilarityThreshold,
            VectorSimilarity similarityOverride,
            boolean useQuantized
        ) {
            if (dims == null) {
                return new MatchNoDocsQuery("No data has been indexed for field [" + name() + "]");
            }
            boolean isSimilarityOverridden = similarityOverride != null;
            if (isSimilarityOverridden && element.elementType() == ElementType.BIT && similarityOverride != VectorSimilarity.L2_NORM) {
                throw new IllegalArgumentException("[" + VectorSimilarity.L2_NORM + "] is the only supported similarity for bit vectors");
            }
            if (useQuantized && isSimilarityOverridden) {
                throw new IllegalArgumentException("[similarity_function] cannot be used when [quantized] is true");
            }
            VectorSimilarity effectiveSimilarity = effectiveSimilarity(similarityOverride);
            VectorData resolvedQueryVector = resolveQueryVector(queryVector);
            Query knnQuery = indexed == false
                ? element.createDocValuesExactKnnQuery(resolvedQueryVector, dims, effectiveSimilarity, name(), indexVersionCreated)
                : createIndexedExactKnnQuery(resolvedQueryVector, effectiveSimilarity, isSimilarityOverridden, useQuantized);
            if (vectorSimilarityThreshold != null) {
                knnQuery = new VectorSimilarityQuery(
                    knnQuery,
                    vectorSimilarityThreshold,
                    effectiveSimilarity.score(vectorSimilarityThreshold, element.elementType(), dims)
                );
            }
            return knnQuery;
        }

        private VectorSimilarity effectiveSimilarity(@Nullable VectorSimilarity similarityOverride) {
            if (similarityOverride != null) return similarityOverride;
            if (similarity != null) return similarity;
            return element.elementType().defaultSimilarity();
        }

        private Query createIndexedExactKnnQuery(
            VectorData resolvedQueryVector,
            VectorSimilarity effectiveSimilarity,
            boolean isSimilarityOverridden,
            boolean useQuantized
        ) {
            assert !(useQuantized && isSimilarityOverridden) : "Use quantized cannot be combined with overridden similarity function";
            // if useQuantized is true, function parameter is ignored.
            final VectorSimilarityFunction function = isSimilarityOverridden
                ? effectiveSimilarity.defaultVectorSimilarityFunction()
                : effectiveSimilarity.vectorSimilarityFunction(indexVersionCreated, element.elementType());
            return element.resolveAndValidate(resolvedQueryVector, dims, effectiveSimilarity, isSimilarityOverridden, isNormalized())
                .createExactKnnQuery(name(), function, useQuantized);
        }

        public boolean isNormalized() {
            return indexVersionCreated.onOrAfter(NORMALIZE_COSINE) && VectorSimilarity.COSINE.equals(similarity);
        }

        private static float[] normalizeQueryVector(float[] queryVector, float squaredMagnitude) {
            float length = (float) Math.sqrt(squaredMagnitude);
            float[] normalized = Arrays.copyOf(queryVector, queryVector.length);
            for (int i = 0; i < normalized.length; i++) {
                normalized[i] /= length;
            }
            return normalized;
        }

        public Query createKnnQuery(
            VectorData queryVector,
            int k,
            int numCands,
            Float visitPercentage,
            Float oversample,
            Query filter,
            Float similarityThreshold,
            BitSetProducer parentFilter,
            FilterHeuristic heuristic,
            boolean hnswEarlyTermination
        ) {
            return createKnnQuery(
                queryVector,
                k,
                numCands,
                visitPercentage,
                oversample,
                filter,
                similarityThreshold,
                parentFilter,
                heuristic,
                hnswEarlyTermination,
                PostFilterKnnQuery.DEFAULT_POST_FILTERING_THRESHOLD,
                null
            );
        }

        /**
         * Creates the approximate nearest neighbour query for this field. On a slice-enabled index the query only visits the
         * slices the request reads: through the vector format when it partitions the vectors by slice, through {@code filter}
         * otherwise. It fails when the request selects no slice.
         *
         * @param postFilterSelectivityThreshold the filter selectivity at or above which the filter is applied after the vector
         *                                       search rather than during it, read per request because the setting is dynamic
         * @param context the search execution context of the request, or {@code null} when the query is built outside a request
         */
        public Query createKnnQuery(
            VectorData queryVector,
            int k,
            int numCands,
            Float visitPercentage,
            Float oversample,
            Query filter,
            Float similarityThreshold,
            BitSetProducer parentFilter,
            FilterHeuristic heuristic,
            boolean hnswEarlyTermination,
            float postFilterSelectivityThreshold,
            @Nullable SearchExecutionContext context
        ) {
            if (indexType.hasVectors() == false) {
                throw new IllegalArgumentException(
                    "to perform knn search on field [" + name() + "], its mapping must have [index] set to [true]"
                );
            }
            if (dims == null) {
                return new MatchNoDocsQuery("No data has been indexed for field [" + name() + "]");
            }
            VectorData resolvedQueryVector = resolveQueryVector(queryVector);
            KnnSearchStrategy knnSearchStrategy = heuristic.getKnnSearchStrategy();
            hnswEarlyTermination &= canApplyPatienceQuery();
            // No similarity_function override exists on this path, so isOverridden is always false — matching
            // today's unconditional "normalize when isNormalized() && !isUnitVector" behavior below.
            ResolvedVector resolved = element.resolveAndValidate(resolvedQueryVector, dims, similarity, false, isNormalized());
            BytesRef[] sliceIds = null;
            if (context != null && context.getIndexSettings().isSliceEnabled()) {
                final SliceSelection slices = context.sliceSelection();
                if (slices.isRestricted() == false) {
                    throw new SearchSliceMissingException("knn search on field [" + name() + "]");
                }
                // Only the ES970 (and newer) DiskBBQ formats lay vectors out per slice. Older indices keep their
                // ES950/ES940 format, so they restrict to the slice with a filter like every other index type.
                if (indexOptions instanceof BBQIVFIndexOptions
                    && indexVersionCreated.onOrAfter(IndexVersions.DISK_BBQ_ES970_FORMAT)
                    && resolved instanceof ResolvedVector.Bits == false) {
                    sliceIds = toSliceIds(slices);
                } else {
                    filter = filterBySlice(filter, context.sliceFilter());
                }
            }
            return switch (resolved) {
                case ResolvedVector.Floats(float[] vector, boolean denormalize) -> createKnnFloatQuery(
                    vector,
                    k,
                    numCands,
                    visitPercentage,
                    oversample,
                    filter,
                    similarityThreshold,
                    parentFilter,
                    knnSearchStrategy,
                    hnswEarlyTermination,
                    sliceIds,
                    postFilterSelectivityThreshold
                );
                case ResolvedVector.Bits(byte[] vector) -> createKnnBitQuery(
                    vector,
                    k,
                    numCands,
                    filter,
                    similarityThreshold,
                    parentFilter,
                    knnSearchStrategy,
                    hnswEarlyTermination,
                    postFilterSelectivityThreshold
                );
                case ResolvedVector.Bytes(byte[] vector) -> createKnnByteQuery(
                    vector,
                    k,
                    numCands,
                    visitPercentage,
                    oversample,
                    filter,
                    similarityThreshold,
                    parentFilter,
                    knnSearchStrategy,
                    hnswEarlyTermination,
                    sliceIds,
                    postFilterSelectivityThreshold
                );
            };
        }

        private static boolean canPostFilter(Query filter, float postFilterSelectivityThreshold) {
            return filter != null && postFilterSelectivityThreshold < 1.0f;
        }

        private boolean needsRescore(Float rescoreOversample) {
            return rescoreOversample != null && rescoreOversample > 0 && isQuantized();
        }

        private boolean isQuantized() {
            return indexOptions != null && indexOptions.type != null && indexOptions.type.isQuantized();
        }

        private boolean canApplyPatienceQuery() {
            return indexOptions instanceof HnswIndexOptions
                || indexOptions instanceof Int8HnswIndexOptions
                || indexOptions instanceof Int4HnswIndexOptions
                || indexOptions instanceof BBQHnswIndexOptions;
        }

        private Query createKnnBitQuery(
            byte[] queryVector,
            int k,
            int numCands,
            Query filter,
            Float similarityThreshold,
            BitSetProducer parentFilter,
            KnnSearchStrategy searchStrategy,
            boolean hnswEarlyTermination,
            float postFilterSelectivityThreshold
        ) {
            Query cachedFilter = filter == null ? null : new CachingEnableFilterQuery(filter);
            Query knnQuery;
            if (indexOptions != null && indexOptions.isFlat()) {
                // Bit vectors have no VectorSimilarityFunction; the codec scorer always computes Hamming distance.
                Query exactKnnQuery = DenseVectorQuery.Bytes.codecScored(queryVector, name()).filteredBy(filter);
                knnQuery = parentFilter != null ? new DiversifyingParentBlockQuery(parentFilter, exactKnnQuery) : exactKnnQuery;
            } else {
                knnQuery = parentFilter != null
                    ? new ESDiversifyingChildrenByteKnnVectorQuery(
                        name(),
                        queryVector,
                        cachedFilter,
                        k,
                        numCands,
                        parentFilter,
                        searchStrategy,
                        hnswEarlyTermination
                    )
                    : new ESKnnByteVectorQuery(name(), queryVector, k, numCands, cachedFilter, searchStrategy, hnswEarlyTermination);
            }
            if (canPostFilter(filter, postFilterSelectivityThreshold) && knnQuery instanceof PostFilterableKnnQuery pfknnQuery) {
                knnQuery = new PostFilterKnnQuery(pfknnQuery, filter, k, name(), parentFilter, postFilterSelectivityThreshold);
            }
            if (similarityThreshold != null) {
                knnQuery = new VectorSimilarityQuery(
                    knnQuery,
                    similarityThreshold,
                    similarity.score(similarityThreshold, element.elementType(), dims)
                );
            }
            return knnQuery;
        }

        private Query createKnnByteQuery(
            byte[] queryVector,
            int k,
            int numCands,
            Float visitPercentage,
            Float queryOversample,
            Query filter,
            Float similarityThreshold,
            BitSetProducer parentFilter,
            KnnSearchStrategy searchStrategy,
            boolean hnswEarlyTermination,
            @Nullable BytesRef[] sliceIds,
            float postFilterSelectivityThreshold
        ) {
            int adjustedKForRescoring = k;
            int adjustedNumCandsForRescoring = numCands;
            // By default utilize the quantized oversample if configured
            // allow the user provided at query time overwrite
            Float oversample = effectiveOversample(queryOversample);
            boolean rescore = needsRescore(oversample);
            if (rescore) {
                adjustedKForRescoring = Math.min((int) Math.ceil(k * oversample), OVERSAMPLE_LIMIT);
                adjustedNumCandsForRescoring = Math.max(adjustedKForRescoring, numCands);
            }
            // Pre-filter consumers eagerly materialize the filter into a bitset, so we
            // force the cache wrapper. PostFilterKnnQuery gets the raw filter because it evaluates the
            // filter against a small candidate set per query and would otherwise pay an unnecessary cache build.
            Query cachedFilter = filter == null ? null : new CachingEnableFilterQuery(filter);
            Query knnQuery;
            if (indexOptions != null && indexOptions.isFlat()) {
                Query exactKnnQuery = DenseVectorQuery.Bytes.codecScored(queryVector, name()).filteredBy(filter);
                knnQuery = parentFilter != null ? new DiversifyingParentBlockQuery(parentFilter, exactKnnQuery) : exactKnnQuery;
            } else if (indexOptions instanceof BBQIVFIndexOptions bbqIndexOptions) {
                float defaultVisitRatio = (float) (bbqIndexOptions.defaultVisitPercentage / 100d);
                float visitRatio = visitPercentage == null ? defaultVisitRatio : (float) (visitPercentage / 100d);
                if (bbqIndexOptions.autoCalibrate()) {
                    // Rescoring happens inside the IVF query itself (AbstractIVFKnnVectorQuery#rewrite ->
                    // #getAutoRescoreQuery), or, when post-filtering, after the filter via #finalizeTopK.
                    rescore = false;
                }
                BBQIVFIndexOptions.Quantization quantization = bbqIndexOptions.resolve(dims);
                float mappingOversample = quantization.rescoreVector() != null
                    ? quantization.rescoreVector().oversample
                    : DEFAULT_OVERSAMPLE;
                var ivfQueryConfigResolver = IvfQueryConfigResolver.from(
                    bbqIndexOptions.autoCalibrate(),
                    bbqIndexOptions.doPrecondition,
                    quantization.bits(),
                    mappingOversample,
                    queryOversample
                );
                if (sliceIds != null) {
                    knnQuery = parentFilter != null
                        ? new DiversifyingChildrenIVFKnnByteSlicedVectorQuery(
                            name(),
                            queryVector,
                            k,
                            numCands,
                            cachedFilter,
                            parentFilter,
                            visitRatio,
                            ivfQueryConfigResolver,
                            SliceIndexing.SLICE_KEY_FIELD_NAME,
                            sliceIds
                        )
                        : new IVFKnnByteSlicedVectorQuery(
                            name(),
                            queryVector,
                            k,
                            numCands,
                            cachedFilter,
                            visitRatio,
                            ivfQueryConfigResolver,
                            SliceIndexing.SLICE_KEY_FIELD_NAME,
                            sliceIds
                        );
                } else {
                    knnQuery = parentFilter != null
                        ? new DiversifyingChildrenIVFKnnByteVectorQuery(
                            name(),
                            queryVector,
                            k,
                            numCands,
                            cachedFilter,
                            parentFilter,
                            visitRatio,
                            ivfQueryConfigResolver
                        )
                        : new IVFKnnByteVectorQuery(name(), queryVector, k, numCands, cachedFilter, visitRatio, ivfQueryConfigResolver);
                }
            } else {
                knnQuery = parentFilter != null
                    ? new ESDiversifyingChildrenByteKnnVectorQuery(
                        name(),
                        queryVector,
                        cachedFilter,
                        adjustedKForRescoring,
                        adjustedNumCandsForRescoring,
                        parentFilter,
                        searchStrategy,
                        hnswEarlyTermination
                    )
                    : new ESKnnByteVectorQuery(
                        name(),
                        queryVector,
                        adjustedKForRescoring,
                        adjustedNumCandsForRescoring,
                        cachedFilter,
                        searchStrategy,
                        hnswEarlyTermination
                    );
            }
            if (canPostFilter(filter, postFilterSelectivityThreshold) && knnQuery instanceof PostFilterableKnnQuery pfknnQuery) {
                knnQuery = new PostFilterKnnQuery(pfknnQuery, filter, k, name(), parentFilter, postFilterSelectivityThreshold);
            }
            if (rescore) {
                knnQuery = RescoreKnnVectorQuery.fromInnerQuery(name(), queryVector, k, adjustedKForRescoring, knnQuery);
            }
            if (similarityThreshold != null) {
                knnQuery = new VectorSimilarityQuery(
                    knnQuery,
                    similarityThreshold,
                    similarity.score(similarityThreshold, element.elementType(), dims)
                );
            }
            return knnQuery;
        }

        private Query createKnnFloatQuery(
            float[] queryVector,
            int k,
            int numCands,
            Float visitPercentage,
            Float queryOversample,
            Query filter,
            Float similarityThreshold,
            BitSetProducer parentFilter,
            KnnSearchStrategy knnSearchStrategy,
            boolean hnswEarlyTermination,
            @Nullable BytesRef[] sliceIds,
            float postFilterSelectivityThreshold
        ) {
            int adjustedKForRescoring = k;
            int adjustedNumCandsForRescoring = numCands;
            // By default utilize the quantized oversample is configured
            // allow the user provided at query time overwrite
            Float oversample = effectiveOversample(queryOversample);
            boolean rescore = needsRescore(oversample);
            if (rescore) {
                // Will get k * oversample for rescoring, and get the top k
                adjustedKForRescoring = Math.min((int) Math.ceil(k * oversample), OVERSAMPLE_LIMIT);
                adjustedNumCandsForRescoring = Math.max(adjustedKForRescoring, numCands);
            }
            Query cachedFilter = filter == null ? null : new CachingEnableFilterQuery(filter);
            Query knnQuery;
            if (indexOptions != null && indexOptions.isFlat()) {
                Query exactKnnQuery = DenseVectorQuery.Floats.codecScored(queryVector, name()).filteredBy(filter);
                knnQuery = parentFilter != null ? new DiversifyingParentBlockQuery(parentFilter, exactKnnQuery) : exactKnnQuery;
            } else if (indexOptions instanceof BBQIVFIndexOptions bbqIndexOptions) {
                float defaultVisitRatio = (float) (bbqIndexOptions.defaultVisitPercentage / 100d);
                float visitRatio = visitPercentage == null ? defaultVisitRatio : (float) (visitPercentage / 100d);
                if (bbqIndexOptions.autoCalibrate()) {
                    // Rescoring happens inside the IVF query itself (AbstractIVFKnnVectorQuery#rewrite ->
                    // #getAutoRescoreQuery), or, when post-filtering, after the filter via #finalizeTopK.
                    rescore = false;
                }
                BBQIVFIndexOptions.Quantization quantization = bbqIndexOptions.resolve(dims);
                float mappingOversample = quantization.rescoreVector() != null
                    ? quantization.rescoreVector().oversample
                    : DEFAULT_OVERSAMPLE;
                var ivfQueryConfigResolver = IvfQueryConfigResolver.from(
                    bbqIndexOptions.autoCalibrate(),
                    bbqIndexOptions.doPrecondition,
                    quantization.bits(),
                    mappingOversample,
                    queryOversample
                );
                if (sliceIds != null) {
                    knnQuery = parentFilter != null
                        ? new DiversifyingChildrenIVFKnnFloatSlicedVectorQuery(
                            name(),
                            queryVector,
                            k,
                            numCands,
                            cachedFilter,
                            parentFilter,
                            visitRatio,
                            ivfQueryConfigResolver,
                            SliceIndexing.SLICE_KEY_FIELD_NAME,
                            sliceIds
                        )
                        : new IVFKnnFloatSlicedVectorQuery(
                            name(),
                            queryVector,
                            k,
                            numCands,
                            cachedFilter,
                            visitRatio,
                            ivfQueryConfigResolver,
                            SliceIndexing.SLICE_KEY_FIELD_NAME,
                            sliceIds
                        );
                } else {
                    knnQuery = parentFilter != null
                        ? new DiversifyingChildrenIVFKnnFloatVectorQuery(
                            name(),
                            queryVector,
                            k,
                            numCands,
                            cachedFilter,
                            parentFilter,
                            visitRatio,
                            ivfQueryConfigResolver
                        )
                        : new IVFKnnFloatVectorQuery(name(), queryVector, k, numCands, cachedFilter, visitRatio, ivfQueryConfigResolver);
                }
            } else {
                knnQuery = parentFilter != null
                    ? new ESDiversifyingChildrenFloatKnnVectorQuery(
                        name(),
                        queryVector,
                        cachedFilter,
                        adjustedKForRescoring,
                        adjustedNumCandsForRescoring,
                        parentFilter,
                        knnSearchStrategy,
                        hnswEarlyTermination
                    )
                    : new ESKnnFloatVectorQuery(
                        name(),
                        queryVector,
                        adjustedKForRescoring,
                        adjustedNumCandsForRescoring,
                        cachedFilter,
                        knnSearchStrategy,
                        hnswEarlyTermination
                    );
            }
            if (canPostFilter(filter, postFilterSelectivityThreshold) && knnQuery instanceof PostFilterableKnnQuery pfknnQuery) {
                knnQuery = new PostFilterKnnQuery(pfknnQuery, filter, k, name(), parentFilter, postFilterSelectivityThreshold);
            }
            if (rescore) {
                knnQuery = RescoreKnnVectorQuery.fromInnerQuery(name(), queryVector, k, adjustedKForRescoring, knnQuery);
            }
            if (similarityThreshold != null) {
                knnQuery = new VectorSimilarityQuery(
                    knnQuery,
                    similarityThreshold,
                    similarity.score(similarityThreshold, element.elementType(), dims)
                );
            }
            return knnQuery;
        }

        /**
         * The slices a slice-partitioned vector format searches.
         */
        private static BytesRef[] toSliceIds(SliceSelection slices) {
            return slices.names().stream().map(BytesRef::new).toArray(BytesRef[]::new);
        }

        /**
         * Adds the slice filter to the filter of a query whose vector format does not partition the vectors by slice.
         */
        private static Query filterBySlice(@Nullable Query filter, Query sliceFilter) {
            if (filter == null) {
                return sliceFilter;
            }
            return new BooleanQuery.Builder().add(filter, BooleanClause.Occur.FILTER).add(sliceFilter, BooleanClause.Occur.FILTER).build();
        }

        public VectorSimilarity getSimilarity() {
            return similarity;
        }

        public int getVectorDimensions() {
            return dims;
        }

        public ElementType getElementType() {
            return element.elementType();
        }

        public DenseVectorIndexOptions getIndexOptions() {
            return indexOptions;
        }

        @Override
        public BlockLoader blockLoader(MappedFieldType.BlockLoaderContext blContext) {
            if (dims == null) {
                // No data has been indexed yet
                return ConstantNull.INSTANCE;
            }

            BlockLoaderFunctionConfig cfg = blContext.blockLoaderFunctionConfig();
            if (indexed) {
                if (cfg == null) {
                    return new DenseVectorBlockLoader<>(
                        name(),
                        dims,
                        this,
                        new DenseVectorBlockLoaderProcessor.DenseVectorLoaderProcessor()
                    );
                }
                return switch (cfg.function()) {
                    case V_COSINE, V_DOT_PRODUCT, V_HAMMING, V_L1NORM, V_L2NORM -> {
                        VectorSimilarityFunctionConfig similarityConfig = (VectorSimilarityFunctionConfig) cfg;
                        yield new DenseVectorBlockLoader<>(
                            name(),
                            dims,
                            this,
                            new DenseVectorBlockLoaderProcessor.DenseVectorSimilarityProcessor(similarityConfig)
                        );
                    }
                    default -> throw new UnsupportedOperationException("Unknown block loader function config: " + cfg.function());
                };
            }

            if (cfg != null) {
                throw new IllegalArgumentException(
                    "Field ["
                        + name()
                        + "] of type ["
                        + typeName()
                        + "] doesn't support block loader functions when [index] is set to [false]"
                );
            }

            if (hasDocValues() && (blContext.fieldExtractPreference() != FieldExtractPreference.STORED || isSyntheticSource)) {
                return new DenseVectorFromBinaryBlockLoader(name(), dims, indexVersionCreated, element.elementType());
            }
            return new BlockSourceReader.DenseVectorBlockLoader(
                new DenseVectorSourceValueFetcher(
                    name(),
                    blContext.sourcePaths(name()),
                    blContext.indexSettings().getIgnoredSourceFormat(),
                    element.elementType(),
                    dims,
                    VectorFormat.ARRAY
                ),
                BlockSourceReader.lookupMatchingAll(),
                element.elementType().vectorLength(dims)
            );
        }

        @Override
        public boolean supportsBlockLoaderConfig(BlockLoaderFunctionConfig config, FieldExtractPreference preference) {
            boolean similarity = switch (config.function()) {
                case V_COSINE, V_DOT_PRODUCT, V_HAMMING, V_L1NORM, V_L2NORM -> fitsElementType((VectorSimilarityFunctionConfig) config);
                default -> false;
            };
            // With no data indexed yet, blockLoader returns all nulls. That is right for a similarity,
            // but not for other functions such as IS_NOT_NULL, which must be false.
            return similarity && (dims == null || indexed);
        }

        /** The float fields compare any query vector, the byte fields only one of bytes. */
        private boolean fitsElementType(VectorSimilarityFunctionConfig config) {
            return switch (element.elementType()) {
                case FLOAT, BFLOAT16 -> true;
                case BYTE, BIT -> config.hasVectorAsBytes();
            };
        }

    }

    private final DenseVectorIndexOptions indexOptions;
    private final IndexVersion indexCreatedVersion;
    private final boolean excludeSourceVectorsSetting;
    private final boolean excludeSourceVectors;
    private final boolean experimentalFeaturesEnabled;
    private final List<VectorsFormatProvider> extraVectorsFormatProviders;
    private final boolean indexDisabledByDefault;

    private DenseVectorFieldMapper(
        String simpleName,
        MappedFieldType mappedFieldType,
        BuilderParams params,
        DenseVectorIndexOptions indexOptions,
        IndexVersion indexCreatedVersion,
        boolean excludeSourceVectorsSetting,
        boolean excludeSourceVectors,
        boolean experimentalFeaturesEnabled,
        List<VectorsFormatProvider> vectorsFormatProviders,
        boolean indexDisabledByDefault
    ) {
        super(simpleName, mappedFieldType, params);
        this.indexOptions = indexOptions;
        this.indexCreatedVersion = indexCreatedVersion;
        this.excludeSourceVectorsSetting = excludeSourceVectorsSetting;
        this.excludeSourceVectors = excludeSourceVectors;
        this.experimentalFeaturesEnabled = experimentalFeaturesEnabled;
        this.extraVectorsFormatProviders = vectorsFormatProviders;
        this.indexDisabledByDefault = indexDisabledByDefault;
    }

    @Override
    public DenseVectorFieldType fieldType() {
        return (DenseVectorFieldType) super.fieldType();
    }

    @Override
    public boolean parsesArrayValue() {
        return true;
    }

    @Override
    public ParseResult parse(DocumentParserContext context) throws IOException {
        if (context.doc().getByKey(fieldType().name()) != null) {
            throw new IllegalArgumentException(
                "Field ["
                    + fullPath()
                    + "] of type ["
                    + typeName()
                    + "] doesn't support indexing multiple values for the same field in the same document"
            );
        }
        if (Token.VALUE_NULL == context.parser().currentToken()) {
            return ParseResult.INDEXED;
        }
        if (fieldType().dims == null) {
            // The byte length of an encoded vector doesn't determine its dimensions, e.g. float vectors accept both float32 and
            // bfloat16 encodings, so only arrays of numbers can be used to infer them.
            if (Token.VALUE_STRING == context.parser().currentToken()
                && indexCreatedVersion.onOrAfter(IndexVersions.DENSE_VECTOR_ENCODED_VECTOR_REQUIRES_DIMS)) {
                throw new IllegalArgumentException(
                    "Field ["
                        + fullPath()
                        + "] of type ["
                        + typeName()
                        + "] has no [dims] and cannot infer them from an encoded vector; set [dims] in the mapping or index the first "
                        + "vector as an array of numbers"
                );
            }
            int dims = fieldType().element.parseDimensionCount(context);
            context.updateMapping(fullPath(), builder -> ((Builder) builder).dimensionsFromDocument(dims));
            return ParseResult.INDEXED;
        }
        if (fieldType().indexed) {
            parseKnnVectorAndIndex(context);
        } else {
            parseBinaryDocValuesVectorAndIndex(context);
        }
        return ParseResult.INDEXED;
    }

    private void parseKnnVectorAndIndex(DocumentParserContext context) throws IOException {
        fieldType().element.parseKnnVectorAndIndex(context, this);
    }

    private void parseBinaryDocValuesVectorAndIndex(DocumentParserContext context) throws IOException {
        // encode array of floats as array of integers and store into buf
        // this code is here and not in the VectorEncoderDecoder so not to create extra arrays
        int dims = fieldType().dims;
        Element element = fieldType().element;
        int numBytes = indexCreatedVersion.onOrAfter(MAGNITUDE_STORED_INDEX_VERSION)
            ? element.getNumBytes(dims) + MAGNITUDE_BYTES
            : element.getNumBytes(dims);

        ByteBuffer byteBuffer = element.createByteBuffer(indexCreatedVersion, numBytes);
        VectorData vectorData = element.parseKnnVector(context, dims, (i, b) -> {
            if (b) {
                checkDimensionMatches(i, context);
            } else {
                checkDimensionExceeded(i, context);
            }
        }, fieldType().similarity);
        vectorData.addToBuffer(element, byteBuffer);
        if (indexCreatedVersion.onOrAfter(MAGNITUDE_STORED_INDEX_VERSION)) {
            // encode vector magnitude at the end
            double dotProduct = element.computeSquaredMagnitude(vectorData);
            float vectorMagnitude = (float) Math.sqrt(dotProduct);
            byteBuffer.putFloat(vectorMagnitude);
        }
        Field field = new BinaryDocValuesField(fieldType().name(), new BytesRef(byteBuffer.array()));
        context.doc().addWithKey(fieldType().name(), field);
    }

    private void checkDimensionExceeded(int index, DocumentParserContext context) {
        if (index >= fieldType().dims) {
            throw new IllegalArgumentException(
                "The ["
                    + typeName()
                    + "] field ["
                    + fullPath()
                    + "] in doc ["
                    + context.documentDescription()
                    + "] has more dimensions "
                    + "than defined in the mapping ["
                    + fieldType().dims
                    + "]"
            );
        }
    }

    private void checkDimensionMatches(int index, DocumentParserContext context) {
        if (index != fieldType().dims) {
            throw new IllegalArgumentException(
                "The ["
                    + typeName()
                    + "] field ["
                    + fullPath()
                    + "] in doc ["
                    + context.documentDescription()
                    + "] has a different number of dimensions "
                    + "["
                    + index
                    + "] than defined in the mapping ["
                    + fieldType().dims
                    + "]"
            );
        }
    }

    /**
     * The columnar batch path supports indexed {@code float} and {@code bfloat16} vectors whose dimensions are known from the
     * mapping. Both element types index a {@link KnnFloatVectorField}: {@code bfloat16} differs only in how the codec stores the
     * values. Every other configuration keeps the row path: byte and bit vectors, unindexed vectors (stored as binary doc values),
     * and mappings still waiting for their dimensions.
     */
    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        final DenseVectorFieldType ft = fieldType();
        final ElementType elementType = ft.element.elementType();
        return ft.indexed && ft.dims != null && (elementType == ElementType.FLOAT || elementType == ElementType.BFLOAT16);
    }

    /**
     * The full paths of the {@code dense_vector} fields of {@code mapping} whose element values the row path parses as floats,
     * that is every {@code float} and {@code bfloat16} vector, except those whose source text the row path may keep. {@code mapping}
     * is the root of a mapping as {@link org.elasticsearch.cluster.metadata.MappingMetadata#sourceAsMap} returns it, and
     * {@code indexKeepMode} the index's {@link Mapper#SYNTHETIC_SOURCE_KEEP_INDEX_SETTING}.
     *
     * <p>The coordinating node encodes a batch without the parsed mappings, so it reads these from the raw mapping to parse the
     * elements of these vectors straight to float, as the row path does, instead of to double. An omitted {@code element_type}
     * defaults to {@code float}, or to {@code bfloat16} in {@code vectordb} index mode, which are both included.
     *
     * <p>With synthetic source, the row path copies the text of a vector to {@code _ignored_source} when an object around it has
     * {@code synthetic_source_keep: all}, and when it is in an array of objects that keep arrays, by their own
     * {@code synthetic_source_keep: arrays} or the index's. {@code synthetic_source_keep} on the vector itself is ignored, as these
     * paths are only read with {@link IndexSettings#INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING} on or in a strict columnar mode,
     * which rejects it; see {@link #sourceKeepMode()}. A batch with such a vector falls back to the row path, but from the
     * source rebuilt from the batch, where an element parsed to float would be written out widened to double, such as
     * {@code 0.012299999594688416} for {@code 0.0123}. So these vectors are left out, and their elements are parsed as doubles,
     * which keep their text. An object that keeps arrays leaves out its vectors whether or not a document holds it in an array.
     * Vectors in an object with {@code enabled: false}, or under a disabled root, are left out too: the row path keeps such an
     * object's source verbatim, with any source mode.
     */
    public static Set<String> floatElementPaths(Map<String, ?> mapping, Mapper.SourceKeepMode indexKeepMode) {
        final Set<String> paths = new HashSet<>();
        collectFloatElementPaths(mapping, "", indexKeepMode.toString(), paths);
        return paths;
    }

    /**
     * Whether the {@code _source} of an index with {@code indexSettings} may keep the client's text of its vectors, which the batch
     * path rewrites from the encoded values. The strict columnar index modes never do: their {@code _source} renders vectors from
     * the indexed floats. Other modes do when {@link IndexSettings#INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING} is off, unless their
     * source is synthetic, which this does not resolve and so counts as keeping the text.
     *
     * <p>The coordinating node parses the elements of the vectors of such an index as doubles, not straight to float through
     * {@link #floatElementPaths}, so that the {@code _source} the batch path rebuilds keeps the spelling it has always had: a
     * float widened to double would be written out with up to 17 significant digits, such as {@code 0.012299999594688416} for
     * {@code 0.0123}.
     */
    public static boolean sourceMayKeepVectorText(Settings indexSettings) {
        return IndexSettings.MODE.get(indexSettings).isStrictColumnar() == false
            && IndexSettings.INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING.get(indexSettings) == false;
    }

    private static void collectFloatElementPaths(Map<?, ?> objectMapping, String prefix, String indexKeepMode, Set<String> paths) {
        // An object with enabled: false, or a disabled root, keeps its source verbatim and parses none of its properties, so its
        // vectors are never indexed and their text is kept in _source, or in _ignored_source with synthetic source.
        if ("false".equals(String.valueOf(objectMapping.get("enabled")))) {
            return;
        }
        if (objectMapping.get("properties") instanceof Map<?, ?> properties) {
            for (Map.Entry<?, ?> entry : properties.entrySet()) {
                if (entry.getValue() instanceof Map<?, ?> fieldMapping) {
                    final String path = prefix + entry.getKey();
                    if (CONTENT_TYPE.equals(fieldMapping.get("type"))) {
                        final Object elementType = fieldMapping.get("element_type");
                        // synthetic_source_keep on the vector itself is ignored, so it never keeps the vector's text
                        if (elementType == null
                            || ElementType.FLOAT.toString().equals(elementType)
                            || ElementType.BFLOAT16.toString().equals(elementType)) {
                            paths.add(path);
                        }
                    } else {
                        final Object keepMode = fieldMapping.get(Mapper.SYNTHETIC_SOURCE_KEEP_PARAM);
                        final Object objectKeepMode = keepMode != null ? keepMode : indexKeepMode;
                        if (Mapper.SourceKeepMode.NONE.toString().equals(objectKeepMode)) {
                            collectFloatElementPaths(fieldMapping, path + ".", indexKeepMode, paths);
                        }
                    }
                }
            }
        }
    }

    /**
     * Columnar counterpart of {@link #parse} for the configurations {@link #doSupportsColumnarParse} accepts. Each document's
     * vector is read from the batch's ESCF source column, as an array of numbers or a base64-encoded string, and validated as the
     * row path validates it. A document the batch path cannot handle the same way, such as a vector of the wrong length or an
     * invalid value, throws, which makes the whole batch fall back to the row path; the row path then reports the same
     * per-document error it always has.
     *
     * <p>For a normalized {@code cosine} field, a vector that is not unit length is indexed normalized and its original length is
     * kept in the {@code ._magnitude} doc values field, as the row path does; that field is a sparse column holding a value for the
     * normalized documents only.
     */
    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        final DenseVectorFieldType ft = fieldType();
        final int dims = ft.dims;
        final Element element = ft.element;
        final boolean normalize = ft.isNormalized();
        final int docCount = source.docCount();
        final float[][] vectors = new float[docCount][];
        // One little-endian slot per document for the raw bits of the magnitude of normalized cosine vectors; allocated on the
        // first document that needs it, since unit vectors and every other similarity store none.
        byte[] magnitudes = null;
        FixedBitSet hasMagnitude = null;
        final EscfColumnCursor cursor = source.cursor();
        while (cursor.nextPresent()) {
            final int doc = cursor.row();
            final byte type = cursor.typeByte();
            final float[] vector;
            final float squaredMagnitude;
            switch (type) {
                case SourceValueType.NULL -> {
                    // no vector, as on the row path
                    continue;
                }
                case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> {
                    vector = vectorElements(cursor, type, dims);
                    // Accumulated in float, element by element, exactly as FloatElement#parseVectorArray does on the row path, so
                    // that the unit-length check of dot_product accepts and rejects the same vectors on both paths.
                    // TODO: only dot_product and cosine need the magnitude (l2_norm and max_inner_product use it only to guard
                    // against overflow), and it could be computed with the SIMD ESVectorUtil#dotProduct, as the query path does.
                    float sum = 0;
                    for (float value : vector) {
                        sum += value * value;
                    }
                    squaredMagnitude = sum;
                }
                case SourceValueType.STRING -> {
                    // A base64-encoded vector, decoded and measured exactly as FloatElement#parseBase64EncodedVector does on the
                    // row path. A string that does not decode to a vector of the mapped dimensions falls back to the row path,
                    // which reports the error.
                    try {
                        vector = DecodedVector.decode(cursor.stringValue().bytes(), element.elementType(), dims, false).toFloatArray();
                    } catch (IllegalArgumentException e) {
                        throw new UnsupportedOperationException("mapColumnBatch: [" + fullPath() + "] " + e.getMessage(), e);
                    }
                    squaredMagnitude = (float) element.computeSquaredMagnitude(VectorData.fromFloats(vector));
                }
                default -> throw new UnsupportedOperationException(
                    "mapColumnBatch: [" + fullPath() + "] value of source type [" + type + "] is not supported by the batch path"
                );
            }
            element.checkVectorBounds(vector);
            element.checkVectorMagnitude(ft.similarity, FloatElement.errorElementsAppender(vector), squaredMagnitude);
            // Same arithmetic as FloatElement#parseKnnVectorAndIndex, so both paths index identical vectors.
            if (normalize && element.isUnitVector(squaredMagnitude) == false) {
                final float length = (float) Math.sqrt(squaredMagnitude);
                for (int i = 0; i < dims; i++) {
                    vector[i] /= length;
                }
                if (magnitudes == null) {
                    magnitudes = new byte[docCount * Long.BYTES];
                    hasMagnitude = new FixedBitSet(docCount);
                }
                // FloatDocValuesField stores the float's raw bits as a numeric doc value.
                ByteUtils.writeLongLE(Float.floatToRawIntBits(length), magnitudes, doc * Long.BYTES);
                hasMagnitude.set(doc);
            }
            vectors[doc] = vector;
        }
        final FieldType vectorFieldType = new FieldType();
        vectorFieldType.setVectorAttributes(
            dims,
            VectorEncoding.FLOAT32,
            ft.similarity.vectorSimilarityFunction(indexCreatedVersion, element.elementType())
        );
        vectorFieldType.freeze();
        ctx.addColumn(DenseVectorColumn.floats(ft.name(), vectorFieldType, vectors));
        if (magnitudes != null) {
            ctx.addColumn(
                LuceneLongColumn.sparseLongColumn(
                    magnitudes,
                    hasMagnitude,
                    docCount,
                    ft.name() + COSINE_MAGNITUDE_FIELD_SUFFIX,
                    NumericDocValuesField.TYPE,
                    LongColumn.NumericKind.LONG
                )
            );
        }
    }

    /**
     * The elements of the array vector of the document {@code cursor} is on, which must have {@code dims} of them, as floats. An array
     * of {@code dims} numbers only, the common case, is read in bulk; any other array is read element by element, which allocates no
     * more than {@code dims} floats, stops at the first element past them, and throws on a non-number element.
     */
    private float[] vectorElements(EscfColumnCursor cursor, byte type, int dims) {
        final float[] numbers = type == SourceValueType.FIXED_ARRAY ? cursor.numericArrayAsFloats(dims) : null;
        if (numbers != null) {
            return numbers;
        }
        final float[] vector = new float[dims];
        final ArrayReader array = cursor.arrayValue();
        int index = 0;
        while (array.next()) {
            if (index >= dims) {
                throw new UnsupportedOperationException(
                    "mapColumnBatch: [" + fullPath() + "] has more dimensions than defined in the mapping [" + dims + "]"
                );
            }
            vector[index++] = vectorElementValue(array);
        }
        if (index != dims) {
            throw new UnsupportedOperationException(
                "mapColumnBatch: [" + fullPath() + "] has [" + index + "] dimensions, the mapping defines [" + dims + "]"
            );
        }
        return vector;
    }

    /**
     * The value of the vector element {@code array} is positioned on, converted to a float the way the row path's
     * {@code XContentParser#floatValue} converts a JSON number. Anything but a number is left for the row path to reject.
     *
     * <p>The coordinating node parses the elements of a vector its mapping already knows straight to float, as the row path does,
     * and keeps them as {@code FLOAT} elements, or, while some node in the cluster cannot read 4-byte float elements, as
     * {@code DOUBLE} elements that hold such a float exactly, so narrowing them is exact. A vector the coordinating node did not
     * know as one, such as one mapped dynamically by this very bulk, has its elements parsed as doubles: narrowing those rounds
     * twice, which on the rare doubles that are float midpoints may give a float one ulp off the row path's. An element stored with
     * the way it was written ({@code DOUBLE_TEXT}) is rounded from that text there instead, as the row path rounds it (see
     * {@link FloatNarrowing}).
     */
    private float vectorElementValue(ArrayReader array) {
        return switch (array.type()) {
            case SourceValueType.DOUBLE -> (float) array.doubleValue();
            case SourceValueType.DOUBLE_TEXT -> {
                final double d = array.doubleValue();
                yield FloatNarrowing.isFloatMidpoint(d) ? Float.parseFloat(array.textValue().string()) : (float) d;
            }
            case SourceValueType.FLOAT -> array.floatValue();
            case SourceValueType.LONG -> (float) array.longValue();
            case SourceValueType.INT -> (float) array.intValue();
            default -> throw new UnsupportedOperationException(
                "mapColumnBatch: [" + fullPath() + "] has a non-numeric vector element of source type [" + array.type() + "]"
            );
        };
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) {
        throw new AssertionError("parse is implemented directly");
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    private static DenseVectorIndexOptions parseIndexOptions(
        String fieldName,
        Object propNode,
        MappingParserContext context,
        boolean experimentalFeaturesEnabled
    ) {
        @SuppressWarnings("unchecked")
        Map<String, ?> indexOptionsMap = (Map<String, ?>) propNode;
        Object typeNode = indexOptionsMap.remove("type");
        if (typeNode == null) {
            throw new MapperParsingException("[index_options] requires field [type] to be configured");
        }
        String type = XContentMapValues.nodeStringValue(typeNode);
        Optional<VectorIndexType> vectorIndexType = VectorIndexType.fromString(type);
        if (vectorIndexType.isEmpty()) {
            throw new MapperParsingException("Unknown vector index options type [" + type + "] for field [" + fieldName + "]");
        }
        VectorIndexType parsedType = vectorIndexType.get();
        return parsedType.parseIndexOptions(fieldName, indexOptionsMap, context, experimentalFeaturesEnabled);
    }

    private static boolean parseOnDiskMerge(Map<String, ?> indexOptionsMap) {
        return XContentMapValues.nodeBooleanValue(indexOptionsMap.remove("on_disk_merge"), false);
    }

    private static Float parseConfidenceInterval(String fieldName, Map<String, ?> indexOptionsMap, IndexVersion indexVersion) {
        Object confidenceIntervalNode = indexOptionsMap.remove("confidence_interval");
        if (confidenceIntervalNode == null) {
            return null;
        }
        float confidenceInterval = (float) XContentMapValues.nodeDoubleValue(confidenceIntervalNode);
        boolean shouldWarn = indexVersion.onOrAfter(IndexVersions.UPGRADE_TO_LUCENE_10_4_0);
        if (shouldWarn) {
            deprecationLogger.warn(
                DeprecationCategory.MAPPINGS,
                "dense_vector_confidence_interval_deprecated",
                CONFIDENCE_INTERVAL_DEPRECATION_MESSAGE,
                fieldName
            );
        }
        return confidenceInterval;
    }

    /**
     * @return the custom kNN vectors format that is configured for this field or
     * {@code null} if the default format should be used.
     * @param defaultFormat      the default kNN vectors format to use if no custom format is configured
     * @param indexSettings      the index settings
     * @param threadPool         the thread pool to use for merging, or {@code null} if not available
     */
    public KnnVectorsFormat getKnnVectorsFormatForField(
        KnnVectorsFormat defaultFormat,
        IndexSettings indexSettings,
        @Nullable ThreadPool threadPool
    ) {
        ExecutorService mergingExecutorService = null;
        int maxMergingWorkers = 1;
        if (indexSettings.isIntraMergeParallelismEnabled() && threadPool != null) {
            maxMergingWorkers = threadPool.info(ThreadPool.Names.MERGE).getMax();
            if (maxMergingWorkers > 1) {
                mergingExecutorService = threadPool.executor(ThreadPool.Names.MERGE);
            }
        }
        ExecutorService quantizerExecutorService = null;
        if (threadPool != null) {
            // use the MERGE pool as a CPU-bound writing-time threadpool
            // that scales with the number of cores
            // FLUSH only has 5 threads, and is targetted at IO operations
            quantizerExecutorService = threadPool.executor(ThreadPool.Names.MERGE);
        }

        final KnnVectorsFormat format;
        ElementType elementType = fieldType().element.elementType();
        final String sliceField = indexSettings.isSliceEnabled() ? SliceIndexing.SLICE_KEY_FIELD_NAME : null;
        if (indexOptions == null) {
            format = switch (elementType) {
                case BYTE, FLOAT -> defaultFormat;
                case BIT, BFLOAT16 -> new ES93HnswVectorsFormat(
                    DEFAULT_MAX_CONN,
                    Lucene99HnswVectorsFormat.DEFAULT_BEAM_WIDTH,
                    elementType,
                    maxMergingWorkers,
                    mergingExecutorService,
                    -1
                );
            };
        } else {
            // if plugins provided alternative KnnVectorsFormat for this indexOptions, use it instead of standard
            KnnVectorsFormat extraKnnFormat = null;
            for (VectorsFormatProvider vectorsFormatProvider : extraVectorsFormatProviders) {
                extraKnnFormat = vectorsFormatProvider.getKnnVectorsFormat(
                    indexSettings,
                    indexOptions,
                    fieldType().similarity(),
                    elementType,
                    mergingExecutorService,
                    maxMergingWorkers,
                    quantizerExecutorService
                );
                if (extraKnnFormat != null) {
                    break;
                }
            }
            format = extraKnnFormat != null
                ? extraKnnFormat
                : indexOptions.getVectorsFormat(
                    elementType,
                    mergingExecutorService,
                    maxMergingWorkers,
                    quantizerExecutorService,
                    sliceField
                );
        }
        // It's legal to reuse the same format name as this is the same on-disk format.
        return new KnnVectorsFormat(format.getName()) {
            @Override
            public KnnVectorsWriter fieldsWriter(SegmentWriteState state) throws IOException {
                return format.fieldsWriter(state);
            }

            @Override
            public KnnVectorsReader fieldsReader(SegmentReadState state) throws IOException {
                return format.fieldsReader(state);
            }

            @Override
            public int getMaxDimensions(String fieldName) {
                return MAX_DIMS_COUNT;
            }

            @Override
            public String toString() {
                return format.toString();
            }
        };
    }

    /**
     * Returns {@code NONE}, whatever the mapping sets, for a synthetic source index with
     * {@link IndexSettings#INDEX_MAPPING_EXCLUDE_SOURCE_VECTORS_SETTING}: the vector is rebuilt from the index, so storing its text in
     * {@code _ignored_source} would only duplicate it.
     */
    @Override
    public Optional<SourceKeepMode> sourceKeepMode() {
        if (excludeSourceVectorsSetting && fieldType().isSyntheticSource) {
            return Optional.of(SourceKeepMode.NONE);
        }
        return super.sourceKeepMode();
    }

    @Override
    public SourceLoader.SyntheticVectorsLoader syntheticVectorsLoader() {
        if (excludeSourceVectors == false) {
            return null;
        }
        // Recreate the loader for each leaf so that different segments can be searched concurrently. It has to match where
        // the vector lives: the vector index when the field is indexed, binary doc values otherwise.
        if (fieldType().indexed) {
            return new SyntheticVectorsPatchFieldLoader<>(
                () -> new IndexedSyntheticFieldLoader(indexCreatedVersion, fieldType().similarity),
                IndexedSyntheticFieldLoader::copyVectorAsList
            );
        }
        return new SyntheticVectorsPatchFieldLoader<>(
            () -> new DocValuesSyntheticFieldLoader(indexCreatedVersion),
            DocValuesSyntheticFieldLoader::copyVectorAsList
        );
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        return new SyntheticSourceSupport.Native(
            () -> fieldType().indexed
                ? new IndexedSyntheticFieldLoader(indexCreatedVersion, fieldType().similarity)
                : new DocValuesSyntheticFieldLoader(indexCreatedVersion)
        );
    }

    /**
     * Keeps the current leaf's state in instance fields, so only the loader for the most recently loaded leaf is valid.
     * Leaf loaders may be used from different threads one after another, as peer recovery does, but never concurrently.
     */
    private class IndexedSyntheticFieldLoader extends SourceLoader.DocValuesBasedSyntheticFieldLoader {
        private KnnVectorValues vectorValues;
        private NumericDocValues magnitudeReader;

        private boolean hasValue;
        private boolean hasMagnitude;
        private int ord;

        private final IndexVersion indexCreatedVersion;
        private final VectorSimilarity vectorSimilarity;

        private IndexedSyntheticFieldLoader(IndexVersion indexCreatedVersion, VectorSimilarity vectorSimilarity) {
            this.indexCreatedVersion = indexCreatedVersion;
            this.vectorSimilarity = vectorSimilarity;
        }

        @Override
        public DocValuesLoader docValuesLoader(LeafReader reader, int[] docIdsInLeaf) throws IOException {
            vectorValues = reader.getFloatVectorValues(fullPath());
            if (vectorValues != null) {
                if (shouldNormalize()) {
                    magnitudeReader = reader.getNumericDocValues(fullPath() + COSINE_MAGNITUDE_FIELD_SUFFIX);
                }
                return createLoader(vectorValues, true);
            }

            vectorValues = reader.getByteVectorValues(fullPath());
            if (vectorValues != null) {
                return createLoader(vectorValues, false);
            }

            return null;
        }

        private boolean shouldNormalize() {
            return indexCreatedVersion.onOrAfter(NORMALIZE_COSINE) && VectorSimilarity.COSINE.equals(vectorSimilarity);
        }

        private DocValuesLoader createLoader(KnnVectorValues values, boolean checkMagnitude) {
            KnnVectorValues.DocIndexIterator iterator = values.iterator();
            return docId -> {
                assert values == vectorValues : "doc values loader for [" + fullPath() + "] used after the loader moved to another leaf";
                if (iterator.docID() > docId) {
                    return hasValue = false;
                }
                if (iterator.docID() == docId || iterator.advance(docId) == docId) {
                    ord = iterator.index();
                    hasValue = true;
                    hasMagnitude = checkMagnitude && magnitudeReader != null && magnitudeReader.advanceExact(docId);
                } else {
                    hasValue = false;
                }
                return hasValue;
            };
        }

        @Override
        public boolean hasValue() {
            return hasValue;
        }

        @Override
        public void write(XContentBuilder b) throws IOException {
            if (false == hasValue) {
                return;
            }
            float magnitude = hasMagnitude ? Float.intBitsToFloat((int) magnitudeReader.longValue()) : Float.NaN;
            b.startArray(leafName());
            if (vectorValues instanceof FloatVectorValues floatValues) {
                for (float v : floatValues.vectorValue(ord)) {
                    b.value(hasMagnitude ? v * magnitude : v);
                }
            } else if (vectorValues instanceof ByteVectorValues byteValues) {
                for (byte v : byteValues.vectorValue(ord)) {
                    b.value(v);
                }
            }
            b.endArray();
        }

        /**
         * Returns a deep-copied vector for the current document, either as a list of floats
         * (with optional cosine normalization) or a list of bytes.
         *
         * @throws IOException if reading fails
         */
        private List<?> copyVectorAsList() throws IOException {
            assert hasValue : "vector is null for ord=" + ord;
            if (vectorValues instanceof FloatVectorValues floatValues) {
                float[] raw = floatValues.vectorValue(ord);
                List<Float> copyList = new ArrayList<>(raw.length);

                if (hasMagnitude) {
                    float mag = Float.intBitsToFloat((int) magnitudeReader.longValue());
                    for (int i = 0; i < raw.length; i++) {
                        copyList.add(raw[i] * mag);
                    }
                } else {
                    for (int i = 0; i < raw.length; i++) {
                        copyList.add(raw[i]);
                    }
                }
                return copyList;
            } else if (vectorValues instanceof ByteVectorValues byteValues) {
                byte[] raw = byteValues.vectorValue(ord);
                List<Byte> copyList = new ArrayList<>(raw.length);
                for (int i = 0; i < raw.length; i++) {
                    copyList.add(raw[i]);
                }
                return copyList;
            }

            throw new IllegalStateException("No vector values available to copy.");
        }

        @Override
        public String fieldName() {
            return fullPath();
        }
    }

    private class DocValuesSyntheticFieldLoader extends SourceLoader.DocValuesBasedSyntheticFieldLoader {
        private BinaryDocValues values;
        private boolean hasValue;
        private final IndexVersion indexCreatedVersion;

        private DocValuesSyntheticFieldLoader(IndexVersion indexCreatedVersion) {
            this.indexCreatedVersion = indexCreatedVersion;
        }

        @Override
        public DocValuesLoader docValuesLoader(LeafReader leafReader, int[] docIdsInLeaf) throws IOException {
            values = leafReader.getBinaryDocValues(fullPath());
            if (values == null) {
                return null;
            }
            return docId -> {
                if (values.docID() > docId) {
                    return hasValue = false;
                }
                if (values.docID() == docId) {
                    return hasValue = true;
                }
                hasValue = docId == values.advance(docId);
                return hasValue;
            };
        }

        @Override
        public boolean hasValue() {
            return hasValue;
        }

        @Override
        public void write(XContentBuilder b) throws IOException {
            if (false == hasValue) {
                return;
            }
            b.startArray(leafName());
            ByteBuffer byteBuffer = byteBuffer();
            int vectorLength = fieldType().element.elementType().vectorLength(fieldType().dims);
            for (int i = 0; i < vectorLength; i++) {
                fieldType().element.readAndWriteValue(byteBuffer, b);
            }
            b.endArray();
        }

        private ByteBuffer byteBuffer() throws IOException {
            BytesRef ref = values.binaryValue();
            ByteBuffer byteBuffer = ByteBuffer.wrap(ref.bytes, ref.offset, ref.length);
            if (indexCreatedVersion.onOrAfter(LITTLE_ENDIAN_FLOAT_STORED_INDEX_VERSION)) {
                byteBuffer.order(ByteOrder.LITTLE_ENDIAN);
            }
            return byteBuffer;
        }

        /**
         * Rebuilds the vector from its binary doc value as a list, mirroring {@link #write}.
         */
        private List<?> copyVectorAsList() throws IOException {
            assert hasValue : "vector is null";
            ByteBuffer byteBuffer = byteBuffer();
            int vectorLength = fieldType().element.elementType().vectorLength(fieldType().dims);
            List<Number> copyList = new ArrayList<>(vectorLength);
            for (int i = 0; i < vectorLength; i++) {
                copyList.add(fieldType().element.readValue(byteBuffer));
            }
            return copyList;
        }

        @Override
        public String fieldName() {
            return fullPath();
        }
    }

    /**
     * Interface for a function that takes a int and boolean
     */
    @FunctionalInterface
    public interface IntBooleanConsumer {
        void accept(int value, boolean isComplete);
    }

    public interface SimilarityFunction {
        float calculateSimilarity(float[] leftVector, float[] rightVector);

        float calculateSimilarity(byte[] leftVector, byte[] rightVector);

        BlockLoaderFunctionConfig.Function function();
    }

    /**
     * Configuration for a {@link BlockLoaderFunctionConfig} that calculates vector similarity.
     * Functions that use this config should use SIMILARITY_FUNCTION_NAME as their name.
     */
    public static class VectorSimilarityFunctionConfig implements BlockLoaderFunctionConfig {

        private final SimilarityFunction similarityFunction;
        private final float[] vector;
        private final byte[] vectorAsBytes;

        /**
         * @param vector the query vector, for the fields that hold floats
         * @param vectorAsBytes the query vector for the fields that hold bytes, or {@code null} if an element is not a byte
         */
        public VectorSimilarityFunctionConfig(SimilarityFunction similarityFunction, float[] vector, @Nullable byte[] vectorAsBytes) {
            Objects.requireNonNull(vector);
            assert vector.length > 0 : "vector length must be > 0";
            this.similarityFunction = similarityFunction;
            this.vector = vector;
            this.vectorAsBytes = vectorAsBytes;
        }

        @Override
        public Function function() {
            return similarityFunction.function();
        }

        public byte[] vectorAsBytes() {
            assert vectorAsBytes != null : "the query vector has an element that is not a byte";
            return vectorAsBytes;
        }

        public boolean hasVectorAsBytes() {
            return vectorAsBytes != null;
        }

        public float[] vector() {
            return vector;
        }

        public SimilarityFunction similarityFunction() {
            return similarityFunction;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) return false;
            VectorSimilarityFunctionConfig that = (VectorSimilarityFunctionConfig) o;
            return Objects.equals(similarityFunction, that.similarityFunction)
                && Objects.deepEquals(vector, that.vector)
                && Objects.deepEquals(vectorAsBytes, that.vectorAsBytes);
        }

        @Override
        public int hashCode() {
            return Objects.hash(similarityFunction, Arrays.hashCode(vector), Arrays.hashCode(vectorAsBytes));
        }
    }
}
