/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec;

import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104PostingsFormat;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.index.FieldInfo;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.numeric.NumericPipelineTemplate;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.columnar.substrate.ChunkCodec;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.codec.bloomfilter.ES87BloomFilterPostingsFormat;
import org.elasticsearch.index.codec.bloomfilter.ES94BloomFilterDocValuesFormat;
import org.elasticsearch.index.codec.columnar.ColumnarDocValuesFormatSelector;
import org.elasticsearch.index.codec.columnar.ColumnarIdPostingsFormat;
import org.elasticsearch.index.codec.postings.ES812PostingsFormat;
import org.elasticsearch.index.codec.tsdb.TSDBDocValuesFormatSelector;
import org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat;
import org.elasticsearch.index.codec.tsdb.es819.ES819Version3TSDBDocValuesFormat;
import org.elasticsearch.index.codec.tsdb.pipeline.FieldContext;
import org.elasticsearch.index.codec.tsdb.pipeline.MetricRole;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineDescriptor;
import org.elasticsearch.index.codec.vectors.es93.ES93HnswVectorsFormat;
import org.elasticsearch.index.mapper.CompletionFieldMapper;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.IpFieldMapper;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesIdFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutorService;

import static org.apache.lucene.util.hnsw.HnswGraphBuilder.DEFAULT_BEAM_WIDTH;
import static org.apache.lucene.util.hnsw.HnswGraphBuilder.DEFAULT_MAX_CONN;

/**
 * Class that encapsulates the logic of figuring out the most appropriate file format for a given field, across postings, doc values and
 * vectors.
 */
public class PerFieldFormatSupplier {

    /** Gates the Bloom filters of columnar string columns while they are under development. */
    public static final FeatureFlag COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG = new FeatureFlag("columnar_membership_filter");

    private static final Set<String> INCLUDE_META_FIELDS;
    private static final Set<String> EXCLUDE_MAPPER_TYPES;

    static {
        // TODO: should we just allow all fields to use tsdb doc values codec?
        // Avoid using tsdb codec for fields like _seq_no, _primary_term.
        // But _tsid and _ts_routing_hash should always use the tsdb codec.
        Set<String> includeMetaField = new HashSet<>(3);
        includeMetaField.add(TimeSeriesIdFieldMapper.NAME);
        includeMetaField.add(TimeSeriesRoutingHashFieldMapper.NAME);
        includeMetaField.add(SeqNoFieldMapper.NAME);
        includeMetaField.add(IgnoredSourceFieldMapper.NAME);
        includeMetaField.add(IdFieldMapper.NAME);
        // Don't the include _recovery_source_size and _recovery_source fields, since their values can be trimmed away in
        // RecoverySourcePruneMergePolicy, which leads to inconsistencies between merge stats and actual values.
        INCLUDE_META_FIELDS = Collections.unmodifiableSet(includeMetaField);
        EXCLUDE_MAPPER_TYPES = Set.of("geo_shape");
    }

    private static final DocValuesFormat docValuesFormat = new Lucene90DocValuesFormat();
    private final KnnVectorsFormat knnVectorsFormat;
    private static final ES812PostingsFormat es812PostingsFormat = new ES812PostingsFormat();
    private static final PostingsFormat completionPostingsFormat = PostingsFormat.forName("Completion104");

    private final ES87BloomFilterPostingsFormat bloomFilterPostingsFormat;
    static final PostingsFormat DEFAULT_POSTINGS_FORMAT = new Lucene104PostingsFormat();

    private final MapperService mapperService;
    private final ThreadPool threadPool;

    private final PostingsFormat defaultPostingsFormat;
    private final TSDBSyntheticIdPostingsFormat syntheticIdPostingsFormat;
    private final ColumnarIdPostingsFormat columnarIdPostingsFormat = new ColumnarIdPostingsFormat();
    private final ES94BloomFilterDocValuesFormat idBloomFilterDocValuesFormat;
    private final DocValuesFormat tsdbDocValuesFormat;
    @Nullable
    private final DocValuesFormat idRandomAccessDocValuesFormat;
    @Nullable
    private final ColumnarFields columnarFields;
    private final DocValuesFormat columnarDocValuesFormat;

    @SuppressWarnings("this-escape")
    public PerFieldFormatSupplier(MapperService mapperService, BigArrays bigArrays, @Nullable ThreadPool threadPool) {
        this.mapperService = mapperService;
        this.bloomFilterPostingsFormat = new ES87BloomFilterPostingsFormat(bigArrays, this::internalGetPostingsFormatForField);
        this.threadPool = threadPool;
        this.defaultPostingsFormat = getDefaultPostingsFormat(mapperService);
        this.knnVectorsFormat = getDefaultKnnVectorsFormat(mapperService, threadPool);
        this.syntheticIdPostingsFormat = new TSDBSyntheticIdPostingsFormat();
        // NOTE: built once per supplier and reused across every getDocValuesFormatForField
        // call; the resolver closes over per-index mapperService state, so the format
        // cannot be globally cached.
        this.tsdbDocValuesFormat = mapperService == null
            ? null
            : TSDBDocValuesFormatSelector.select(mapperService.getIndexSettings(), this::resolveFieldContext);
        this.idRandomAccessDocValuesFormat = mapperService != null
            && mapperService.getIndexSettings().getMode() == IndexMode.VECTORDB_COLUMNAR
                ? ES819Version3TSDBDocValuesFormat.forRandomAccessColumn()
                : null;
        // Built per supplier for the same reason the TSDB format is: how it writes each column is resolved
        // against this index's mapping, so the format cannot be shared between indices.
        this.columnarFields = mapperService == null ? null : new ColumnarFields(mapperService);
        this.columnarDocValuesFormat = columnarFields == null
            ? null
            : ColumnarDocValuesFormatSelector.select(
                mapperService.getIndexSettings(),
                columnarFields::fieldType,
                columnarFields::numericPipeline,
                columnarFields::stringOptions
            );
        var bloomFilterSettings = mapperService == null ? null : mapperService.getIndexSettings().syntheticIdBloomFilterSettings();
        this.idBloomFilterDocValuesFormat = bloomFilterSettings == null
            ? new ES94BloomFilterDocValuesFormat(bigArrays, IdFieldMapper.NAME) // fallback to the defaults if no settings are present
            : new ES94BloomFilterDocValuesFormat(
                bigArrays,
                IdFieldMapper.NAME,
                bloomFilterSettings.optimizedMerge(),
                bloomFilterSettings.numHashFunctions(),
                bloomFilterSettings.smallSegmentMaxDocs(),
                bloomFilterSettings.largeSegmentMinDocs(),
                bloomFilterSettings.highBitsPerDoc(),
                bloomFilterSettings.lowBitsPerDoc(),
                bloomFilterSettings.maxSize()
            );
    }

    private static PostingsFormat getDefaultPostingsFormat(final MapperService mapperService) {
        // we migrated to using a new postings format for the standard indices with Lucene 10.3
        if (mapperService != null
            && mapperService.getIndexSettings().getIndexVersionCreated().onOrAfter(IndexVersions.UPGRADE_TO_LUCENE_10_3_0)) {
            if (IndexSettings.USE_ES_812_POSTINGS_FORMAT.get(mapperService.getIndexSettings().getSettings())) {
                return es812PostingsFormat;
            } else {
                return DEFAULT_POSTINGS_FORMAT;
            }
        } else {
            // our own posting format using PFOR, used for logsdb and tsdb indices by default
            return es812PostingsFormat;
        }
    }

    private static KnnVectorsFormat getDefaultKnnVectorsFormat(final MapperService mapperService, final ThreadPool threadPool) {
        ExecutorService mergingExecutorService = null;
        int maxMergingWorkers = 1;
        if (threadPool != null
            && mapperService != null
            && mapperService.getIndexSettings().isIntraMergeParallelismEnabled()
            && threadPool.info(ThreadPool.Names.MERGE) != null) {
            maxMergingWorkers = threadPool.info(ThreadPool.Names.MERGE).getMax();
            if (maxMergingWorkers > 1) {
                mergingExecutorService = threadPool.executor(ThreadPool.Names.MERGE);
            }
        }
        return new ES93HnswVectorsFormat(
            DEFAULT_MAX_CONN,
            DEFAULT_BEAM_WIDTH,
            DenseVectorFieldMapper.ElementType.FLOAT,
            maxMergingWorkers,
            mergingExecutorService,
            -1,
            false
        );
    }

    public PostingsFormat getPostingsFormatForField(String field) {
        if (useTSDBSyntheticId(field)) {
            // This gets called during merges where the segment merger
            // instead of relying on the field format name attribute,
            // it delegates that decision to the codec.
            return syntheticIdPostingsFormat;
        }
        if (useColumnarIdBloomFilter(field)) {
            // The segment has no terms for _id: the Bloom filters of its doc values column answer the lookups.
            return columnarIdPostingsFormat;
        }
        if (useBloomFilter(field)) {
            return bloomFilterPostingsFormat;
        }
        return internalGetPostingsFormatForField(field);
    }

    private PostingsFormat internalGetPostingsFormatForField(String field) {
        if (mapperService != null) {
            Mapper mapper = mapperService.mappingLookup().getMapper(field);
            if (mapper instanceof CompletionFieldMapper) {
                return completionPostingsFormat;
            }
            IndexSettings indexSettings = mapperService.getIndexSettings();
            IndexVersion indexVersion = indexSettings.getIndexVersionCreated();
            if (mapper instanceof IdFieldMapper
                && (indexVersion.between(
                    IndexVersions.ID_FIELD_USE_ES812_POSTINGS_FORMAT,
                    IndexVersions.ID_FIELD_USE_DEFAULT_POSTINGS_FORMAT
                ) || IndexSettings.createdInStateful95(indexVersion, indexSettings.isStateless()))) {
                // The default posting format doesn't handle randomly generated IDs well during merging. Several cases have been reported
                // where a single merge thread uses disproportionate jvm heap memory just for Lucene103BlockTreeTermsWriter.TermsWriter.
                return es812PostingsFormat;
            }
        }

        return defaultPostingsFormat;
    }

    boolean useBloomFilter(String field) {
        if (mapperService == null || IdFieldMapper.NAME.equals(field) == false) {
            return false;
        }
        IndexSettings indexSettings = mapperService.getIndexSettings();
        return isIdBloomFilterEnabled(indexSettings, mapperService.mappingLookup())
            && IndexSettings.BLOOM_FILTER_ID_FIELD_ENABLED_SETTING.get(indexSettings.getSettings());
    }

    private static boolean isIdBloomFilterEnabled(IndexSettings indexSettings, MappingLookup mappingLookup) {
        // An explicit bloom_filter mapping parameter of the _id field overrides the defaults below.
        if (mappingLookup.getMapping().getMetadataMapperByName(IdFieldMapper.NAME) instanceof IdFieldMapper idFieldMapper) {
            Boolean bloomFilter = idFieldMapper.bloomFilter();
            if (bloomFilter != null) {
                return bloomFilter;
            }
        }
        if (mappingLookup.isDataStreamTimestampFieldEnabled()) {
            // In case for time series indices, the _id isn't randomly generated,
            // but based on dimension fields and timestamp field, so during indexing
            // version/seq_no/term needs to be looked up and having a bloom filter
            // can speed this up significantly.
            return indexSettings.getMode().isTsdb()
                || IndexSettings.isBloomFilterIdFieldWithDataStreamTimestampEnabled(indexSettings.getNodeSettings());
        }
        return true;
    }

    private boolean useColumnarIdBloomFilter(String field) {
        return mapperService != null && IdFieldMapper.NAME.equals(field) && mapperService.getIndexSettings().useColumnarIdBloomFilter();
    }

    private boolean useTSDBSyntheticId(String field) {
        if (mapperService == null || IdFieldMapper.NAME.equals(field) == false) {
            return false;
        }
        return mapperService.getIndexSettings().useTimeSeriesSyntheticId();
    }

    public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
        if (mapperService != null) {
            Mapper mapper = mapperService.mappingLookup().getMapper(field);
            if (mapper instanceof DenseVectorFieldMapper vectorMapper) {
                return vectorMapper.getKnnVectorsFormatForField(knnVectorsFormat, mapperService.getIndexSettings(), threadPool);
            }
        }
        return knnVectorsFormat;
    }

    public DocValuesFormat getDocValuesFormatForField(String field) {
        if (useTSDBSyntheticId(field)) {
            return idBloomFilterDocValuesFormat;
        }

        if (columnarDocValuesFormat != null && columnarFields.stores(field)) {
            return columnarDocValuesFormat;
        }

        if (useTSDBDocValuesFormat(field)) {
            return idRandomAccessDocValuesFormat != null && IdFieldMapper.NAME.equals(field)
                ? idRandomAccessDocValuesFormat
                : tsdbDocValuesFormat;
        }

        return docValuesFormat;
    }

    /** How the ColumNAR codec stores this index's fields, or {@code null} without a mapping to ask. */
    @Nullable
    ColumnarFields columnarFields() {
        return columnarFields;
    }

    FieldContext resolveFieldContext(final String fieldName, final int blockSize) {
        final Mapper mapper = mapperService.mappingLookup().getMapper(fieldName);
        if (mapper instanceof NumberFieldMapper numberFieldMapper) {
            final PipelineDescriptor.DataType dataType = toPipelineDataType(numberFieldMapper.type());
            final MetricRole metricRole = toMetricRole(numberFieldMapper.fieldType().getMetricType());
            return new FieldContext(blockSize, fieldName, dataType, metricRole);
        }
        if (mapper instanceof DateFieldMapper) {
            return new FieldContext(blockSize, fieldName, PipelineDescriptor.DataType.LONG, null);
        }
        return new FieldContext(blockSize, fieldName, null, null);
    }

    private static PipelineDescriptor.DataType toPipelineDataType(final NumberFieldMapper.NumberType type) {
        return switch (type) {
            // NOTE: integer-domain numerics share long-backed doc values storage, so
            // they collapse to LONG for pipeline selection purposes.
            case LONG, INTEGER, SHORT, BYTE -> PipelineDescriptor.DataType.LONG;
            case DOUBLE -> PipelineDescriptor.DataType.DOUBLE;
            case FLOAT, HALF_FLOAT -> PipelineDescriptor.DataType.FLOAT;
        };
    }

    private static MetricRole toMetricRole(final TimeSeriesParams.MetricType metricType) {
        if (metricType == null) {
            return null;
        }
        return switch (metricType) {
            case GAUGE -> MetricRole.GAUGE;
            case COUNTER -> MetricRole.COUNTER;
            case HISTOGRAM -> MetricRole.HISTOGRAM;
            case POSITION -> MetricRole.POSITION;
        };
    }

    boolean useTSDBDocValuesFormat(final String field) {
        if (excludeFields(field)) {
            return false;
        }

        if (excludeMapperTypes(field)) {
            return false;
        }

        return mapperService != null
            && mapperService.getIndexSettings().useTimeSeriesDocValuesFormat()
            && mapperService.getIndexSettings().isES87TSDBCodecEnabled();
    }

    private boolean excludeFields(String fieldName) {
        // The _unmapped sink holds ordinary user data despite its leading underscore, so it and all of its subfields - _keyed, the ignored
        // values, the .counts companion - are matched by prefix rather than enumerated, which would go stale as encodings add subfields.
        return fieldName.startsWith("_")
            && INCLUDE_META_FIELDS.contains(fieldName) == false
            && fieldName.startsWith(FlattenedFieldMapper.UNMAPPED_SINK_NAME) == false;
    }

    private boolean excludeMapperTypes(String fieldName) {
        var typeName = getMapperType(fieldName);
        if (typeName == null) {
            return false;
        }
        return EXCLUDE_MAPPER_TYPES.contains(getMapperType(fieldName));
    }

    String getMapperType(final String field) {
        if (mapperService != null) {
            Mapper mapper = mapperService.mappingLookup().getMapper(field);
            if (mapper != null) {
                return mapper.typeName();
            }
        }
        return null;
    }

    /**
     * Answers the ColumNAR codec's questions about one index's fields from its mapping: which fields the codec stores,
     * as what kind of column, and how each column is written. The mapper answers both whether a field is routed to the
     * codec and how it is written, so the two cannot come apart.
     */
    static final class ColumnarFields {

        // vectordb queries fetch a few top-k documents rather than scanning, so string columns are written in
        // small chunks to make each read decompress fewer values. The byte bound caps what a single read of a
        // plain or escaped value decompresses at 32KB, however long the values are.
        private static final int VECTORDB_MAX_VALUES_PER_CHUNK = 128;
        private static final int VECTORDB_MAX_CHUNK_BYTES = 32 * 1024;
        /** Bits a value spends in a Bloom filter; about 1% of absent terms pass at 10. */
        private static final int BLOOM_FILTER_BITS_PER_VALUE = 10;
        /**
         * Ids are looked up by every indexing operation and no inverted index backs them, so their filters are larger: about 0.1%
         * of absent ids pass at 16. The filters of groups of chunks and of all the values rule most lookups out before these.
         */
        private static final int ID_BLOOM_FILTER_BITS_PER_VALUE = 16;
        /** A present id decodes one chunk, so these are small: 200k updates took 8 s at 8KB, against 11 s at 16KB and 67 s at 128KB. */
        private static final ChunkBounds ID_PLAIN_CHUNKS = new ChunkBounds(8 * 1024, Integer.MAX_VALUE / 2);
        private static final ChunkBounds VECTORDB_PLAIN_CHUNKS = new ChunkBounds(VECTORDB_MAX_CHUNK_BYTES, VECTORDB_MAX_VALUES_PER_CHUNK);
        /** Escaped values are reached one at a time, so they are chunked no larger than the values. */
        private static final ChunkBounds VECTORDB_ESCAPE_CHUNKS = new ChunkBounds(VECTORDB_MAX_CHUNK_BYTES, VECTORDB_MAX_VALUES_PER_CHUNK);
        private static final int VECTORDB_COMPRESSED_ORDINAL_BLOCK_SIZE = 512;

        private final MapperService mapperService;

        ColumnarFields(final MapperService mapperService) {
            this.mapperService = mapperService;
        }

        /** Whether the ColumNAR codec stores the named field, as a string column or a numeric one. */
        boolean stores(final String field) {
            return stringOptionsOf(field) != null || numericTypeOf(field) != null;
        }

        /**
         * What the named field asked to be written with, or {@code null} when it is not stored as a ColumNAR
         * string column.
         */
        @Nullable
        StringColumnOptions stringOptionsOf(final String field) {
            if (IdFieldMapper.NAME.equals(field)
                && mapperService.getIndexSettings().getIndexVersionCreated().before(IndexVersions.COLUMNAR_ID_FIELD)) {
                // The _id mapper doesn't see the index version, so the gate lives here (unlike ip, which gates in its mapper).
                // Older indices keep the layout their _id doc values were written in.
                return null;
            }
            final MappingLookup lookup = mapperService.mappingLookup();
            final Mapper mapper = lookup.getMapper(field);
            if (mapper != null) {
                return mapper instanceof FieldMapper fieldMapper ? fieldMapper.columnarStringOptions() : null;
            }
            // A field a mapper writes under its own path has no mapper of its own; the nearest mapped ancestor answers for it.
            for (int dot = field.lastIndexOf('.'); dot > 0; dot = field.lastIndexOf('.', dot - 1)) {
                final Mapper owner = lookup.getMapper(field.substring(0, dot));
                if (owner != null) {
                    return owner instanceof FieldMapper fieldMapper ? fieldMapper.internalColumnarStringOptions(field) : null;
                }
            }
            return null;
        }

        /**
         * The kind of numeric column the named field is written as, or {@code null} when the ColumNAR codec doesn't
         * store it as one. A {@link NumberFieldMapper} field is stored as a numeric column when it writes
         * {@link NumberFieldMapper.DocValuesDiskFormat#BINARY} doc values, which only {@code long} fields do so far.
         */
        @Nullable
        ColumnarFieldType numericTypeOf(final String field) {
            if (mapperService.mappingLookup().getMapper(field) instanceof NumberFieldMapper numberFieldMapper
                && numberFieldMapper.fieldType().diskFormat() == NumberFieldMapper.DocValuesDiskFormat.BINARY) {
                return switch (numberFieldMapper.type()) {
                    case LONG -> ColumnarFieldType.LONG;
                    case HALF_FLOAT, FLOAT, DOUBLE, BYTE, SHORT, INTEGER -> throw new IllegalStateException(
                        "field [" + field + "] of type [" + numberFieldMapper.type().typeName() + "] can't write binary doc values"
                    );
                };
            }
            return null;
        }

        /**
         * The kind of column a field routed to the ColumNAR codec is written as, asked by the codec at write and merge. A
         * field the codec doesn't store is never asked, and asking about one fails rather than guessing.
         */
        ColumnarFieldType fieldType(final FieldInfo fieldInfo) {
            final String field = fieldInfo.getName();
            if (stringOptionsOf(field) != null) {
                return ColumnarFieldType.STRING;
            }
            final ColumnarFieldType numericType = numericTypeOf(field);
            if (numericType == null) {
                throw new IllegalStateException("field [" + field + "] is written by the ColumNAR codec but its mapper has no column type");
            }
            return numericType;
        }

        /**
         * The pipeline a numeric column is encoded with, following the rules {@code StaticPipelineConfigResolver} applies
         * for ES95: {@code @timestamp} and counters, which mostly rise, take the split-delta pipeline, and everything else
         * the baseline.
         */
        NumericPipelineTemplate numericPipeline(final String field, final ColumnarFieldType type) {
            return switch (type) {
                case LONG -> {
                    final boolean counter = mapperService.mappingLookup().getMapper(field) instanceof NumberFieldMapper numberFieldMapper
                        && numberFieldMapper.fieldType().getMetricType() == TimeSeriesParams.MetricType.COUNTER;
                    yield DataStream.TIMESTAMP_FIELD_NAME.equals(field) || counter
                        ? NumericPipeline::monotonicLongPipeline
                        : NumericPipeline::defaultPipeline;
                }
                // TODO: choose ALP pipelines for double gauges and counters once doubles are stored here.
                case DOUBLE -> NumericPipeline::defaultPipeline;
                case STRING -> throw new IllegalStateException("field [" + field + "] is a string column, not a numeric one");
            };
        }

        /**
         * Whether a string column keeps Bloom filters: a keyword or ip field without an index, which has nothing else to answer
         * its term queries, on an index that supports them.
         */
        private boolean writesBloomFilters(final String field) {
            final Mapper mapper = mapperService.mappingLookup().getMapper(field);
            final IndexSettings indexSettings = mapperService.getIndexSettings();
            return COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled()
                && indexSettings.getMode().isStrictColumnar()
                && indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER)
                && (mapper instanceof KeywordFieldMapper || mapper instanceof IpFieldMapper)
                && ((FieldMapper) mapper).fieldType().indexType().hasDenseIndex() == false;
        }

        /** Whether this is the {@code _id} of an index that has no inverted index for it, which its filters stand in for. */
        private boolean writesIdBloomFilters(final String field) {
            return IdFieldMapper.NAME.equals(field) && mapperService.getIndexSettings().useColumnarIdBloomFilter();
        }

        /**
         * How a string column is written, asked once per field by the codec. A field that is not stored as one is
         * never asked, and asking about one fails rather than guessing the options. The primary field of the index sort
         * has its plain column bounded by block, because the sort puts its values in order.
         */
        StringColumnOptions stringOptions(final String field, final ColumnarFieldType type) {
            final StringColumnOptions fieldOptions = stringOptionsOf(field);
            if (fieldOptions == null) {
                throw new IllegalStateException(
                    "field [" + field + "] is written as a ColumNAR string column but its mapper has no string options"
                );
            }
            // The primary sort field is in order, which its bounds already serve; a filter would not be written for it.
            final StringColumnOptions options = mapperService.getIndexSettings().getIndexSortConfig().hasPrimarySortOnField(field)
                ? fieldOptions.withPlainSkipIndex(true)
                : writesBloomFilters(field) ? fieldOptions.withMembershipFilter(BLOOM_FILTER_BITS_PER_VALUE)
                : writesIdBloomFilters(field)
                    ? fieldOptions.withMembershipFilter(ID_BLOOM_FILTER_BITS_PER_VALUE).withMembershipSegmentFilter(true)

                : fieldOptions;
            if (writesIdBloomFilters(field)) {
                // Ids are read one at a time: a lookup decodes and compares the whole chunk its filter lets through.
                final StringColumnOptions.Sizes sizes = options.sizes();
                return options.withChunkCodec(ChunkCodec.DELTA_ZSTD)
                    .withSizes(
                        new StringColumnOptions.Sizes(
                            sizes.valuesPerBlock(),
                            ID_PLAIN_CHUNKS,
                            sizes.escapeChunks(),
                            sizes.packedOrdinalBlockSize(),
                            sizes.compressedOrdinalBlockSize(),
                            sizes.escapeRankBlockSize(),
                            sizes.slotCountsBlockSize(),
                            sizes.lengthBlockSize()
                        )
                    );
            }
            if (mapperService.getIndexSettings().getMode() != IndexMode.VECTORDB_COLUMNAR) {
                return options;
            }
            final StringColumnOptions.Sizes sizes = options.sizes();
            return options.withSizes(
                new StringColumnOptions.Sizes(
                    sizes.valuesPerBlock(),
                    smaller(sizes.plainChunks(), VECTORDB_PLAIN_CHUNKS),
                    smaller(sizes.escapeChunks(), VECTORDB_ESCAPE_CHUNKS),
                    sizes.packedOrdinalBlockSize(),
                    Math.min(sizes.compressedOrdinalBlockSize(), VECTORDB_COMPRESSED_ORDINAL_BLOCK_SIZE),
                    sizes.escapeRankBlockSize(),
                    sizes.slotCountsBlockSize(),
                    sizes.lengthBlockSize()
                )
            );
        }

        /** A mode only ever shrinks a field's chunks: a field written in smaller ones, such as a payload, keeps them. */
        private static ChunkBounds smaller(final ChunkBounds field, final ChunkBounds mode) {
            return new ChunkBounds(Math.min(field.targetBytes(), mode.targetBytes()), Math.min(field.maxValues(), mode.maxValues()));
        }
    }
}
