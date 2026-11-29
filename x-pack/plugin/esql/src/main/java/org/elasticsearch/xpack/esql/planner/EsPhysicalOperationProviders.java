/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.join.BitSetProducer;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.pass.AndStage;
import org.elasticsearch.compute.lucene.pass.DocColumns;
import org.elasticsearch.compute.lucene.pass.ExpressionStage;
import org.elasticsearch.compute.lucene.pass.NativeStage;
import org.elasticsearch.compute.lucene.pass.NestedAnyStage;
import org.elasticsearch.compute.lucene.pass.PassSource;
import org.elasticsearch.compute.lucene.pass.PassStage;
import org.elasticsearch.compute.lucene.pass.ReaderDocColumns;
import org.elasticsearch.compute.lucene.pass.SourcePass;
import org.elasticsearch.compute.lucene.query.LuceneCountOperator;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneTopNSourceOperator;
import org.elasticsearch.compute.lucene.query.MinCompetitiveQuery;
import org.elasticsearch.compute.lucene.query.TimeSeriesSourceOperator;
import org.elasticsearch.compute.lucene.read.ReadDimsOperator;
import org.elasticsearch.compute.lucene.read.ValuesSourceReaderOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.TimeSeriesAggregationOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.codec.tsdb.PartitionedDocValues;
import org.elasticsearch.index.mapper.AbstractScriptFieldType;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.DynamicFieldType;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MetadataFieldMapper;
import org.elasticsearch.index.mapper.NestedLookup;
import org.elasticsearch.index.mapper.NestedObjectMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.UnmappedFields;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.Warnings;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.ConstantScoreQueryBuilder;
import org.elasticsearch.index.query.ExistsQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.index.search.NestedHelper;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute.FieldName;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.TemporalityAttribute;
import org.elasticsearch.xpack.esql.core.expression.TimeSeriesMetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.CompactMultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.FunctionEsField;
import org.elasticsearch.xpack.esql.core.type.MultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.function.BlockLoaderWarnings;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.AbstractConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedChildren;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsPattern;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec.Sort;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ReadDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner.DriverParallelism;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner.LocalExecutionPlannerContext;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner.PhysicalOperation;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeRegistry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static org.elasticsearch.common.lucene.search.Queries.newNonNestedFilter;
import static org.elasticsearch.compute.lucene.query.LuceneSourceOperator.NO_LIMIT;
import static org.elasticsearch.index.get.ShardGetService.maybeExcludeVectorFields;

public class EsPhysicalOperationProviders extends AbstractPhysicalOperationProviders {
    private static final Logger logger = LogManager.getLogger(EsPhysicalOperationProviders.class);

    /** How many docs of a segment a residual filter reads and evaluates at once. */
    private static final int SOURCE_PASS_WINDOW_SIZE = 4096;

    /** How many doc ids of a segment a pass reads the children of its parents in at once. */
    private static final int SOURCE_PASS_CHILD_WINDOW_SIZE = 1024;

    /**
     * Context of each shard we're operating against. Note these objects are shared across multiple operators as
     * {@link RefCounted}.
     */
    public abstract static class ShardContext implements org.elasticsearch.compute.lucene.ShardContext, Releasable {
        private final AtomicInteger unfinishedSlices = new AtomicInteger();
        private final AbstractRefCounted refCounted = new AbstractRefCounted() {
            @Override
            protected void closeInternal() {
                ShardContext.this.close();
            }
        };

        @Override
        public void incRef() {
            refCounted.incRef();
        }

        @Override
        public boolean tryIncRef() {
            return refCounted.tryIncRef();
        }

        @Override
        public boolean decRef() {
            return refCounted.decRef();
        }

        @Override
        public boolean hasReferences() {
            return refCounted.hasReferences();
        }

        @Override
        public void addUnfinishedSlices(int delta) {
            unfinishedSlices.addAndGet(delta);
        }

        /**
         * Whether a slice of this shard is not read yet. The supplier does not keep this context reachable.
         */
        public BooleanSupplier hasUnfinishedSlices() {
            AtomicInteger unfinished = unfinishedSlices;
            return () -> unfinished.get() > 0;
        }

        /**
         * Convert a {@link QueryBuilder} into a real {@link Query lucene query}.
         */
        public abstract Query toQuery(QueryBuilder queryBuilder);

        /**
         * A {@link Query lucene query} for the documents that have a value for {@code fieldName}. Unlike {@link #toQuery}
         * it leaves the state of the shard's search context alone, so drivers can call it while they run.
         */
        public abstract Query existsQuery(String fieldName);

        public abstract IndexSettings indexSettings();

        public abstract MappingLookup mappingLookup();

        /**
         * Tuning parameter for deciding when to use the "merge" stored field loader.
         * Think of it as "how similar to a sequential block of documents do I have to
         * be before I'll use the merge reader?" So a value of {@code 1} means I have to
         * be <strong>exactly</strong> a sequential block, like {@code 0, 1, 2, 3, .. 1299, 1300}.
         * A value of {@code .2} means we'll use the sequential reader even if we only
         * need one in ten documents.
         */
        public abstract double storedFieldsSequentialProportion();

        /**
         * Returns {@code true} if {@code name} is a concrete mapped field in this shard's
         * index — including index-level runtime fields and dynamically-resolved sub-fields of
         * {@link MetadataFieldMapper} instances, but excluding dynamically-resolved sub-keys of
         * {@code flattened} fields. Those sub-keys appear in Lucene's field infos even though they
         * are absent from the mapping, and counting them with an EXISTS query would inflate
         * aggregation results when field types differ across indices.
         * <p>
         * The default implementation uses the mapping lookup alone. {@link DefaultShardContext}
         * overrides this to also respect query-time runtime fields and {@code allowedFields}.
         */
        public boolean isMappedField(String name) {
            MappingLookup lookup = mappingLookup();
            if (lookup.getFullNameToFieldType().containsKey(name)) {
                return true;
            }
            int dotIndex = name.indexOf('.');
            if (dotIndex > 0) {
                return lookup.getMapper(name.substring(0, dotIndex)) instanceof MetadataFieldMapper metaMapper
                    && metaMapper.fieldType() instanceof DynamicFieldType dft
                    && dft.getChildFieldType(name.substring(dotIndex + 1)) != null;
            }
            return false;
        }

        public boolean isExtractableMappedField(String name) {
            return isMappedField(name) && mappingLookup().nestedLookup().hasNestedParent(name) == false;
        }
    }

    private final Configuration configuration;

    private final IndexedByShardId<? extends ShardContext> shardContexts;

    private final PlannerSettings plannerSettings;

    private final LongSupplier directoryBytesRead;

    private final QueryWarnings singleValueQueryWarnings;

    public EsPhysicalOperationProviders(
        FoldContext foldContext,
        Configuration configuration,
        IndexedByShardId<? extends ShardContext> shardContexts,
        AnalysisRegistry analysisRegistry,
        PlannerSettings plannerSettings,
        LongSupplier directoryBytesRead,
        QueryWarnings singleValueQueryWarnings
    ) {
        super(foldContext, analysisRegistry);
        this.configuration = configuration;
        this.shardContexts = shardContexts;
        this.plannerSettings = plannerSettings;
        this.directoryBytesRead = directoryBytesRead;
        this.singleValueQueryWarnings = singleValueQueryWarnings;
    }

    @Override
    public final PhysicalOperation fieldExtractPhysicalOperation(
        FieldExtractExec fieldExtractExec,
        PhysicalOperation source,
        LocalExecutionPlannerContext context
    ) {
        Layout.Builder layout = source.layout.builder();
        var sourceAttr = fieldExtractExec.sourceAttribute();
        int docChannel = source.layout.get(sourceAttr.id()).channel();
        for (Attribute attr : fieldExtractExec.attributesToExtract()) {
            layout.append(attr);
        }
        var fields = extractFields(fieldExtractExec);
        int docSequenceThreshold = context.queryPragmas()
            .docSequenceBytesRefFieldThreshold(plannerSettings.docSequenceBytesRefFieldThreshold());
        return source.with(valuesSourceReader(fields, docChannel, docSequenceThreshold), layout.build());
    }

    /**
     * Loads {@code attributes} for the documents in channel {@code docChannel}, outside a plan, the way
     * {@link #fieldExtractPhysicalOperation} loads them without an extraction preference. The fetch phase loads the
     * fetched columns of the documents a fetch request names with it.
     */
    public ValuesSourceReaderOperator.Factory valuesSourceReader(List<Attribute> attributes, int docChannel) {
        var fields = extractFields(attributes, attr -> MappedFieldType.FieldExtractPreference.NONE, Set.of());
        return valuesSourceReader(fields, docChannel, plannerSettings.docSequenceBytesRefFieldThreshold());
    }

    private ValuesSourceReaderOperator.Factory valuesSourceReader(
        List<ValuesSourceReaderOperator.FieldInfo> fields,
        int docChannel,
        int docSequenceThreshold
    ) {
        return valuesSourceReader(fields, docChannel, docSequenceThreshold, plannerSettings.valuesLoadingJumboSize());
    }

    private ValuesSourceReaderOperator.Factory valuesSourceReader(
        List<ValuesSourceReaderOperator.FieldInfo> fields,
        int docChannel,
        int docSequenceThreshold,
        ByteSizeValue jumboSize
    ) {
        IndexedByShardId<ValuesSourceReaderOperator.ShardContext> readers = shardContexts.map(
            s -> new ValuesSourceReaderOperator.ShardContext(
                s.searcher().getIndexReader(),
                s::newSourceLoader,
                s.storedFieldsSequentialProportion()
            )
        );
        return new ValuesSourceReaderOperator.Factory(
            jumboSize,
            fields,
            readers,
            fields.size() <= plannerSettings.reuseColumnLoadersThreshold(),
            docChannel,
            plannerSettings.sourceReservationFactor(),
            docSequenceThreshold,
            directoryBytesRead
        );
    }

    @Override
    public PhysicalOperation readDimsPhysicalOperation(
        ReadDimsExec readDimsExec,
        PhysicalOperation source,
        LocalExecutionPlannerContext context
    ) {
        var fields = extractFields(readDimsExec, readDimsExec.dims(), f -> readDimsExec.fieldExtractPreference());
        IndexedByShardId<ValuesSourceReaderOperator.ShardContext> readers = shardContexts.map(
            s -> new ValuesSourceReaderOperator.ShardContext(
                s.searcher().getIndexReader(),
                s::newSourceLoader,
                s.storedFieldsSequentialProportion()
            )
        );
        ValuesSourceReaderOperator.Factory valuesSourceReader = new ValuesSourceReaderOperator.Factory(
            ByteSizeValue.ofBytes(Long.MAX_VALUE), // aggs are chunked already
            fields,
            readers,
            readDimsExec.dims().size() <= plannerSettings.reuseColumnLoadersThreshold(),
            0, // delegate a single doc-block to the reader
            plannerSettings.sourceReservationFactor(),
            context.queryPragmas().docSequenceBytesRefFieldThreshold(plannerSettings.docSequenceBytesRefFieldThreshold()),
            directoryBytesRead
        );
        int docChannel = source.layout.get(readDimsExec.docAttribute().id()).channel();
        int tsidChannel = source.layout.get(readDimsExec.tsidAttribute().id()).channel();
        Layout.Builder layout = source.layout.builder();
        for (Attribute attr : readDimsExec.dims()) {
            layout.append(attr);
        }
        return source.with(new ReadDimsOperator.Factory(valuesSourceReader, docChannel, tsidChannel), layout.build());
    }

    private static String getFieldName(Attribute attr) {
        // Do not use the field attribute name, this can deviate from the field name for union types.
        return attr instanceof FieldAttribute fa ? fa.fieldName().string() : attr.name();
    }

    private ValuesSourceReaderOperator.LoaderAndConverter blockLoaderAndConverter(
        DriverContext driverContext,
        int shardId,
        Attribute attr,
        MappedFieldType.FieldExtractPreference fieldExtractPreference,
        @Nullable UnmappedFields.Walk unmappedFieldsWalk
    ) {
        DefaultShardContext shardContext = ((DefaultShardContext) shardContexts.get(shardId)).withSourceWalk(unmappedFieldsWalk);
        if (attr instanceof UnmappedFieldsAttribute) {
            return ValuesSourceReaderOperator.load(shardContext.ctx.unmappedFields().allFieldsBlockLoader(unmappedFieldsWalk));
        }

        // Apply any block loader function if present

        BlockLoaderFunctionConfig functionConfig = null;
        BlockLoaderWarnings warnings = new BlockLoaderWarnings(driverContext, attr.source());
        String fieldName = getFieldName(attr);
        if (attr instanceof TimeSeriesMetadataAttribute timeSeriesMetadataAttribute) {
            functionConfig = new BlockLoaderFunctionConfig.TimeSeriesMetadata(false, timeSeriesMetadataAttribute.excludedFields());
            fieldName = SourceFieldMapper.NAME;
        } else if (attr instanceof TemporalityAttribute) {
            return resolveTemporalitySource(shardContext, warnings, fieldExtractPreference);
        } else if (attr instanceof FieldAttribute fieldAttr && fieldAttr.field() instanceof FunctionEsField functionEsField) {
            functionConfig = functionEsField.functionConfig();
        }
        boolean isUnsupported = attr.dataType() == DataType.UNSUPPORTED;
        UnionTypeEsField unionTypes = findUnionTypes(attr);
        if ((unionTypes != null || DataType.isString(attr.dataType()) == false) && shardContext.readsKey(fieldName)) {
            // A key is a keyword: a column of another type reads it through a cast, and where indices map the name with different
            // types, through the cast the query settles them with
            BlockLoader keys = shardContext.blockLoader(
                fieldName,
                false,
                fieldExtractPreference,
                null,
                warnings,
                plannerSettings.blockLoaderSizeOrdinals(),
                plannerSettings.blockLoaderSizeScript()
            );
            ReferenceAttribute keyword = new ReferenceAttribute(attr.source(), fieldName, DataType.KEYWORD);
            AbstractConvertFunction cast = unionTypes == null
                ? EsqlDataTypeConverter.castFromKeyword(attr.dataType(), keyword, configuration)
                : keywordConversion(unionTypes, keyword);
            return cast == null
                ? ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS
                : ValuesSourceReaderOperator.loadAndConvert(keys, new TypeConverter((EsqlScalarFunction) cast));
        }
        if (unionTypes == null && attr.dataType() != DataType.KEYWORD && shardContext.readsFromSource(fieldName)) {
            // A field read from _source is read as a keyword: a column of another type reads it only through a conversion
            return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
        }
        if (unionTypes == null) {
            BlockLoader blockLoader = shardContext.blockLoader(
                fieldName,
                isUnsupported,
                fieldExtractPreference,
                functionConfig,
                warnings,
                plannerSettings.blockLoaderSizeOrdinals(),
                plannerSettings.blockLoaderSizeScript()
            );
            return ValuesSourceReaderOperator.load(blockLoader);
        }
        Expression conversion = conversionFor(unionTypes, shardContext, fieldName);
        if (conversion == null) {
            Expression potentiallyUnmapped = unionTypes.getUnmappedConversionExpression();
            // The conversion reads the field as its first argument. Conversions with other arguments, like TO_LONG(field, 16), are not
            // an AbstractConvertFunction, but they have to load the unmapped field too.
            if (potentiallyUnmapped == null || !(potentiallyUnmapped.children().get(0) instanceof Attribute unmappedField)) {
                return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
            }
            fieldName = getFieldName(unmappedField);
            conversion = potentiallyUnmapped;
        }
        if (conversion instanceof BlockLoaderExpression ble) {
            BlockLoaderExpression.PushedBlockLoaderExpression e = ble.tryPushToFieldLoading(SearchStats.EMPTY);
            if (e != null) {
                return ValuesSourceReaderOperator.load(
                    shardContext.blockLoader(
                        fieldName,
                        isUnsupported,
                        fieldExtractPreference,
                        e.config(),
                        warnings,
                        plannerSettings.blockLoaderSizeOrdinals(),
                        plannerSettings.blockLoaderSizeScript()
                    )
                );
            }
        }
        BlockLoader blockLoader = shardContext.blockLoader(
            fieldName,
            isUnsupported,
            fieldExtractPreference,
            functionConfig,
            warnings,
            plannerSettings.blockLoaderSizeOrdinals(),
            plannerSettings.blockLoaderSizeScript()
        );
        return ValuesSourceReaderOperator.loadAndConvert(blockLoader, new TypeConverter((EsqlScalarFunction) conversion));
    }

    private ValuesSourceReaderOperator.LoaderAndConverter resolveTemporalitySource(
        DefaultShardContext shardContext,
        BlockLoaderWarnings warnings,
        MappedFieldType.FieldExtractPreference fieldExtractPreference
    ) {
        Settings indexSettings = shardContext.indexSettings().getSettings();
        String temporalityFieldName = IndexSettings.TIME_SERIES_TEMPORALITY_FIELD.get(indexSettings);
        if (temporalityFieldName == null || temporalityFieldName.isEmpty()) {
            // index does not have a temporality field configured, return constant nulls
            return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
        }
        MappedFieldType temporalityFieldType = shardContext.fieldType(temporalityFieldName);
        if (temporalityFieldType == null) {
            // configured field does not exist in this index, return constant nulls
            return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
        }
        if (KeywordFieldMapper.CONTENT_TYPE.equals(temporalityFieldType.typeName()) == false) {
            warnings.registerException(
                IllegalArgumentException.class,
                "configured temporality field ["
                    + temporalityFieldName
                    + "] has type ["
                    + temporalityFieldType.typeName()
                    + "], expected ["
                    + KeywordFieldMapper.CONTENT_TYPE
                    + "]; assuming default temporality for all values"
            );
            return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
        }
        if (temporalityFieldType.isDimension() == false) {
            warnings.registerException(
                IllegalArgumentException.class,
                "configured temporality field ["
                    + temporalityFieldName
                    + "] must be a time-series dimension; assuming default temporality for all values"
            );
            return ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS;
        }
        return ValuesSourceReaderOperator.load(
            shardContext.blockLoader(
                temporalityFieldName,
                false,
                fieldExtractPreference,
                null,
                warnings,
                plannerSettings.blockLoaderSizeOrdinals(),
                plannerSettings.blockLoaderSizeScript()
            )
        );
    }

    /** The conversion {@code unionTypes} applies to {@code fieldName} on the shard of {@code shardContext}, or {@code null}. */
    private static @Nullable Expression conversionFor(UnionTypeEsField unionTypes, DefaultShardContext shardContext, String fieldName) {
        return switch (unionTypes) {
            case CompactMultiTypeEsField compact -> {
                MappedFieldType mft = shardContext.fieldType(fieldName);
                // Match what field_caps reports on the coordinator: family type (e.g., constant_keyword -> keyword) rather than the
                // concrete mapper type, so the lookup key here aligns with how typeToConversionExpressions was keyed upstream.
                yield mft == null
                    ? null
                    : compact.getConversionExpressionForType(
                        EsqlDataTypeRegistry.INSTANCE.fromEs(mft.familyTypeName(), mft.getMetricType())
                    );
            }
            case MultiTypeEsField legacy -> {
                // Use the fully qualified name `cluster:index-name` because multiple types are resolved on coordinator with cluster prefix
                String indexName = shardContext.ctx.getFullyQualifiedIndex().getName();
                yield legacy.getConversionExpressionForIndex(indexName);
            }
        };
    }

    public static @Nullable UnionTypeEsField findUnionTypes(Attribute attr) {
        if (attr instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField unionTypeEsField) {
            return unionTypeEsField;
        }
        return null;
    }

    /**
     * The cast that {@code unionTypes} applies to each mapped type, applied to {@code keyword}, or {@code null} if it takes no
     * keyword.
     */
    private static @Nullable AbstractConvertFunction keywordConversion(UnionTypeEsField unionTypes, Expression keyword) {
        for (Expression conversion : unionTypes.getConversionExpressions()) {
            if (conversion instanceof AbstractConvertFunction convert && convert.supportedTypes().contains(DataType.KEYWORD)) {
                List<Expression> children = new ArrayList<>(convert.children());
                children.set(0, keyword);
                return (AbstractConvertFunction) convert.replaceChildren(children);
            }
        }
        return null;
    }

    public Function<org.elasticsearch.compute.lucene.ShardContext, List<LuceneSliceQueue.QueryAndTags>> querySupplier(
        QueryBuilder builder
    ) {
        QueryBuilder qb = builder == null ? QueryBuilders.matchAllQuery().boost(0.0f) : builder;
        return ctx -> List.of(new LuceneSliceQueue.QueryAndTags(shardContexts.get(ctx.index()).toQuery(qb), List.of()));
    }

    public Function<org.elasticsearch.compute.lucene.ShardContext, List<LuceneSliceQueue.QueryAndTags>> querySupplier(
        List<EsQueryExec.QueryBuilderAndTags> queryAndTagsFromEsQueryExec
    ) {
        return ctx -> queryAndTagsFromEsQueryExec.stream().map(queryBuilderAndTags -> {
            QueryBuilder qb = queryBuilderAndTags.query();
            return new LuceneSliceQueue.QueryAndTags(
                shardContexts.get(ctx.index()).toQuery(qb == null ? QueryBuilders.matchAllQuery().boost(0.0f) : qb),
                queryBuilderAndTags.tags()
            );
        }).toList();
    }

    /**
     * An expression a pass evaluates: how to evaluate it, the fields it reads, in the order the evaluator expects them, and whether it
     * also reads the doc ids, as the Lucene query of a full-text function does.
     */
    private record PassExpression(ExpressionEvaluator.Factory evaluator, List<String> fields, boolean readsDocs) {}

    /**
     * The pass a source runs over the docs its Lucene query matches: it evaluates the residual filter, if the source has one, on each
     * batch of docs and loads the carried columns for the docs that pass. Every driver builds its own pass, with its own evaluators
     * and column readers.
     */
    private PassSource passSource(EsQueryExec esQueryExec, LocalExecutionPlannerContext context) {
        QueryBuilder queryBuilder = esQueryExec.query();
        List<FieldAttribute> carriedColumns = esQueryExec.carriedColumns();
        // One stage for each conjunct, the ones that read fewer fields first, so a field a later conjunct reads is loaded only for the docs
        // the earlier ones kept. The result is the same: a doc passes only when every conjunct is a single true value. A conjunct is
        // evaluated only for the docs the earlier ones kept, so it can raise fewer warnings than a separate filter, which evaluates every
        // conjunct for every doc its source emits, but never more.
        Expression residual = esQueryExec.residualFilter();
        List<Expression> conjuncts = new ArrayList<>();
        List<PassNested> nested = new ArrayList<>();
        for (Expression conjunct : residual == null ? List.<Expression>of() : Predicates.splitAnd(residual)) {
            if (nestedPredicate(conjunct) != null) {
                nested.add(passNested(conjunct, context));
            } else {
                conjuncts.add(conjunct);
            }
        }
        conjuncts.sort(Comparator.comparingInt(conjunct -> conjunct.references().size()));
        Set<String> nullsFiltered = nullsFilteredFieldsAfterSourceQueries(
            List.of(new EsQueryExec.QueryBuilderAndTags(queryBuilder, List.of()))
        );
        Map<String, Operator.OperatorFactory> readers = new HashMap<>();
        List<PassExpression> conjunctStages = new ArrayList<>();
        for (Expression conjunct : conjuncts) {
            conjunctStages.add(passExpression(conjunct, readers, nullsFiltered, context));
        }
        List<String> carriedNames = new ArrayList<>(carriedColumns.size());
        for (FieldAttribute attribute : carriedColumns) {
            carriedNames.add(registerReader(attribute, readers, nullsFiltered));
        }
        List<ElementType> carriedTypes = carriedColumns.stream()
            .map(attribute -> PlannerUtils.toElementType(attribute.dataType(), MappedFieldType.FieldExtractPreference.NONE))
            .toList();
        return new PassSource((driverContext, shardIndex) -> {
            DocColumns reader = new ReaderDocColumns(driverContext, shardIndex, readers);
            PassStage[] stages = new PassStage[conjunctStages.size()];
            for (int i = 0; i < stages.length; i++) {
                PassExpression conjunct = conjunctStages.get(i);
                stages[i] = new ExpressionStage(conjunct.evaluator().get(driverContext), conjunct.fields(), conjunct.readsDocs());
            }
            PassStage[] all = new PassStage[stages.length + nested.size()];
            System.arraycopy(stages, 0, all, 0, stages.length);
            for (int i = 0; i < nested.size(); i++) {
                all[stages.length + i] = nested.get(i).onShard(shardIndex).stage(driverContext, shardIndex);
            }
            return new SourcePass(new AndStage(all), reader, carriedNames, carriedTypes);
        }, SOURCE_PASS_WINDOW_SIZE, residual == null ? "no residual filter" : residual.toString());
    }

    /** The predicate when {@code conjunct} is a {@code NESTED_ANY} or its negation, which a pass runs over the child documents. */
    private static NestedPredicate nestedPredicate(Expression conjunct) {
        if (conjunct instanceof NestedPredicate predicate) {
            return predicate;
        }
        return conjunct instanceof Not not && not.field() instanceof NestedPredicate predicate ? predicate : null;
    }

    /**
     * A {@code NESTED_ANY} conjunct a pass runs over the child documents of each parent: how to evaluate what its Lucene child filter
     * does not cover, if anything, and the readers of the child fields that expression reads.
     */
    private final class PassNested {
        private final NestedPredicate predicate;
        private final boolean negated;
        @Nullable
        private final ExpressionEvaluator.Factory body;
        private final Map<String, Operator.OperatorFactory> readers;
        private final Map<Integer, NestedShard> shards = new ConcurrentHashMap<>();

        private PassNested(
            NestedPredicate predicate,
            boolean negated,
            @Nullable ExpressionEvaluator.Factory body,
            Map<String, Operator.OperatorFactory> readers
        ) {
            this.predicate = predicate;
            this.negated = negated;
            this.body = body;
            this.readers = readers;
        }

        /** The shard's child weight and parent filters, built once for the drivers that read the shard. */
        NestedShard onShard(int shardIndex) {
            return shards.computeIfAbsent(shardIndex, index -> {
                ShardContext shard = shardContexts.get(index);
                if (shard instanceof DefaultShardContext defaultShard) {
                    return onShard(defaultShard, defaultShard.executionContext());
                }
                throw new IllegalStateException("NESTED_ANY needs a shard to build its child query");
            });
        }

        private NestedShard onShard(ShardContext shard, SearchExecutionContext searchContext) {
            NestedObjectMapper mapper = searchContext.nestedLookup().getNestedMappers().get(predicate.path());
            if (mapper == null) {
                return new NestedShard(this, null, null, leaf -> null);
            }
            BitSetProducer parents = searchContext.bitsetFilter(newNonNestedFilter(searchContext.indexVersionCreated()));
            BitSetProducer children = searchContext.bitsetFilter(mapper.nestedTypeFilter());
            try {
                Weight childWeight = null;
                if (predicate.childFilter() != null) {
                    IndexSearcher searcher = shard.searcher();
                    Query childQuery = predicate.childQuery(searchContext);
                    childWeight = searcher.createWeight(searcher.rewrite(childQuery), ScoreMode.COMPLETE_NO_SCORES, 1f);
                }
                return new NestedShard(this, childWeight, parents, children);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /**
     * A {@link PassNested} on one shard. A shard that does not map the path has no children, and its parents are every doc it reads.
     * The child query is built inside the nested scope and never through {@link ShardContext#toQuery}, which hides nested docs.
     */
    private record NestedShard(PassNested nested, @Nullable Weight childWeight, @Nullable BitSetProducer parents, BitSetProducer children) {
        PassStage stage(DriverContext driverContext, int shardIndex) {
            List<PassStage> childStages = new ArrayList<>();
            if (childWeight != null) {
                childStages.add(NativeStage.of(childWeight));
            }
            if (nested.body != null) {
                ExpressionEvaluator body = nested.body.get(driverContext);
                List<String> fields = nested.predicate.fieldNames();
                childStages.add(nested.negated ? ExpressionStage.keepingUnknown(body, fields) : new ExpressionStage(body, fields));
            }
            PassStage childStage = switch (childStages.size()) {
                case 0 -> null;
                case 1 -> childStages.getFirst();
                default -> new AndStage(childStages.toArray(PassStage[]::new));
            };
            return new NestedAnyStage(
                parents,
                children,
                childStage,
                new ReaderDocColumns(driverContext, shardIndex, nested.readers),
                SOURCE_PASS_CHILD_WINDOW_SIZE,
                nested.negated,
                driverContext::checkForEarlyTermination
            );
        }
    }

    private PassNested passNested(Expression conjunct, LocalExecutionPlannerContext context) {
        NestedPredicate predicate = nestedPredicate(conjunct);
        ExpressionEvaluator.Factory body = null;
        if (Literal.TRUE.equals(predicate.body()) == false) {
            Layout layout = new Layout.Builder().append(predicate.inputs()).build();
            body = EvalMapper.toEvaluator(
                context.foldCtx(),
                predicate.body(),
                layout,
                shardContexts,
                context.analysisRegistry(),
                context.plannerSettings()
            );
        }
        List<DataType> types = predicate.inputs().stream().map(Attribute::dataType).toList();
        Map<String, Operator.OperatorFactory> readers = NestedChildren.columnReaders(
            shardContexts,
            predicate.path(),
            predicate.relativePaths(),
            types,
            predicate.inputs().stream().map(EsPhysicalOperationProviders::findUnionTypes).toList(),
            plannerSettings,
            predicate.configuration()
        );
        boolean negated = conjunct instanceof Not;
        if (negated && predicate.childFilter() != null) {
            throw new IllegalStateException("a negated NESTED_ANY keeps its whole body, but has a child filter: " + predicate);
        }
        return new PassNested(predicate, negated, body, readers);
    }

    /** Registers, once, the reader that loads {@code attribute} for a pass, and returns the name the pass asks for it by. */
    private String registerReader(Attribute attribute, Map<String, Operator.OperatorFactory> readers, Set<String> nullsFiltered) {
        var fieldInfos = extractFields(List.of(attribute), attr -> MappedFieldType.FieldExtractPreference.NONE, nullsFiltered);
        String name = fieldInfos.get(0).name();
        readers.computeIfAbsent(
            name,
            ignored -> valuesSourceReader(
                fieldInfos,
                0,
                plannerSettings.docSequenceBytesRefFieldThreshold(),
                ByteSizeValue.ofBytes(Long.MAX_VALUE)
            )
        );
        return name;
    }

    /** Builds the evaluator of {@code expression} over the fields it reads, and registers a reader for each of those fields. */
    private PassExpression passExpression(
        Expression expression,
        Map<String, Operator.OperatorFactory> readers,
        Set<String> nullsFiltered,
        LocalExecutionPlannerContext context
    ) {
        Layout.Builder layout = new Layout.Builder();
        List<Attribute> attributes = new ArrayList<>(expression.references());
        for (Attribute attribute : attributes) {
            layout.append(attribute);
        }
        ExpressionEvaluator.Factory evaluatorFactory = EvalMapper.toEvaluator(
            context.foldCtx(),
            expression,
            layout.build(),
            shardContexts,
            context.analysisRegistry(),
            context.plannerSettings()
        );
        List<String> fieldNames = new ArrayList<>();
        for (Attribute attribute : attributes) {
            fieldNames.add(registerReader(attribute, readers, nullsFiltered));
        }
        return new PassExpression(evaluatorFactory, fieldNames, expression.anyMatch(FullTextFunction.class::isInstance));
    }

    /**
     * Like {@link #querySupplier(QueryBuilder)} but skips shards where {@code fieldName} is not
     * extractable. Flattened fields store terms for their sub-keys in Lucene even though those
     * sub-keys are absent from the real mapping; nested subfields are in the mapping but
     * {@link org.elasticsearch.xpack.esql.session.IndexResolver} applies {@code -nested} on the
     * field-caps request, and {@code include_in_root} copies their values onto the parent
     * document. A plain EXISTS query would therefore inflate field-level COUNT results. Wildcard
     * ({@code "*"}) means COUNT(*) — count every document — so no per-field guard is applied in
     * that case.
     */
    public Function<org.elasticsearch.compute.lucene.ShardContext, List<LuceneSliceQueue.QueryAndTags>> querySupplierForField(
        QueryBuilder builder,
        String fieldName
    ) {
        Function<org.elasticsearch.compute.lucene.ShardContext, List<LuceneSliceQueue.QueryAndTags>> innerFn = querySupplier(builder);
        if ("*".equals(fieldName)) {
            return innerFn;
        }
        return ctx -> {
            if (shardContexts.get(ctx.index()).isExtractableMappedField(fieldName) == false) {
                return List.of();
            }
            return innerFn.apply(ctx);
        };
    }

    @Override
    public final PhysicalOperation sourcePhysicalOperation(EsQueryExec esQueryExec, LocalExecutionPlannerContext context) {
        final LuceneOperator.Factory luceneFactory;
        logger.trace("Query Exec is {}", esQueryExec);

        List<Sort> sorts = esQueryExec.sorts();
        if (esQueryExec.runsPass() && ((sorts != null && sorts.isEmpty() == false) || esQueryExec.indexMode().isTsdb())) {
            throw new IllegalStateException("a source that runs a pass cannot sort or read a time series: " + esQueryExec);
        }
        assert esQueryExec.estimatedRowSize() != null : "estimated row size not initialized";
        int rowEstimatedSize = esQueryExec.estimatedRowSize();
        int limit = esQueryExec.limit() != null ? (Integer) esQueryExec.limit().fold(context.foldCtx()) : NO_LIMIT;
        boolean scoring = esQueryExec.hasScoring();
        int taskConcurrency = context.queryPragmas().taskConcurrency(context.settings());
        if (context.timeSeries()) {
            // Time-series aggregation is CPU-bound and cache-sensitive; cap concurrency at the number of processors.
            taskConcurrency = Math.min(taskConcurrency, Math.max(EsExecutors.allocatedProcessors(context.settings()), 2));
        }
        if (sorts != null && sorts.isEmpty() == false) {
            List<SortBuilder<?>> sortBuilders = new ArrayList<>(sorts.size());
            long estimatedPerRowSortSize = 0;
            for (Sort sort : sorts) {
                sortBuilders.add(sort.sortBuilder());
                estimatedPerRowSortSize += EstimatesRowSize.estimateSize(sort.resulType());
            }
            /*
             * In the worst case Lucene's TopN keeps each value in memory twice. Once
             * for the actual sort and once for the top doc. In the best case they share
             * references to the same underlying data, but we're being a bit paranoid here.
             */
            estimatedPerRowSortSize *= 2;
            // LuceneTopNSourceOperator does not support QueryAndTags, if there are multiple queries or if the single query has tags,
            // UnsupportedOperationException will be thrown by esQueryExec.query()
            luceneFactory = new LuceneTopNSourceOperator.Factory(
                shardContexts,
                querySupplier(esQueryExec.query()),
                context.queryPragmas().dataPartitioning(plannerSettings.defaultDataPartitioning()),
                LuceneTopNSourceOperator.autoStrategy(
                    sortBuilders,
                    scoring,
                    context.queryPragmas().minDocsPerSlice(LuceneSliceQueue.MIN_DOCS_PER_SLICE)
                ),
                taskConcurrency,
                context.pageSize(esQueryExec, rowEstimatedSize),
                limit,
                sortBuilders,
                estimatedPerRowSortSize,
                scoring,
                directoryBytesRead,
                singleValueQueryWarnings,
                context.sortBound()
            );
        } else if (esQueryExec.indexMode().isTsdb()) {
            luceneFactory = new TimeSeriesSourceOperator.Factory(
                shardContexts,
                querySupplier(esQueryExec.queryBuilderAndTags()),
                context.queryPragmas().dataPartitioning(plannerSettings.defaultDataPartitioning()),
                context.queryPragmas().docsThresholdForAutoPartitioning(plannerSettings.docsThresholdForAutoPartitioning()),
                taskConcurrency,
                context.pageSize(esQueryExec, rowEstimatedSize),
                limit,
                directoryBytesRead,
                singleValueQueryWarnings
            );
        } else {
            // A no-limit scan (e.g. STATS) visits every matching doc, so it shares the cost-threshold rule with count and
            // TopN: cheap -> SEGMENT, scan-heavy -> DOC (implicit-limit stays SHARD; time-series keeps its own strategy).
            long minCostForDoc = context.queryPragmas().minDocsPerSlice(LuceneSliceQueue.MIN_DOCS_PER_SLICE);
            var autoStrategy = context.timeSeries()
                ? context.autoPartitioningStrategy()
                : LuceneSourceOperator.Factory.autoStrategy(minCostForDoc);
            luceneFactory = new LuceneSourceOperator.Factory(
                shardContexts,
                querySupplier(esQueryExec.queryBuilderAndTags()),
                context.queryPragmas().dataPartitioning(plannerSettings.defaultDataPartitioning()),
                autoStrategy,
                context.queryPragmas().docsThresholdForAutoPartitioning(plannerSettings.docsThresholdForAutoPartitioning()),
                taskConcurrency,
                context.pageSize(esQueryExec, rowEstimatedSize),
                limit,
                scoring,
                directoryBytesRead,
                context.queryPragmas().minDocsPerSlice(LuceneSliceQueue.MIN_DOCS_PER_SLICE),
                singleValueQueryWarnings,
                planMinCompetitive(context.luceneMinCompetitivePilot().get())
            );
            if (esQueryExec.runsPass()) {
                ((LuceneSourceOperator.Factory) luceneFactory).runPass(passSource(esQueryExec, context));
            }
        }
        Layout.Builder layout = new Layout.Builder();
        layout.append(esQueryExec.output());
        int instanceCount = Math.max(1, luceneFactory.taskConcurrency());
        context.driverParallelism(new DriverParallelism(DriverParallelism.Type.DATA_PARALLELISM, instanceCount));
        return PhysicalOperation.fromSource(luceneFactory, layout.build());
    }

    List<ValuesSourceReaderOperator.FieldInfo> extractFields(FieldExtractExec fieldExtractExec) {
        return extractFields(fieldExtractExec, fieldExtractExec.attributesToExtract(), fieldExtractExec::fieldExtractPreference);
    }

    List<ValuesSourceReaderOperator.FieldInfo> extractFields(
        PhysicalPlan planForNullsFilter,
        List<Attribute> attributes,
        Function<Attribute, MappedFieldType.FieldExtractPreference> fieldExtractPreference
    ) {
        Set<String> nullsFilteredFields = new HashSet<>();
        planForNullsFilter.forEachDown(
            EsQueryExec.class,
            queryExec -> nullsFilteredFields.addAll(nullsFilteredFieldsAfterSourceQueries(queryExec.queryBuilderAndTags()))
        );
        return extractFields(attributes, fieldExtractPreference, nullsFilteredFields);
    }

    /**
     * @param nullsFilteredFields the fields whose nulls a query of the plan filtered out already
     */
    private List<ValuesSourceReaderOperator.FieldInfo> extractFields(
        List<Attribute> attributes,
        Function<Attribute, MappedFieldType.FieldExtractPreference> fieldExtractPreference,
        Set<String> nullsFilteredFields
    ) {
        List<ValuesSourceReaderOperator.FieldInfo> fieldInfos = new ArrayList<>(attributes.size());
        UnmappedFields.Walk unmappedFieldsWalk = unmappedFieldsWalk(attributes);
        for (Attribute attr : attributes) {
            DataType dataType = attr.dataType();
            var preference = fieldExtractPreference.apply(attr);
            ElementType elementType = PlannerUtils.toElementType(dataType, preference);
            // Called concurrently by every driver on this node, on the attributes of the plan they share (see BuildLoader)
            ValuesSourceReaderOperator.BuildLoader buildLoader = (driverContext, s) -> blockLoaderAndConverter(
                driverContext,
                s,
                attr,
                preference,
                unmappedFieldsWalk
            );
            String fieldName = getFieldName(attr);
            boolean nullsFiltered = nullsFilteredFields.contains(fieldName);
            fieldInfos.add(new ValuesSourceReaderOperator.FieldInfo(fieldName, elementType, nullsFiltered, buildLoader));
        }
        return fieldInfos;
    }

    /**
     * The walk that reads, in one pass over a document, the fields among {@code attributes} that may be unmapped and the
     * {@code _unmapped_fields} column, or {@code null} if there are none.
     */
    @Nullable
    private UnmappedFields.Walk unmappedFieldsWalk(List<Attribute> attributes) {
        Set<String> names = new HashSet<>();
        UnmappedFieldsPattern pattern = null;
        for (Attribute attr : attributes) {
            if (attr instanceof FieldAttribute fa) {
                PlannerUtils.collectUnmappedFieldName(fa, names);
            } else if (attr instanceof UnmappedFieldsAttribute unmapped) {
                assert pattern == null : "more than one unmapped fields column in " + attributes;
                pattern = unmapped.pattern();
            }
        }
        if (names.isEmpty() && pattern == null) {
            return null;
        }
        return new UnmappedFields.Walk(names, pattern, plannerSettings.sourceReservationFactor());
    }

    private MinCompetitiveQuery.Factory planMinCompetitive(@Nullable LuceneMinCompetitiveTimestampTopN pilot) {
        if (pilot == null
            || SearchContextStats.fromShards(shardContexts.iterable()).hasDocValuesOrBKD(new FieldName(pilot.sortFieldName())) == false) {
            return null;
        }
        MinCompetitiveQuery.BuildMinCompetitiveQuery buildMinCompetitiveQuery = (ctx, page) -> {
            SearchExecutionContext executionContext = ((DefaultShardContext) ctx).ctx;
            EsMinCompetitiveQueries minCompetitiveQueries = new EsMinCompetitiveQueries(
                pilot.supplier(),
                pilot.sortFieldName(),
                pilot.sortFieldType(),
                executionContext,
                pilot.includeBound()
            );
            Query q = minCompetitiveQueries.buildMinCompetitiveQuery(page);
            return q.rewrite(executionContext.searcher());
        };
        return new MinCompetitiveQuery.Factory(pilot.supplier(), buildMinCompetitiveQuery);
    }

    /**
     * Returns the set of fields that are guaranteed to be dense after every query of an {@link EsQueryExec}.
     *
     * <p>An {@link EsQueryExec} can run several queries over the same shard, each one tagging the documents it matches
     * (for example {@code ROUND_TO} pushdown). The source operator emits the documents of all of them, so a field is only
     * dense if it is dense after <em>each</em> query. A single slice such as {@code exists(f)} says nothing about a sibling
     * slice like {@code must_not(exists(f))}, which matches exactly the documents that have no value for {@code f}.
     */
    static Set<String> nullsFilteredFieldsAfterSourceQueries(List<EsQueryExec.QueryBuilderAndTags> queries) {
        Set<String> denseInAll = null;
        for (EsQueryExec.QueryBuilderAndTags queryAndTags : queries) {
            // A missing query matches every document, so no field is known to be dense.
            Set<String> dense = queryAndTags.query() == null ? Set.of() : nullsFilteredFieldsAfterSourceQuery(queryAndTags.query());
            if (denseInAll == null) {
                denseInAll = new HashSet<>(dense);
            } else {
                denseInAll.retainAll(dense);
            }
            if (denseInAll.isEmpty()) {
                break;
            }
        }
        return denseInAll == null ? Set.of() : denseInAll;
    }

    /**
     * Returns the set of fields that are guaranteed to be dense after the source query.
     */
    static Set<String> nullsFilteredFieldsAfterSourceQuery(QueryBuilder sourceQuery) {
        return switch (sourceQuery) {
            case ExistsQueryBuilder q -> Set.of(q.fieldName());
            case TermQueryBuilder q -> Set.of(q.fieldName());
            case TermsQueryBuilder q -> Set.of(q.fieldName());
            case RangeQueryBuilder q -> Set.of(q.fieldName());
            case ConstantScoreQueryBuilder q -> nullsFilteredFieldsAfterSourceQuery(q.innerQuery());
            // TODO: support SingleValueQuery
            case BoolQueryBuilder q -> {
                final Set<String> fields = new HashSet<>();
                for (List<QueryBuilder> clauses : List.of(q.must(), q.filter())) {
                    for (QueryBuilder c : clauses) {
                        fields.addAll(nullsFilteredFieldsAfterSourceQuery(c));
                    }
                }
                // safe to ignore must_not and should clauses
                yield fields;
            }
            default -> Set.of();
        };
    }

    /**
     * Build a {@link SourceOperator.SourceOperatorFactory} that counts documents in the search index.
     */
    public LuceneCountOperator.Factory countSource(
        LocalExecutionPlannerContext context,
        Function<org.elasticsearch.compute.lucene.ShardContext, List<LuceneSliceQueue.QueryAndTags>> queryFunction,
        List<ElementType> tagTypes,
        Expression limit
    ) {
        return new LuceneCountOperator.Factory(
            shardContexts,
            queryFunction,
            context.queryPragmas().dataPartitioning(plannerSettings.defaultDataPartitioning()),
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            context.queryPragmas().taskConcurrency(context.settings()),
            tagTypes,
            limit == null ? NO_LIMIT : (Integer) limit.fold(context.foldCtx()),
            directoryBytesRead,
            context.queryPragmas().minDocsPerSlice(LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            singleValueQueryWarnings
        );
    }

    @Override
    public Operator.OperatorFactory timeSeriesAggregatorOperatorFactory(
        TimeSeriesAggregateExec ts,
        AggregatorMode aggregatorMode,
        List<GroupingAggregator.Factory> aggregatorFactories,
        List<BlockHash.GroupSpec> groupSpecs,
        LocalExecutionPlannerContext context,
        int maxPageSize,
        HashAggregationOperator.ParallelConfig parallelConfig
    ) {
        var pragmas = context.queryPragmas();
        int targetChunkRows = pragmas.timeSeriesTargetChunkRows(plannerSettings.timeSeriesTargetChunkRows());
        return new TimeSeriesAggregationOperator.Factory(
            ts.timeBucketRounding(context.foldCtx()),
            ts.timeBucket() != null && ts.timeBucket().dataType() == DataType.DATE_NANOS,
            groupSpecs,
            aggregatorMode,
            aggregatorFactories,
            context.pageSize(ts, ts.estimatedRowSize()),
            targetChunkRows,
            pragmas.partialAggregationEmitKeysThreshold(plannerSettings.partialEmitKeysThreshold()),
            parallelConfig
        );
    }

    public static class DefaultShardContext extends ShardContext {
        private final int index;

        /**
         * In production, this will be a {@link SearchContext}, but we don't want to drag that huge
         * dependency here.
         */
        private final Releasable releasable;
        private final SearchExecutionContext ctx;
        private final AliasFilter aliasFilter;
        private final String shardIdentifier;
        private final ShardSearchStats shardSearchStats;
        /** The walk of {@code _source} that the fields one extraction reads from it share, or {@code null} for a walk each. */
        @Nullable
        private final UnmappedFields.Walk sourceWalk;
        private final LongAdder rowsEmitted;

        public DefaultShardContext(int index, Releasable releasable, SearchExecutionContext ctx, AliasFilter aliasFilter) {
            this(index, releasable, ctx, aliasFilter, new LongAdder());
        }

        public DefaultShardContext(
            int index,
            Releasable releasable,
            SearchExecutionContext ctx,
            AliasFilter aliasFilter,
            LongAdder rowsEmitted
        ) {
            this.index = index;
            this.releasable = releasable;
            this.ctx = ctx;
            this.aliasFilter = aliasFilter;
            // Build the shardIdentifier once up front so we can reuse references to it in many places.
            this.shardIdentifier = this.ctx.getFullyQualifiedIndex().getName() + ":" + this.ctx.getShardId();
            this.shardSearchStats = ctx.stats();
            this.sourceWalk = null;
            this.rowsEmitted = rowsEmitted;
        }

        private DefaultShardContext(DefaultShardContext context, UnmappedFields.Walk sourceWalk) {
            this.index = context.index;
            this.releasable = context.releasable;
            this.ctx = context.ctx;
            this.aliasFilter = context.aliasFilter;
            this.shardIdentifier = context.shardIdentifier;
            this.shardSearchStats = context.shardSearchStats;
            this.sourceWalk = sourceWalk;
            this.rowsEmitted = context.rowsEmitted;
        }

        /** This context, reading the fields it reads from {@code _source} through {@code sourceWalk} when it reads them. */
        DefaultShardContext withSourceWalk(@Nullable UnmappedFields.Walk sourceWalk) {
            return sourceWalk == null ? this : new DefaultShardContext(this, sourceWalk);
        }

        /** The context this shard resolves field names with. */
        public SearchExecutionContext executionContext() {
            return ctx;
        }

        /**
         * Whether queries on this shard are restricted by an index alias filter. The filter is added when a query is built, so the
         * segments of {@link #executionContext()} still hold the documents it hides.
         */
        public boolean hasAliasFilter() {
            return aliasFilter != AliasFilter.EMPTY;
        }

        /** Whether this shard reads the field {@code name} from {@code _source}, as it maps no field and keeps no key of that name. */
        boolean readsFromSource(String name) {
            return ctx instanceof EsqlSearchExecutionContext esql && esql.readsFromSource(name);
        }

        /** Whether this shard reads the field {@code name} as the key of a {@code flattened} field, a {@code keyword}. */
        public boolean readsKey(String name) {
            return ctx instanceof EsqlSearchExecutionContext esql && esql.readsKey(name);
        }

        /**
         * Loads the {@code _source} of a hidden child document of a nested field: the object it was indexed from, taken from the
         * parent's {@code _source}. Child documents store no {@code _source}, so a child field without doc values reads it from
         * here. Takes the whole parent source, as a filter could drop objects and shift the others.
         */
        public SourceLoader newNestedChildSourceLoader() {
            return ctx.getMappingLookup().newNestedChildSourceLoader(ctx.getNestedDocuments());
        }

        /**
         * Whether each document's {@code _source} was filtered by the mapping's {@code includes} or {@code excludes} as it was
         * stored. Filtering drops the objects of a nested field that it empties, so the stored {@code _source} no longer tells
         * which of a parent's objects each child document was indexed from.
         */
        public boolean storesFilteredSource() {
            return ctx.getMappingLookup().storesFilteredSource();
        }

        /**
         * Reads the child field {@code name} with {@code loader}, as the type this shard maps it as, and converts it with the
         * conversion {@code unionTypes} holds for this shard, or gives nulls where it holds none.
         */
        public ValuesSourceReaderOperator.LoaderAndConverter convertedNestedChild(
            UnionTypeEsField unionTypes,
            String name,
            BlockLoader loader
        ) {
            Expression conversion = conversionFor(unionTypes, this, name);
            return conversion == null
                ? ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS
                : ValuesSourceReaderOperator.loadAndConvert(loader, new TypeConverter((EsqlScalarFunction) conversion));
        }

        /**
         * Reads the child field {@code name}, a key of a {@code flattened} field loaded as the keyword {@code keys}, as a top-level
         * column reads a key: through the cast to {@code type}, or through the one {@code unionTypes} holds where indices map the
         * name with different types, and as nulls where there is none.
         */
        public ValuesSourceReaderOperator.LoaderAndConverter convertedNestedKey(
            @Nullable UnionTypeEsField unionTypes,
            String name,
            DataType type,
            BlockLoader keys,
            Configuration configuration
        ) {
            ReferenceAttribute keyword = new ReferenceAttribute(
                org.elasticsearch.xpack.esql.core.tree.Source.EMPTY,
                name,
                DataType.KEYWORD
            );
            AbstractConvertFunction cast = unionTypes == null
                ? EsqlDataTypeConverter.castFromKeyword(type, keyword, configuration)
                : keywordConversion(unionTypes, keyword);
            return cast == null
                ? ValuesSourceReaderOperator.LOAD_CONSTANT_NULLS
                : ValuesSourceReaderOperator.loadAndConvert(keys, new TypeConverter((EsqlScalarFunction) cast));
        }

        /**
         * Loads a field under a nested object from the hidden child documents. A runtime field runs on the parent document and
         * reads the parent's {@code _source} through its mapper, as it does for a top-level field, rather than the
         * {@code _ignored_source} that synthetic source keeps.
         */
        public BlockLoader nestedChildBlockLoader(
            String name,
            Warnings warnings,
            ByteSizeValue blockLoaderSizeOrdinals,
            ByteSizeValue blockLoaderSizeScript
        ) {
            MappedFieldType fieldType = fieldType(name);
            if (fieldType == null) {
                return ConstantNull.INSTANCE;
            }
            boolean runtimeField = fieldType instanceof AbstractScriptFieldType;
            BlockLoader loader = fieldType.blockLoader(
                new EsqlBlockLoaderContext(
                    ctx,
                    MappedFieldType.FieldExtractPreference.NONE,
                    null,
                    warnings,
                    blockLoaderSizeOrdinals,
                    blockLoaderSizeScript
                ) {
                    @Override
                    public SearchLookup lookup() {
                        return runtimeField ? super.lookup().withoutOnlyMappedAsRuntimeField() : super.lookup();
                    }
                }
            );
            return loader == null ? ConstantNull.INSTANCE : loader;
        }

        @Override
        public int index() {
            return index;
        }

        @Override
        public IndexSearcher searcher() {
            return ctx.searcher();
        }

        @Override
        public boolean canPartitionByTsidPrefix() {
            return PartitionedDocValues.canPartitionByTsidPrefix(ctx.getIndexSettings().getIndexVersionCreated());
        }

        @Override
        public Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts) throws IOException {
            return SortBuilder.buildSort(sorts, ctx, false);
        }

        @Override
        public String shardIdentifier() {
            return shardIdentifier;
        }

        @Override
        public SourceLoader newSourceLoader(Set<String> sourcePaths) {
            var filter = buildSourceFilter(sourcePaths, ctx.getMappingLookup(), ctx.getIndexSettings());
            return ctx.newSourceLoader(filter, false);
        }

        static SourceFilter buildSourceFilter(Set<String> sourcePaths, MappingLookup mappingLookup, IndexSettings indexSettings) {
            var filter = sourcePaths != null ? new SourceFilter(sourcePaths.toArray(new String[0]), null) : null;
            // Apply vector exclusion logic similar to ShardGetService
            var fetchSourceContext = filter != null ? FetchSourceContext.of(true, null, filter.getIncludes(), filter.getExcludes()) : null;
            var result = maybeExcludeVectorFields(mappingLookup, indexSettings, fetchSourceContext, null);
            var vectorFilter = result.v2();
            if (vectorFilter != null) {
                var includes = filter != null ? filter.getIncludes() : new String[0];
                filter = new SourceFilter(includes, vectorFilter.getExcludes());
            }
            return filter;
        }

        @Override
        public Query toQuery(QueryBuilder queryBuilder) {
            Query query = ctx.toQuery(queryBuilder).query();
            if (ctx.nestedLookup() != NestedLookup.EMPTY && NestedHelper.mightMatchNestedDocs(query, ctx)) {
                // filter out nested documents
                query = new BooleanQuery.Builder().add(query, BooleanClause.Occur.MUST)
                    .add(newNonNestedFilter(ctx.indexVersionCreated()), BooleanClause.Occur.FILTER)
                    .build();
            }
            if (aliasFilter != AliasFilter.EMPTY) {
                Query filterQuery = ctx.toQuery(aliasFilter.getQueryBuilder()).query();
                query = new BooleanQuery.Builder().add(query, BooleanClause.Occur.MUST)
                    .add(filterQuery, BooleanClause.Occur.FILTER)
                    .build();
            }
            return query;
        }

        @Override
        public Query existsQuery(String fieldName) {
            MappedFieldType fieldType = fieldType(fieldName);
            return fieldType == null ? new MatchNoDocsQuery("unmapped field [" + fieldName + "]") : fieldType.existsQuery(ctx);
        }

        @Override
        public IndexSettings indexSettings() {
            return ctx.getIndexSettings();
        }

        @Override
        public MappingLookup mappingLookup() {
            return ctx.getMappingLookup();
        }

        @Override
        public BlockLoader blockLoader(
            String name,
            boolean asUnsupportedSource,
            MappedFieldType.FieldExtractPreference fieldExtractPreference,
            BlockLoaderFunctionConfig blockLoaderFunctionConfig,
            org.elasticsearch.index.mapper.blockloader.Warnings warnings,
            ByteSizeValue blockLoaderSizeOrdinals,
            ByteSizeValue blockLoaderSizeScript
        ) {
            if (asUnsupportedSource) {
                return ConstantNull.INSTANCE;
            }
            // Resolve the field type in a single pass. fieldType() (via the search execution context) applies field-level
            // security, resolves slice aliases (e.g. _slice -> _routing) and query-time runtime fields, and returns null for
            // fields absent from this context.
            MappedFieldType fieldType = fieldType(name);
            if (fieldType == null) {
                // the field does not exist in this context
                return ConstantNull.INSTANCE;
            }
            if (readsFromSource(name)) {
                // Neither LOAD nor LOAD_ALL fuses a function into loading a field read from _source, and its loader has nowhere to
                // put one - so catch it here rather than let it be dropped and surface as a wrong value much later.
                assert blockLoaderFunctionConfig == null
                    : "cannot fuse [" + blockLoaderFunctionConfig + "] into loading [" + name + "] from _source";
                UnmappedFields unmappedFields = ctx.unmappedFields();
                return sourceWalk != null && sourceWalk.reads(name)
                    ? unmappedFields.blockLoader(name, sourceWalk)
                    : unmappedFields.blockLoader(name);
            }
            // Exclude fields that field caps hides from the coordinator so the shard does not load a differently-typed block:
            // - flattened sub-keys: fieldType() is non-null but the key is not in the mapping (#154508)
            // - nested subfields: mapped, but IndexResolver applies -nested on the field-caps request (#154011)
            // Only dotted names can be either, so gating the extra probes on the dot keeps flat names (the common case)
            // at a single resolution.
            if (name.indexOf('.') > 0 && isExtractableMappedField(name) == false) {
                return ConstantNull.INSTANCE;
            }
            BlockLoader loader = fieldType.blockLoader(
                new EsqlBlockLoaderContext(
                    ctx,
                    fieldExtractPreference,
                    blockLoaderFunctionConfig,
                    warnings,
                    blockLoaderSizeOrdinals,
                    blockLoaderSizeScript
                )
            );
            if (loader == null) {
                // Compute-time warning: queued for the later warnings-sink fix. Not routed through the in-scope
                // blockloader `warnings` object because its only method, registerException(Class, String), would
                // reframe this plain message as a located exception-style warning, changing the emitted content.
                HeaderWarning.addWarning("Field [{}] cannot be retrieved, it is unsupported or not indexed; returning null", name);
                return ConstantNull.INSTANCE;
            }

            return loader;
        }

        @Override
        public @Nullable MappedFieldType fieldType(String name) {
            return ctx.getFieldType(name);
        }

        @Override
        public ShardSearchStats stats() {
            return shardSearchStats;
        }

        @Override
        public void addRowsEmitted(long rows) {
            rowsEmitted.add(rows);
        }

        @Override
        public double storedFieldsSequentialProportion() {
            return EsqlPlugin.STORED_FIELDS_SEQUENTIAL_PROPORTION.get(ctx.getIndexSettings().getSettings());
        }

        @Override
        public boolean isMappedField(String name) {
            return ctx.isMappedField(name);
        }

        @Override
        public void close() {
            releasable.close();
        }
    }
}
