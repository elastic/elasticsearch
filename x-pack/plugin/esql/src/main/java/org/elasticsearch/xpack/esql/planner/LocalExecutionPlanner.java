/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.routing.ShardIterator;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.compute.Describable;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.SharedSortBound;
import org.elasticsearch.compute.lucene.query.TimeSeriesSourceOperator;
import org.elasticsearch.compute.lucene.read.FieldPresenceOperator;
import org.elasticsearch.compute.operator.ChangePointOperator;
import org.elasticsearch.compute.operator.ColumnExtractOperator;
import org.elasticsearch.compute.operator.ColumnLoadOperator;
import org.elasticsearch.compute.operator.DistinctByOperator;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.EvalOperator.EvalOperatorFactory;
import org.elasticsearch.compute.operator.FilterOperator.FilterOperatorFactory;
import org.elasticsearch.compute.operator.GroupedLimitOperator;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.HighlightConfig;
import org.elasticsearch.compute.operator.HighlightOperator;
import org.elasticsearch.compute.operator.InsertEmptyBucketsOperator;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.LimitOperator;
import org.elasticsearch.compute.operator.LocalSourceOperator;
import org.elasticsearch.compute.operator.LocalSourceOperator.LocalSourceFactory;
import org.elasticsearch.compute.operator.MMROperator;
import org.elasticsearch.compute.operator.MetricFieldInfo;
import org.elasticsearch.compute.operator.MetricsInfoOperator;
import org.elasticsearch.compute.operator.MvExpandOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.Operator.OperatorFactory;
import org.elasticsearch.compute.operator.OutputOperator.OutputOperatorFactory;
import org.elasticsearch.compute.operator.PackDimsOperator;
import org.elasticsearch.compute.operator.ParallelHashAggregationOperator;
import org.elasticsearch.compute.operator.RowInTableLookupOperator;
import org.elasticsearch.compute.operator.SampleOperator;
import org.elasticsearch.compute.operator.ScoreOperator;
import org.elasticsearch.compute.operator.ShowOperator;
import org.elasticsearch.compute.operator.SinkOperator;
import org.elasticsearch.compute.operator.SinkOperator.SinkOperatorFactory;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.SourceOperator.SourceOperatorFactory;
import org.elasticsearch.compute.operator.SparklineGenerateEmptyBucketsOperator;
import org.elasticsearch.compute.operator.StringExtractOperator;
import org.elasticsearch.compute.operator.TimeSeriesCollapseOperator;
import org.elasticsearch.compute.operator.TsInfoOperator;
import org.elasticsearch.compute.operator.UnpackDimsOperator;
import org.elasticsearch.compute.operator.exchange.ExchangeSink;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkOperator.ExchangeSinkOperatorFactory;
import org.elasticsearch.compute.operator.exchange.ExchangeSource;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceOperator.ExchangeSourceOperatorFactory;
import org.elasticsearch.compute.operator.fuse.LinearConfig;
import org.elasticsearch.compute.operator.fuse.LinearScoreEvalOperator;
import org.elasticsearch.compute.operator.fuse.RrfConfig;
import org.elasticsearch.compute.operator.fuse.RrfScoreEvalOperator;
import org.elasticsearch.compute.operator.lookup.LookupQueryOperator;
import org.elasticsearch.compute.operator.topn.DocVectorEncoder;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperator;
import org.elasticsearch.compute.operator.topn.NumericTopNOperator;
import org.elasticsearch.compute.operator.topn.SharedGlobalTopK;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.compute.operator.topn.TopNOperator;
import org.elasticsearch.compute.operator.topn.TopNOperator.TopNOperatorFactory;
import org.elasticsearch.compute.operator.topn.TopNPreFilterOperator;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.grok.MatcherWatchdog;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.inference.InputType;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.iplocation.api.IpDataLookup;
import org.elasticsearch.iplocation.api.IpLocationConsumer;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.node.Node;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.useragent.api.UserAgentParser;
import org.elasticsearch.useragent.api.UserAgentParserRegistry;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.eql.action.EqlSearchRequest;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.TypedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.FunctionEsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.datasources.AsyncConnectorSourceOperatorFactory;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperatorFactory;
import org.elasticsearch.xpack.esql.datasources.CoalescedSplit;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.DeferredExtractionCapable;
import org.elasticsearch.xpack.esql.datasources.DynamicSplitSourceRef;
import org.elasticsearch.xpack.esql.datasources.ExternalFieldExtractOperator;
import org.elasticsearch.xpack.esql.datasources.ExternalLimitSplits;
import org.elasticsearch.xpack.esql.datasources.ExternalMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.ExternalSliceQueue;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.OperatorFactoryRegistry;
import org.elasticsearch.xpack.esql.datasources.PhysicalNames;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitStats;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.enrich.EnrichLookupOperator;
import org.elasticsearch.xpack.esql.enrich.EnrichLookupService;
import org.elasticsearch.xpack.esql.enrich.LookupFromIndexOperator;
import org.elasticsearch.xpack.esql.enrich.LookupFromIndexService;
import org.elasticsearch.xpack.esql.enrich.MatchConfig;
import org.elasticsearch.xpack.esql.eql.EqlRequests;
import org.elasticsearch.xpack.esql.eql.EqlSourceOperator;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.command.CompoundOutputEvaluator;
import org.elasticsearch.xpack.esql.evaluator.command.GrokEvaluatorExtracter;
import org.elasticsearch.xpack.esql.evaluator.command.IpLocationFunctionBridge;
import org.elasticsearch.xpack.esql.evaluator.command.UserAgentFunctionBridge;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedChildSearch;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedChildren;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedContainerPackOperator;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedExpandOperator;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedValueJsonOperator;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.inference.completion.CompletionOperator;
import org.elasticsearch.xpack.esql.inference.decision.DecisionOperator;
import org.elasticsearch.xpack.esql.inference.embedding.EmbeddingOperator;
import org.elasticsearch.xpack.esql.inference.rerank.RerankOperator;
import org.elasticsearch.xpack.esql.inference.textembedding.TextEmbeddingOperator;
import org.elasticsearch.xpack.esql.into.IntoDestinations;
import org.elasticsearch.xpack.esql.into.IntoMergeStatsOperator;
import org.elasticsearch.xpack.esql.into.IntoOperator;
import org.elasticsearch.xpack.esql.into.IntoPageWriter;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.ProjectAwayColumns;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Grok;
import org.elasticsearch.xpack.esql.plan.logical.HighlightOptions;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.highlight.HighlightAnalyzers;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ChangePointExec;
import org.elasticsearch.xpack.esql.plan.physical.CompoundOutputEvalExec;
import org.elasticsearch.xpack.esql.plan.physical.DissectExec;
import org.elasticsearch.xpack.esql.plan.physical.DistinctByExec;
import org.elasticsearch.xpack.esql.plan.physical.EnrichExec;
import org.elasticsearch.xpack.esql.plan.physical.EqlSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalFieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.FuseScoreEvalExec;
import org.elasticsearch.xpack.esql.plan.physical.GrokExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.HighlightExec;
import org.elasticsearch.xpack.esql.plan.physical.InsertEmptyBucketsExec;
import org.elasticsearch.xpack.esql.plan.physical.IntoExec;
import org.elasticsearch.xpack.esql.plan.physical.IpLocationExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MMRExec;
import org.elasticsearch.xpack.esql.plan.physical.MetricsInfoExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.OutputExec;
import org.elasticsearch.xpack.esql.plan.physical.PackDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.ReadDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.RegisteredDomainExec;
import org.elasticsearch.xpack.esql.plan.physical.SampleExec;
import org.elasticsearch.xpack.esql.plan.physical.ShowExec;
import org.elasticsearch.xpack.esql.plan.physical.SparklineGenerateEmptyBucketsExec;
import org.elasticsearch.xpack.esql.plan.physical.StreamingOutputExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesCollapseExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNPreFilterExec;
import org.elasticsearch.xpack.esql.plan.physical.TsInfoExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;
import org.elasticsearch.xpack.esql.plan.physical.UnpackDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.UriPartsExec;
import org.elasticsearch.xpack.esql.plan.physical.UserAgentExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.CompletionExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.DecisionExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.DenseVectorExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.RerankExec;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.ShardContext;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.score.ScoreMapper;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.EsqlCCSUtils;
import org.elasticsearch.xpack.esql.streaming.StreamingPageOperator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.util.Arrays.asList;
import static java.util.stream.Collectors.joining;
import static org.elasticsearch.compute.operator.ProjectOperator.ProjectOperatorFactory;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.stringToInt;

/**
 * The local execution planner takes a plan (represented as PlanNode tree / digraph) as input and creates the corresponding
 * drivers that are used to execute the given plan.
 */
public class LocalExecutionPlanner {

    /**
     * Default rows per page for external sources when no {@code page_size} pragma is set, and the upper bound when a
     * row-size estimate is available (see {@link #externalSourcePageSize}). Used by {@link #planExternalSource} as the
     * batch size passed to format readers. See {@link ExternalLimitSplits#DEFAULT_PAGE_SIZE_ROWS} for why it is 4,096.
     */
    public static final int DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS = ExternalLimitSplits.DEFAULT_PAGE_SIZE_ROWS;

    /**
     * Bytes a default external-source page may hold, by the reader's per-row width. Wide rows get fewer rows per page so
     * a 4,096-row default does not turn 8 KiB rows into 32 MiB pages (pages are what exchange and source buffers count).
     * Same order as Trino's 1 MB page builder and ClickHouse's {@code preferred_block_size_bytes}.
     */
    static final int EXTERNAL_SOURCE_PAGE_BYTES_BUDGET = Math.toIntExact(ByteSizeValue.ofMb(1).getBytes());

    /**
     * Floor of the width bound: the 1,000 rows external readers used to emit, so a wide or unmeasured row is never put
     * into smaller pages than before the default grew.
     */
    static final int MIN_WIDTH_BOUND_PAGE_SIZE_ROWS = 1000;

    /**
     * Cap on the {@code page_size} pragma for external sources. Some readers keep per-batch scratch outside the breaker
     * that grows with the batch size (NDJSON record offsets), so an unbounded pragma would make that untracked memory
     * unbounded too. Readers that can estimate their scratch (CSV rows, ORC's row batch) charge it to the breaker.
     */
    static final int MAX_EXTERNAL_SOURCE_PAGE_SIZE_ROWS = 262_144;

    /**
     * Types whose blocks hold one fixed-size primitive per value, so {@link DataType#estimatedSize()} is their width and no
     * statistics are needed. Anything else (strings, IPs, vectors, histograms, ...) needs a measured width.
     */
    private static final Set<DataType> FIXED_WIDTH_TYPES = EnumSet.of(
        DataType.BOOLEAN,
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG,
        DataType.DOUBLE,
        DataType.DATETIME,
        DataType.DATE_NANOS,
        DataType.COUNTER_INTEGER,
        DataType.COUNTER_LONG,
        DataType.COUNTER_DOUBLE,
        DataType.NULL
    );

    /** Minimum rows of work each pushed-LIMIT driver must have; see {@link ExternalLimitSplits#MIN_ROWS_PER_LIMIT_DRIVER}. */
    static final int MIN_ROWS_PER_LIMIT_DRIVER = ExternalLimitSplits.MIN_ROWS_PER_LIMIT_DRIVER;

    private static final Logger logger = LogManager.getLogger(LocalExecutionPlanner.class);

    private final String sessionId;
    private final String clusterAlias;
    private final CancellableTask parentTask;
    private final BigArrays bigArrays;
    private final BlockFactory blockFactory;
    private final Settings settings;
    private final boolean crossProjectEnabled;
    private final Configuration configuration;
    private final Supplier<ExchangeSource> exchangeSourceSupplier;
    private final Supplier<ExchangeSink> exchangeSinkSupplier;
    private final EnrichLookupService enrichLookupService;
    private final LookupFromIndexService lookupFromIndexService;
    private final InferenceService inferenceService;
    private final Client client;
    // INTO writes through ESCF batches; null in planners that never plan an INTO
    @Nullable
    private final EscfBulkService escfBulkService;
    private final BooleanSupplier batchIndexingSupported;
    private final UserAgentParserRegistry userAgentParserRegistry;
    private final IpLocationService ipLocationService;
    private final ProjectResolver projectResolver;
    private final ProjectMetadata projectMetadata;
    private final AbstractPhysicalOperationProviders physicalOperationProviders;
    private final OperatorFactoryRegistry operatorFactoryRegistry;
    private final FetchOperatorProvider fetchOperators;
    @Nullable
    private final EsqlExecutionInfo executionInfo;
    @Nullable
    private final Executor parallelWorkerExecutor;
    private final int esqlWorkerPoolSize;
    private final MatcherWatchdog grokMatcherWatchdog;
    /** The oldest transport version in this node's cluster, which decides how external text files bind; see FileSourceFactory. */
    private final TransportVersion minTransportVersion;
    /**
     * Query identity and optional load targets for federated source operators.
     * {@link ExternalComputeContext#NONE} is identity: registry executors stay unwrapped and
     * {@link SourceOperatorContext#queryId()} is unset.
     */
    private final ExternalComputeContext externalCompute;

    /**
     * Pulls the next batch of splits for a worker executing a paged external scan against the coordinator's split
     * broker.
     */
    @FunctionalInterface
    public interface RemoteSplitPuller {
        void pull(DynamicSplitSourceRef ref, BooleanSupplier isCancelled, ActionListener<ExternalSliceQueue.RemoteBatch> listener);
    }

    /**
     * Request-scoped hook allowing a worker running a paged external TopN scan to hold a single
     * reference to its local threshold side channel for cross-node bound relay.
     */
    public interface RemoteTopKBoundHook extends Releasable {
        void attachNumeric(
            SharedNumericThreshold.Supplier supplier,
            String fieldName,
            DataType dataType,
            boolean ascending,
            boolean nullsFirst
        );

        void attachMinCompetitive(
            SharedMinCompetitive.Supplier supplier,
            String fieldName,
            DataType dataType,
            boolean ascending,
            boolean nullsFirst
        );
    }

    /**
     * Pairs the serialized {@link DynamicSplitSourceRef} with the transport puller bound to this compute attempt.
     */
    public record RemoteSplitSource(DynamicSplitSourceRef ref, RemoteSplitPuller puller, @Nullable RemoteTopKBoundHook topKBoundHook) {
        public RemoteSplitSource(DynamicSplitSourceRef ref, RemoteSplitPuller puller) {
            this(ref, puller, null);
        }
    }

    /**
     * Per-compute identity and load targets for federated (external) source operators.
     *
     * @param queryId           coordinator task of the query, or {@code null} when the caller did not supply one
     * @param load              fallback target that wraps the producer executor when no per-dataset entry matches;
     *                          {@code null} leaves it unwrapped
     * @param ioTarget          fallback target that wraps the file-read executor when no per-dataset entry matches;
     *                          {@code null} leaves it unwrapped
     * @param datasetTargets    per-dataset targets keyed by {@link ExternalSourceExec#datasetName()}
     * @param remoteSplitSource dynamic split broker pull configuration for a worker running a paged external source,
     *                          or {@code null}
     */
    public record ExternalComputeContext(
        @Nullable TaskId queryId,
        @Nullable TaskLoadAttribution.Target load,
        @Nullable TaskLoadAttribution.Target ioTarget,
        Map<String, TaskLoadAttribution.Target> datasetTargets,
        @Nullable RemoteSplitSource remoteSplitSource
    ) {
        public ExternalComputeContext {
            datasetTargets = Map.copyOf(datasetTargets);
        }

        public ExternalComputeContext(
            @Nullable TaskId queryId,
            @Nullable TaskLoadAttribution.Target load,
            @Nullable TaskLoadAttribution.Target ioTarget
        ) {
            this(queryId, load, ioTarget, Map.of(), null);
        }

        /** Identity: no query id, registry executors unwrapped. */
        public static final ExternalComputeContext NONE = new ExternalComputeContext(null, null, null);

        /**
         * Resolves producer and file-read executors per dataset name, falling back to {@code fallback} for
         * unnamed or unlisted sources.
         */
        public static ExternalComputeContext perDataset(
            @Nullable TaskId queryId,
            Map<String, TaskLoadAttribution.Target> datasetTargets,
            @Nullable TaskLoadAttribution.Target fallback
        ) {
            return new ExternalComputeContext(queryId, fallback, fallback, datasetTargets, null);
        }

        @Nullable
        public TaskLoadAttribution.Target loadFor(@Nullable String datasetName) {
            return resolveTarget(datasetName, load);
        }

        @Nullable
        public TaskLoadAttribution.Target ioTargetFor(@Nullable String datasetName) {
            return resolveTarget(datasetName, ioTarget);
        }

        @Nullable
        private TaskLoadAttribution.Target resolveTarget(@Nullable String datasetName, @Nullable TaskLoadAttribution.Target fallback) {
            if (datasetName != null) {
                TaskLoadAttribution.Target target = datasetTargets.get(datasetName);
                if (target != null) {
                    return target;
                }
            }
            return fallback;
        }
    }

    public LocalExecutionPlanner(
        String sessionId,
        String clusterAlias,
        CancellableTask parentTask,
        BigArrays bigArrays,
        BlockFactory blockFactory,
        Settings settings,
        Configuration configuration,
        Supplier<ExchangeSource> exchangeSourceSupplier,
        Supplier<ExchangeSink> exchangeSinkSupplier,
        EnrichLookupService enrichLookupService,
        LookupFromIndexService lookupFromIndexService,
        InferenceService inferenceService,
        UserAgentParserRegistry userAgentParserRegistry,
        IpLocationService ipLocationService,
        ProjectResolver projectResolver,
        ProjectMetadata projectMetadata,
        AbstractPhysicalOperationProviders physicalOperationProviders,
        OperatorFactoryRegistry operatorFactoryRegistry,
        FetchOperatorProvider fetchOperators,
        @Nullable Executor parallelWorkerExecutor,
        int esqlWorkerPoolSize,
        MatcherWatchdog grokMatcherWatchdog,
        TransportVersion minTransportVersion,
        Client client,
        ExternalComputeContext externalCompute,
        @Nullable EscfBulkService escfBulkService,
        BooleanSupplier batchIndexingSupported,
        @Nullable EsqlExecutionInfo executionInfo
    ) {

        this.sessionId = sessionId;
        this.clusterAlias = clusterAlias;
        this.parentTask = parentTask;
        this.bigArrays = bigArrays;
        this.blockFactory = blockFactory;
        this.settings = settings;
        this.crossProjectEnabled = new CrossProjectModeDecider(settings).crossProjectEnabled();
        this.configuration = configuration;
        this.exchangeSourceSupplier = exchangeSourceSupplier;
        this.exchangeSinkSupplier = exchangeSinkSupplier;
        this.enrichLookupService = enrichLookupService;
        this.lookupFromIndexService = lookupFromIndexService;
        this.inferenceService = inferenceService;
        this.userAgentParserRegistry = userAgentParserRegistry;
        this.ipLocationService = ipLocationService;
        this.projectResolver = projectResolver;
        this.projectMetadata = projectMetadata;
        this.physicalOperationProviders = physicalOperationProviders;
        this.operatorFactoryRegistry = operatorFactoryRegistry;
        this.fetchOperators = fetchOperators;
        this.parallelWorkerExecutor = parallelWorkerExecutor;
        this.esqlWorkerPoolSize = esqlWorkerPoolSize;
        // Resolved once by the caller from the live ClusterSettings (the setting is dynamic), then shared
        // by every GROK matcher this planner builds — MatcherWatchdog.Default is a stateless, immutable
        // wrapper around a single timeout value.
        this.grokMatcherWatchdog = grokMatcherWatchdog;
        this.minTransportVersion = minTransportVersion;
        this.client = client;
        this.externalCompute = externalCompute;
        this.escfBulkService = escfBulkService;
        this.batchIndexingSupported = batchIndexingSupported;
        this.executionInfo = executionInfo;
    }

    /**
     * turn the given plan into a list of drivers to execute
     */
    public LocalExecutionPlan plan(
        String description,
        FoldContext foldCtx,
        PlannerSettings plannerSettings,
        PhysicalPlan localPhysicalPlan,
        IndexedByShardId<? extends ShardContext> shardContexts,
        boolean singleNodeOptimizations
    ) {
        return plan(description, foldCtx, plannerSettings, localPhysicalPlan, shardContexts, singleNodeOptimizations, null);
    }

    /**
     * @param sortBound the sort bound shared by the computes of a data-node request, or {@code null}
     */
    public LocalExecutionPlan plan(
        String description,
        FoldContext foldCtx,
        PlannerSettings plannerSettings,
        PhysicalPlan localPhysicalPlan,
        IndexedByShardId<? extends ShardContext> shardContexts,
        boolean singleNodeOptimizations,
        @Nullable SharedSortBound sortBound
    ) {
        final boolean timeSeries = localPhysicalPlan.anyMatch(p -> p instanceof TimeSeriesAggregateExec);
        final boolean reducingExternalScan = isReducingExternalScan(localPhysicalPlan);
        var context = new LocalExecutionPlannerContext(
            description,
            new ArrayList<>(),
            new Holder<>(DriverParallelism.SINGLE),
            configuration.pragmas(),
            bigArrays,
            blockFactory,
            foldCtx,
            plannerSettings,
            timeSeries,
            settings,
            shardContexts,
            physicalOperationProviders.analysisRegistry(),
            new Holder<>(),
            new Holder<>(),
            singleNodeOptimizations,
            sortBound,
            reducingExternalScan,
            new IdentityHashMap<>(),
            new IdentityHashMap<>()
        );

        // workaround for https://github.com/elastic/elasticsearch/issues/99782
        // The projection is part of finishing the aggregation, and it is not in the plan JSON, which was written before this. It takes the
        // aggregate's identity so its operator reports the aggregate as its plan node, one that is in the plan JSON.
        localPhysicalPlan = localPhysicalPlan.transformUp(
            AggregateExec.class,
            a -> a.getMode().isOutputPartial()
                ? a
                : a.passIdentityTo(new ProjectExec(a.source(), a, Expressions.asAttributes(a.aggregates())))
        );
        PhysicalOperation physicalOperation = plan(localPhysicalPlan, context);
        // The exchanges of this plan, by the id of the plan node that is one side of them, so PROFILE can name the exchange of the
        // sink and source operators the same way the plan JSON does.
        final Map<String, String> exchangeIdsByPlanNode = new HashMap<>();
        localPhysicalPlan.forEachDown(p -> {
            if (p.exchange() != null) {
                exchangeIdsByPlanNode.put(p.planId().toString(), p.exchange().id());
            }
        });

        final TimeValue statusInterval = configuration.pragmas().statusInterval();
        addMatchInitialDriver(description, localPhysicalPlan, context, exchangeIdsByPlanNode, statusInterval);
        context.addDriverFactory(
            new DriverFactory(
                new DriverSupplier(
                    description,
                    ClusterName.CLUSTER_NAME_SETTING.get(settings).value(),
                    Node.NODE_NAME_SETTING.get(settings),
                    context.bigArrays,
                    context.blockFactory,
                    context.shardContexts,
                    physicalOperation,
                    statusInterval,
                    settings,
                    exchangeIdsByPlanNode
                ),
                context.driverParallelism().get()
            )
        );

        return new LocalExecutionPlan(context.driverFactories);
    }

    /**
     * Hybrid STATS: feed the MATCH footer page into the existing INITIAL gather sink as one extra
     * {@code LocalSource} driver. FINAL is unchanged. {@code documents_found} stays scanned rows
     * because {@code LocalSourceOperator} does not count them.
     */
    private void addMatchInitialDriver(
        String description,
        PhysicalPlan localPhysicalPlan,
        LocalExecutionPlannerContext context,
        Map<String, String> exchangeIdsByPlanNode,
        TimeValue statusInterval
    ) {
        Holder<ExternalSourceExec> matchSource = new Holder<>();
        localPhysicalPlan.forEachDown(ExternalSourceExec.class, e -> {
            if (e.matchInitialPage() != null || (e.listingContinuation() != null && e.listingContinuation().pagedStatsFoldSpec() != null)) {
                matchSource.set(e);
            }
        });
        ExternalSourceExec source = matchSource.get();
        if (source == null) {
            return;
        }
        if ((localPhysicalPlan instanceof ExchangeSinkExec) == false || exchangeSinkSupplier == null) {
            throw new IllegalStateException("hybrid MATCH stats page requires an exchange sink");
        }
        ExchangeSinkExec sink = (ExchangeSinkExec) localPhysicalPlan;
        PhysicalOperation matchOp;
        if (source.matchInitialPage() != null) {
            LocalSourceExec local = new LocalSourceExec(source.source(), sink.output(), source.matchInitialPage());
            matchOp = planLocal(local, context);
        } else {
            ExternalSliceQueue queue = context.pagedStatsQueues().get(source);
            if (queue == null) {
                throw new IllegalStateException("paged footer-stats fold requires an ExternalSliceQueue");
            }
            Layout.Builder layout = new Layout.Builder();
            layout.append(sink.output());
            matchOp = PhysicalOperation.fromSource(new SourceOperatorFactory() {
                @Override
                public SourceOperator get(DriverContext driverContext) {
                    return new AsyncMatchSourceOperator(queue);
                }

                @Override
                public String describe() {
                    return "AsyncMatchSourceOperator";
                }
            }, layout.build());
        }
        matchOp = matchOp.withSink(new ExchangeSinkOperatorFactory(exchangeSinkSupplier), matchOp.layout)
            .tagPlanNode(sink.planId().toString());
        context.addDriverFactory(
            new DriverFactory(
                new DriverSupplier(
                    description,
                    ClusterName.CLUSTER_NAME_SETTING.get(settings).value(),
                    Node.NODE_NAME_SETTING.get(settings),
                    context.bigArrays,
                    context.blockFactory,
                    context.shardContexts,
                    matchOp,
                    statusInterval,
                    settings,
                    exchangeIdsByPlanNode
                ),
                DriverParallelism.SINGLE
            )
        );
    }

    /**
     * Plans {@code node}. Operators added for this node are tagged with its {@link org.elasticsearch.xpack.esql.plan.PlanId}
     * so PROFILE can join {@code plan_node_id} to {@code plan_json}. Child operators keep the ids assigned when they were planned.
     */
    private PhysicalOperation plan(PhysicalPlan node, LocalExecutionPlannerContext context) {
        return planNode(node, context).tagPlanNode(node.planId().toString());
    }

    private PhysicalOperation planNode(PhysicalPlan node, LocalExecutionPlannerContext context) {
        if (node instanceof AggregateExec aggregate) {
            return planAggregation(aggregate, context, false);
        } else if (node instanceof FieldExtractExec fieldExtractExec) {
            return planFieldExtractNode(fieldExtractExec, context);
        } else if (node instanceof ReadDimsExec readDimsExec) {
            return planReadDimsNode(readDimsExec, context);
        } else if (node instanceof PackDimsExec packDims) {
            return planPackDims(packDims, context);
        } else if (node instanceof UnpackDimsExec unpackDims) {
            return planUnpackDims(unpackDims, context);
        } else if (node instanceof ExternalFieldExtractExec extExtract) {
            return planExternalFieldExtract(extExtract, context);
        } else if (node instanceof FetchExec fetch) {
            return planFetch(fetch, context);
        } else if (node instanceof ExchangeExec exchangeExec) {
            return planExchange(exchangeExec, context);
        } else if (node instanceof TopNExec topNExec) {
            return planTopN(topNExec, context);
        } else if (node instanceof TopNPreFilterExec preFilterExec) {
            return planTopNPreFilter(preFilterExec, context);
        } else if (node instanceof TopNByExec topNByExec) {
            return planTopNBy(topNByExec, context);
        } else if (node instanceof EvalExec eval) {
            return planEval(eval, context);
        } else if (node instanceof DissectExec dissect) {
            return planDissect(dissect, context);
        } else if (node instanceof GrokExec grok) {
            return planGrok(grok, context);
        } else if (node instanceof ProjectExec project) {
            return planProject(project, context);
        } else if (node instanceof FilterExec filter) {
            return planFilter(filter, context);
        } else if (node instanceof InsertEmptyBucketsExec insertEmptyBuckets) {
            return planInsertEmptyBuckets(insertEmptyBuckets, context);
        } else if (node instanceof LimitByExec limitBy) {
            return planLimitBy(limitBy, context);
        } else if (node instanceof LimitExec limit) {
            return planLimit(limit, context);
        } else if (node instanceof MvExpandExec mvExpand) {
            return planMvExpand(mvExpand, context);
        } else if (node instanceof NestedExpandExec nestedExpand) {
            return planNestedExpand(nestedExpand, context);
        } else if (node instanceof TimeSeriesCollapseExec tsCollapse) {
            return planTimeSeriesCollapse(tsCollapse, context);
        } else if (node instanceof HighlightExec highlight) {
            return planHighlight(highlight, context);
        } else if (node instanceof RerankExec rerank) {
            return planRerank(rerank, context);
        } else if (node instanceof ChangePointExec changePoint) {
            return planChangePoint(changePoint, context);
        } else if (node instanceof CompletionExec completion) {
            return planCompletion(completion, context);
        } else if (node instanceof DenseVectorExec denseVector) {
            return planDenseVector(denseVector, context);
        } else if (node instanceof DecisionExec decision) {
            return planDecision(decision, context);
        } else if (node instanceof SampleExec Sample) {
            return planSample(Sample, context);
        } else if (node instanceof IpLocationExec ipLoc) {
            return planIpLocation(ipLoc, context);
        } else if (node instanceof UserAgentExec userAgent) {
            return planUserAgent(userAgent, context);
        } else if (node instanceof UriPartsExec uriParts) {
            return planUriParts(uriParts, context);
        } else if (node instanceof RegisteredDomainExec rd) {
            return planRegisteredDomain(rd, context);
        } else if (node instanceof MetricsInfoExec metricsInfo) {
            return planMetricsInfo(metricsInfo, context);
        } else if (node instanceof TsInfoExec tsInfo) {
            return planTsInfo(tsInfo, context);
        } else if (node instanceof SparklineGenerateEmptyBucketsExec sparkline) {
            return planSparklineGenerateEmptyBuckets(sparkline, context);
        }

        // source nodes
        else if (node instanceof EsQueryExec esQuery) {
            return planEsQueryNode(esQuery, context);
        } else if (node instanceof EsStatsQueryExec statsQuery) {
            return planEsStats(statsQuery, context);
        } else if (node instanceof LocalSourceExec localSource) {
            return planLocal(localSource, context);
        } else if (node instanceof ShowExec show) {
            return planShow(show);
        } else if (node instanceof EqlSourceExec eqlSource) {
            return planEqlSource(eqlSource, context);
        } else if (node instanceof ExchangeSourceExec exchangeSource) {
            return planExchangeSource(exchangeSource, exchangeSourceSupplier);
        } else if (node instanceof ExternalSourceExec externalSource) {
            return planExternalSource(externalSource, context);
        }
        // lookups and joins
        else if (node instanceof EnrichExec enrich) {
            return planEnrich(enrich, context);
        } else if (node instanceof HashJoinExec join) {
            return planHashJoin(join, context);
        } else if (node instanceof DistinctByExec distinctBy) {
            return planDistinctBy(distinctBy, context);
        } else if (node instanceof LookupJoinExec join) {
            return planLookupJoin(join, context);
        }
        // output
        else if (node instanceof IntoExec into) {
            return planInto(into, context);
        } else if (node instanceof StreamingOutputExec streamingOutput) {
            return planStreamingOutput(streamingOutput, context);
        } else if (node instanceof OutputExec outputExec) {
            return planOutput(outputExec, context);
        } else if (node instanceof ExchangeSinkExec exchangeSink) {
            return planExchangeSink(exchangeSink, context);
        } else if (node instanceof FuseScoreEvalExec fuse) {
            return planFuseScoreEvalExec(fuse, context);
        } else if (node instanceof MMRExec mmr) {
            return planMMR(mmr, context);
        }

        throw new EsqlIllegalArgumentException("unknown physical plan node [" + node.nodeName() + "]");
    }

    private PhysicalOperation planMMR(MMRExec mmr, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(mmr.child(), context);

        assert (mmr.diversifyField() != null) : "diversifyField is required for the MMROperator";

        int limit = mmr.limitValue();
        float lambdaValue = mmr.lambda();
        VectorData queryVector = mmr.queryVector();

        int diversifyFieldChannel = source.layout.get(mmr.diversifyField().id()).channel();
        String diversifyField = mmr.diversifyField().qualifiedName();

        return source.with(new MMROperator.Factory(diversifyField, diversifyFieldChannel, limit, queryVector, lambdaValue), source.layout);
    }

    private PhysicalOperation planIpLocation(IpLocationExec exec, LocalExecutionPlannerContext context) {
        String projectId = projectResolver.getProjectId().id();
        ipLocationService.requestDownloads(projectId, IpLocationConsumer.ESQL);

        IpDataLookup lookup = ipLocationService.createIpDataLookup(projectId, exec.databaseFile(), exec.outputFieldNames());
        CompoundOutputEvaluator.OutputFieldsCollectorProvider provider = new CompoundOutputEvaluator.OutputFieldsCollectorProvider() {
            @Override
            public CompoundOutputEvaluator.OutputFieldsCollector createOutputFieldsCollector() {
                return new IpLocationFunctionBridge.IpLocationCollectorImpl(exec.outputFieldNames(), lookup, exec.databaseFile());
            }

            @Override
            public String collectorSimpleName() {
                return IpLocationFunctionBridge.IpLocationCollectorImpl.class.getSimpleName();
            }
        };
        CompoundOutputEvaluator.MultiValueStrategy strategy = exec.firstOnly()
            ? CompoundOutputEvaluator.MultiValueStrategy.TAKE_FIRST
            : CompoundOutputEvaluator.MultiValueStrategy.REJECT;
        return planCompoundOutputEval(exec, provider, strategy, context);
    }

    private PhysicalOperation planUserAgent(UserAgentExec exec, LocalExecutionPlannerContext context) {
        UserAgentParser parser = userAgentParserRegistry.getParser(exec.regexFile());
        if (parser == null) {
            throw new EsqlIllegalArgumentException("Unknown user-agent regex file [" + exec.regexFile() + "]");
        }
        CompoundOutputEvaluator.OutputFieldsCollectorProvider provider = new CompoundOutputEvaluator.OutputFieldsCollectorProvider() {
            @Override
            public CompoundOutputEvaluator.OutputFieldsCollector createOutputFieldsCollector() {
                return new UserAgentFunctionBridge.UserAgentCollectorImpl(exec.outputFieldNames(), parser, exec.extractDeviceType());
            }

            @Override
            public String collectorSimpleName() {
                return UserAgentFunctionBridge.UserAgentCollectorImpl.class.getSimpleName();
            }
        };
        return planCompoundOutputEval(exec, provider, CompoundOutputEvaluator.MultiValueStrategy.REJECT, context);
    }

    private PhysicalOperation planUriParts(UriPartsExec uriParts, LocalExecutionPlannerContext context) {
        return planCompoundOutputEval(uriParts, uriParts, CompoundOutputEvaluator.MultiValueStrategy.REJECT, context);
    }

    private PhysicalOperation planRegisteredDomain(RegisteredDomainExec rd, LocalExecutionPlannerContext context) {
        return planCompoundOutputEval(rd, rd, CompoundOutputEvaluator.MultiValueStrategy.REJECT, context);
    }

    private PhysicalOperation planCompoundOutputEval(
        final CompoundOutputEvalExec coe,
        CompoundOutputEvaluator.OutputFieldsCollectorProvider provider,
        CompoundOutputEvaluator.MultiValueStrategy multiValueStrategy,
        LocalExecutionPlannerContext context
    ) {
        PhysicalOperation source = plan(coe.child(), context);
        Layout.Builder layoutBuilder = source.layout.builder();
        layoutBuilder.append(coe.outputFieldAttributes());

        ElementType[] types = new ElementType[coe.outputFieldAttributes().size()];
        for (int i = 0; i < coe.outputFieldAttributes().size(); i++) {
            types[i] = PlannerUtils.toElementType(coe.outputFieldAttributes().get(i).dataType());
        }

        Layout layout = layoutBuilder.build();

        source = source.with(
            new ColumnExtractOperator.Factory(
                types,
                EvalMapper.toEvaluator(context.foldCtx(), coe.input(), layout, context.analysisRegistry()),
                new CompoundOutputEvaluator.Factory(coe.input().dataType(), coe.source(), provider, multiValueStrategy)
            ),
            layout
        );
        return source;
    }

    private PhysicalOperation planCompletion(CompletionExec completion, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(completion.child(), context);
        String inferenceId = BytesRefs.toString(completion.inferenceId().fold(context.foldCtx()));
        Map<String, Object> taskSettings = completion.taskSettings().toFoldedMap(context.foldCtx());
        Layout outputLayout = source.layout.builder().append(completion.targetField()).build();
        ExpressionEvaluator.Factory promptEvaluatorFactory = EvalMapper.toEvaluator(
            context.foldCtx(),
            completion.prompt(),
            source.layout,
            context.analysisRegistry()
        );

        return source.with(
            new CompletionOperator.Factory(inferenceService, inferenceId, promptEvaluatorFactory, taskSettings, completion.timeout()),
            outputLayout
        );
    }

    private PhysicalOperation planDecision(DecisionExec decision, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(decision.child(), context);
        String inferenceId = BytesRefs.toString(decision.inferenceId().fold(context.foldCtx()));
        List<ExpressionEvaluator.Factory> inputEvaluators = decision.inputFields()
            .stream()
            .map(field -> EvalMapper.toEvaluator(context.foldCtx(), field.child(), source.layout, context.analysisRegistry()))
            .toList();
        assert decision.generatedAttributes().size() == decision.outputColumns().size() : "one attribute per generated column";
        Layout outputLayout = source.layout.builder().append(decision.generatedAttributes()).build();
        return source.with(
            new DecisionOperator.Factory(
                inferenceService,
                inferenceId,
                decision.inputFields().stream().map(Alias::name).toList(),
                inputEvaluators,
                decision.questions(),
                decision.outputColumns(),
                decision.timeout(),
                decision.source(),
                true
            ),
            outputLayout
        );
    }

    private PhysicalOperation planDenseVector(DenseVectorExec denseVector, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(denseVector.child(), context);
        String inferenceId = BytesRefs.toString(denseVector.inferenceId().fold(context.foldCtx()));

        List<NamedExpression> fields = denseVector.fields();
        List<Attribute> generatedFields = denseVector.generatedFields();
        org.elasticsearch.inference.DataType inputType = denseVector.inputType();
        TaskType endpointTaskType = denseVector.endpointTaskType();
        assert endpointTaskType != null : "endpoint task type must be resolved during analysis before planning DENSE_VECTOR";

        // One embedding operator per input field: each embeds its field and appends its <field>_dense_vector column.
        // Chained so the page accumulates all generated columns. Evaluators read from the growing layout; the original
        // input fields are never removed, so appending output columns doesn't disturb earlier channels.
        // The request shape follows the endpoint's task type: a text_embedding endpoint takes a text embedding request; an
        // embedding endpoint takes an embedding request carrying the typed input. Both warn, null the row, and continue on a
        // per-row inference failure.
        // A single batch size applies to every per-field operator this command builds. A configured setting is used as given; an
        // unconfigured one resolves per endpoint, since the accepted size varies by endpoint.
        InferenceSettings inferenceSettings = inferenceService.inferenceSettings();
        int batchSize = inferenceSettings.denseVectorBatchSizeExplicit()
            ? inferenceSettings.denseVectorBatchSize()
            : DenseVector.defaultBatchSizeFor(inferenceId);
        PhysicalOperation operation = source;
        for (int i = 0; i < fields.size(); i++) {
            ExpressionEvaluator.Factory inputEvaluatorFactory = EvalMapper.toEvaluator(
                context.foldCtx(),
                fields.get(i),
                operation.layout,
                context.analysisRegistry()
            );
            Layout outputLayout = operation.layout.builder().append(generatedFields.get(i)).build();
            // Only an embedding endpoint takes the multimodal request shape; every other task type, including an
            // unresolved one, takes the plain text embedding request.
            Operator.OperatorFactory operatorFactory = endpointTaskType == TaskType.EMBEDDING
                ? new EmbeddingOperator.Factory(
                    inferenceService,
                    inferenceId,
                    inputEvaluatorFactory,
                    inputType,
                    InputType.INTERNAL_INGEST,
                    batchSize,
                    denseVector.timeout(),
                    denseVector.source(),
                    true
                )
                : new TextEmbeddingOperator.Factory(
                    inferenceService,
                    inferenceId,
                    inputEvaluatorFactory,
                    InputType.INTERNAL_INGEST,
                    batchSize,
                    denseVector.timeout(),
                    denseVector.source(),
                    true
                );
            operation = operation.with(operatorFactory, outputLayout);
        }

        return operation;
    }

    private PhysicalOperation planFuseScoreEvalExec(FuseScoreEvalExec fuse, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(fuse.child(), context);
        Layout layout = source.layout;

        int scorePosition = layout.get(fuse.score().id()).channel();
        int discriminatorPosition = layout.get(fuse.discriminator().id()).channel();

        if (fuse.fuseConfig() instanceof RrfConfig rrfConfig) {
            return source.with(
                new RrfScoreEvalOperator.Factory(discriminatorPosition, scorePosition, rrfConfig, fuse.source()),
                source.layout
            );
        } else if (fuse.fuseConfig() instanceof LinearConfig linearConfig) {
            return source.with(
                new LinearScoreEvalOperator.Factory(discriminatorPosition, scorePosition, linearConfig, fuse.source()),
                source.layout
            );
        }

        throw new EsqlIllegalArgumentException("unknown FUSE score method [" + fuse.fuseConfig() + "]");
    }

    private PhysicalOperation planAggregation(
        AggregateExec aggregate,
        LocalExecutionPlannerContext context,
        boolean allowPartitionedOutput
    ) {
        var source = plan(aggregate.child(), context);
        HashAggregationOperator.ParallelConfig parallelConfig = null;
        if (parallelWorkerExecutor != null) {
            parallelConfig = new HashAggregationOperator.ParallelConfig(
                parallelWorkerExecutor,
                Math.min(EsExecutors.allocatedProcessors(settings), ParallelHashAggregationOperator.MAX_WORKERS),
                ParallelHashAggregationOperator.PAGE_PER_WORKER,
                context.queryPragmas()
                    .aggregationPartitioningCountThreshold(context.plannerSettings().aggregationPartitioningCountThreshold()),
                context.queryPragmas()
                    .aggregationPartitioningMemoryThreshold(context.plannerSettings().aggregationPartitioningMemoryThreshold())
                    .getBytes()
            );
        }
        return physicalOperationProviders.groupingPhysicalOperation(aggregate, source, parallelConfig, allowPartitionedOutput, context);
    }

    private PhysicalOperation planEsQueryNode(EsQueryExec esQueryExec, LocalExecutionPlannerContext context) {
        return physicalOperationProviders.sourcePhysicalOperation(esQueryExec, context);
    }

    private PhysicalOperation planEsStats(EsStatsQueryExec statsQuery, LocalExecutionPlannerContext context) {
        if (physicalOperationProviders instanceof EsPhysicalOperationProviders == false) {
            throw new EsqlIllegalArgumentException("EsStatsQuery should only occur against a Lucene backend");
        }
        // for now only one stat is supported
        EsStatsQueryExec.Stat stat = statsQuery.stat();

        EsPhysicalOperationProviders esProvider = (EsPhysicalOperationProviders) physicalOperationProviders;
        var queryFunction = switch (stat) {
            case EsStatsQueryExec.BasicStat basic -> esProvider.querySupplierForField(basic.filter(statsQuery.query()), basic.name());
            case EsStatsQueryExec.ByStat byStat -> esProvider.querySupplier(byStat.queryBuilderAndTags());
        };
        final LuceneOperator.Factory luceneFactory = esProvider.countSource(context, queryFunction, stat.tagTypes(), statsQuery.limit());

        Layout.Builder layout = new Layout.Builder();
        layout.append(statsQuery.outputSet());
        int instanceCount = Math.max(1, luceneFactory.taskConcurrency());
        context.driverParallelism(new DriverParallelism(DriverParallelism.Type.DATA_PARALLELISM, instanceCount));
        return PhysicalOperation.fromSource(luceneFactory, layout.build());
    }

    private PhysicalOperation planFieldExtractNode(FieldExtractExec fieldExtractExec, LocalExecutionPlannerContext context) {
        if (fieldExtractExec.attributesToExtract().stream().anyMatch(LocalExecutionPlanner::isNestedParent)) {
            return planFieldExtractWithNestedParents(fieldExtractExec, context);
        }
        return physicalOperationProviders.fieldExtractPhysicalOperation(fieldExtractExec, plan(fieldExtractExec.child(), context), context);
    }

    private static boolean isNestedParent(Attribute attribute) {
        return attribute instanceof FieldAttribute field && field.dataType() == DataType.NESTED;
    }

    /**
     * Extracts the other fields as usual, then the value of each nested parent with {@link #planNestedValue}, which reads it from the
     * child documents of the row's document rather than from a field of that document.
     */
    private PhysicalOperation planFieldExtractWithNestedParents(FieldExtractExec fieldExtractExec, LocalExecutionPlannerContext context) {
        List<FieldAttribute> nested = new ArrayList<>();
        List<Attribute> others = new ArrayList<>();
        for (Attribute attribute : fieldExtractExec.attributesToExtract()) {
            if (isNestedParent(attribute)) {
                nested.add((FieldAttribute) attribute);
            } else {
                others.add(attribute);
            }
        }
        PhysicalOperation source = plan(fieldExtractExec.child(), context);
        if (others.isEmpty() == false) {
            source = physicalOperationProviders.fieldExtractPhysicalOperation(
                fieldExtractExec.withAttributesToExtract(others),
                source,
                context
            );
        }
        for (FieldAttribute parent : nested) {
            source = planNestedValue(parent, source.layout.get(fieldExtractExec.sourceAttribute().id()).channel(), source, context);
        }
        return source;
    }

    /**
     * Reads the value of the parent of nested objects: for each row, its nested objects with the fields the column carries, packed by
     * {@link NestedContainerPackOperator}. Where a query can read none of their fields, they are objects without fields. A parent read
     * back without its fields, as one an older node planned, reads as nulls.
     */
    private PhysicalOperation planNestedValue(
        FieldAttribute parent,
        int docChannel,
        PhysicalOperation source,
        LocalExecutionPlannerContext context
    ) {
        NestedEsField field = parent.field() instanceof NestedEsField nested ? nested : null;
        CollectionSchema schema = field == null ? CollectionSchema.of() : CollectionSchema.ofValue(field);
        List<String> names = schema.children().stream().map(CollectionSchema.Child::name).toList();
        List<UnionTypeEsField> unionTypes = names.stream()
            .map(name -> field.childFields().get(name) instanceof UnionTypeEsField union ? union : null)
            .toList();
        NestedChildren.Factory children = field == null
            ? null
            : NestedChildren.factory(
                context.shardContexts,
                parent.fieldName().string(),
                names,
                schema.children().stream().map(CollectionSchema.Child::type).toList(),
                unionTypes,
                context.plannerSettings,
                configuration
            );
        Layout layout = source.layout.builder().append(parent).build();
        return source.with(new NestedContainerPackOperator.Factory(docChannel, children, schema), layout);
    }

    private PhysicalOperation planReadDimsNode(ReadDimsExec readDimsExec, LocalExecutionPlannerContext context) {
        return physicalOperationProviders.readDimsPhysicalOperation(readDimsExec, plan(readDimsExec.child(), context), context);
    }

    private PhysicalOperation planPackDims(PackDimsExec packDimsExec, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(packDimsExec.child(), context);
        int[] channels = new int[packDimsExec.dims().size()];
        for (int i = 0; i < channels.length; i++) {
            channels[i] = source.layout.get(packDimsExec.dims().get(i).id()).channel();
        }
        Layout layout = source.layout.builder().append(packDimsExec.packed()).build();
        return source.with(new PackDimsOperator.Factory(channels), layout);
    }

    private PhysicalOperation planUnpackDims(UnpackDimsExec unpackDimsExec, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(unpackDimsExec.child(), context);
        List<Attribute> dims = unpackDimsExec.dims();
        ElementType[] types = new ElementType[dims.size()];
        Layout.Builder layout = source.layout.builder();
        for (int i = 0; i < dims.size(); i++) {
            Attribute attr = dims.get(i);
            layout.append(attr);
            types[i] = PlannerUtils.toElementType(attr.dataType());
        }
        var packedChannel = source.layout.get(unpackDimsExec.packed().id()).channel();
        return source.with(new UnpackDimsOperator.Factory(packedChannel, types), layout.build());
    }

    /**
     * Plan an {@link ExternalFieldExtractExec} (inserted by {@code InsertExternalFieldExtraction})
     * by appending an {@link ExternalFieldExtractOperator} above the upstream operator chain.
     * <p>
     * The upstream source factory must implement {@link DeferredExtractionCapable} so the new
     * operator can resolve the per-driver {@link org.elasticsearch.xpack.esql.datasources.SourceExtractors
     * SourceExtractors} registry; otherwise we fail loudly because the optimizer rule should never
     * have inserted us above an incapable source. The pairing is invariant because
     * {@code FileSourceFactory} flips the deferred-extraction switch on the underlying
     * {@code AsyncExternalSourceOperatorFactory} based on the very same
     * {@link org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor#ROW_POSITION_COLUMN
     * _rowPosition} column the rule injected.
     * <p>
     * Layout: the upstream layout is rewritten to drop the {@code _rowPosition} channel and
     * append channels for every {@code attributesToExtract}. The
     * {@link ExternalFieldExtractOperator} mirrors that channel reshaping at runtime.
     */
    private PhysicalOperation planExternalFieldExtract(ExternalFieldExtractExec exec, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(exec.child(), context);

        if ((source.sourceOperatorFactory instanceof DeferredExtractionCapable) == false) {
            throw new IllegalStateException(
                "ExternalFieldExtractExec planned above source factory ["
                    + source.sourceOperatorFactory.getClass().getName()
                    + "] which does not implement DeferredExtractionCapable; "
                    + "InsertExternalFieldExtraction must only fire above ColumnExtractorAware sources"
            );
        }
        DeferredExtractionCapable capable = (DeferredExtractionCapable) source.sourceOperatorFactory;

        Attribute rowPosition = exec.rowPositionAttribute();
        Layout.ChannelAndType rpEntry = source.layout.get(rowPosition.id());
        if (rpEntry == null) {
            throw new IllegalStateException(
                "_rowPosition attribute ["
                    + rowPosition
                    + "] is not present in upstream layout; "
                    + "InsertExternalFieldExtraction must include it in the narrowed source projection"
            );
        }
        int rowPositionChannel = rpEntry.channel();

        // Pass-through channels: every channel from the upstream layout except the row-position
        // channel, in increasing channel order. The output layout below is built from the
        // upstream layout's inverse list using the same skip-rule, then has the deferred
        // attributes appended; channel indices line up with the operator's output assembly.
        List<Layout.ChannelSet> inverse = source.layout.inverse();
        int upstreamChannels = source.layout.numberOfChannels();
        List<Integer> passThroughChannels = new ArrayList<>(upstreamChannels - 1);
        Layout.Builder layoutBuilder = new Layout.Builder();
        for (int ch = 0; ch < upstreamChannels; ch++) {
            if (ch == rowPositionChannel) {
                continue;
            }
            passThroughChannels.add(ch);
            layoutBuilder.append(inverse.get(ch));
        }
        layoutBuilder.append(exec.attributesToExtract());
        Layout newLayout = layoutBuilder.build();

        // Deferred columns are pulled from the source file by name, and a columnar extractor resolves them against the
        // FILE's own (physical) schema — so a declared `path` rename must be applied here too, exactly as the eager
        // projection is. Physicalize through the same PhysicalNames chokepoint the source reader used; without this a
        // deferred renamed column (not in the eager projection) fails at extract time with "column [x] is missing".
        Map<String, String> deferredRenames = Map.of();
        String datasetName = null;
        for (PhysicalPlan p = exec.child(); p != null; p = (p instanceof UnaryExec u) ? u.child() : null) {
            if (p instanceof ExternalSourceExec ese) {
                deferredRenames = ese.declaredReadSpec().renames();
                datasetName = ese.datasetName();
                break;
            }
        }
        List<String> deferredColumnNames = new ArrayList<>(exec.attributesToExtract().size());
        // The declared/planner type per deferred column: extraction decodes the file's own type and
        // coerces to this exactly like the eager decode paths (DeclaredTypeCoercions), so a coerced
        // column reads the same whether it was scanned eagerly or materialized after TopN.
        List<DataType> deferredColumnTypes = new ArrayList<>(exec.attributesToExtract().size());
        for (Attribute a : exec.attributesToExtract()) {
            deferredColumnNames.add(PhysicalNames.translate(a.name(), deferredRenames));
            deferredColumnTypes.add(a.dataType());
        }

        ExternalFieldExtractOperator.Factory factory = new ExternalFieldExtractOperator.Factory(
            rowPositionChannel,
            passThroughChannels,
            deferredColumnNames,
            deferredColumnTypes,
            capable::sourceExtractorsFor,
            capable.datasetLabel(),
            attributedFileReadExecutor(datasetName)
        );
        return source.with(factory, newLayout);
    }

    private PhysicalOperation planOutput(OutputExec outputExec, LocalExecutionPlannerContext context) {
        var output = outputExec.output();
        PhysicalOperation source = withNestedValuesAsJson(plan(outputExec.child(), context), output);

        return source.withSink(
            new OutputOperatorFactory(
                Expressions.names(output),
                alignPageToAttributes(output, source.layout),
                outputExec.getPageConsumer()
            ),
            source.layout
        );
    }

    /**
     * {@code source} with each column of {@code output} that holds nested objects given as their json, see
     * {@link NestedValueJsonOperator}. The schema of a column's values is that of the field the column carries.
     */
    private PhysicalOperation withNestedValuesAsJson(PhysicalOperation source, List<Attribute> output) {
        List<Integer> channels = new ArrayList<>();
        List<CollectionSchema> schemas = new ArrayList<>();
        for (Attribute attribute : output) {
            NestedEsField field = valueField(attribute);
            if (field != null) {
                int channel = source.layout.get(attribute.id()).channel();
                if (channels.contains(channel) == false) {
                    channels.add(channel);
                    schemas.add(CollectionSchema.ofValue(field));
                }
            }
        }
        if (channels.isEmpty()) {
            return source;
        }
        int[] channelArray = channels.stream().mapToInt(Integer::intValue).toArray();
        return source.with(
            new NestedValueJsonOperator.Factory(channelArray, schemas, QuerySettings.TIME_ZONE.get(configuration.resolvedSettings())),
            source.layout
        );
    }

    /**
     * The field of {@code attribute} where it holds nested objects, or {@code null} where it holds none.
     */
    @Nullable
    private static NestedEsField valueField(Attribute attribute) {
        if (attribute instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
            return nested;
        }
        return attribute instanceof IndexNestedAttribute copy ? copy.field() : null;
    }

    private static Function<Page, Page> alignPageToAttributes(List<Attribute> attrs, Layout layout) {
        // align the page layout with the operator output
        // extraction order - the list ordinal is the same as the column one
        // while the value represents the position in the original page
        final int[] mappedPosition = new int[attrs.size()];
        int index = -1;
        boolean transformRequired = false;
        for (var attribute : attrs) {
            mappedPosition[++index] = layout.get(attribute.id()).channel();
            transformRequired |= mappedPosition[index] != index;
        }
        Function<Page, Page> transformer = transformRequired ? p -> {
            var blocks = new Block[mappedPosition.length];
            for (int i = 0; i < blocks.length; i++) {
                blocks[i] = p.getBlock(mappedPosition[i]);
                blocks[i].incRef();
            }
            p.releaseBlocks();
            return new Page(blocks);
        } : Function.identity();

        return transformer;
    }

    private PhysicalOperation planInto(IntoExec into, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(into.child(), context);
        Layout outputLayout = new Layout.Builder().append(into.output()).build();
        IntoPageWriter.Factory.Indexing indexing = configuration.explainOnly()
            ? IntoPageWriter.Factory.Indexing.DISCARD
            : IntoPageWriter.Factory.Indexing.INDEX;
        // Resolved once, so the refresh targets the index that was written to, not one that date math resolves to a moment later
        String target = IntoDestinations.resolveName(into.destination());
        return switch (into.mode()) {
            case WRITE -> {
                boolean discard = configuration.explainOnly();
                if (discard == false) {
                    IntoPageWriter.Factory.requireBatchDestinationUnchanged(batchIndexingSupported.getAsBoolean(), projectMetadata, target);
                }
                IntoPageWriter.Factory sink = IntoPageWriter.Factory.createFactory(
                    escfBulkService,
                    client,
                    blockFactory.breaker(),
                    target,
                    into.sourceAttributes(),
                    indexing,
                    into.options(),
                    discard == false && IntoDestinations.writesToDataStream(projectMetadata, target),
                    EXTERNAL_SOURCE_PAGE_BYTES_BUDGET
                );
                yield source.with(
                    new IntoOperator.Factory(sink, alignPageToAttributes(into.sourceAttributes(), source.layout)),
                    outputLayout
                );
            }
            case MERGE_STATS -> source.with(IntoMergeStatsOperator.Factory.create(client, target, into.options(), indexing), outputLayout);
        };
    }

    private PhysicalOperation planStreamingOutput(StreamingOutputExec exec, LocalExecutionPlannerContext context) {
        var output = exec.output();
        PhysicalOperation source = withNestedValuesAsJson(plan(exec.child(), context), output);
        Function<Page, Page> alignment = alignPageToAttributes(output, source.layout);
        return source.withSink(new StreamingPageOperator.Factory(exec.pageStream(), alignment), source.layout);
    }

    private PhysicalOperation planExchange(ExchangeExec exchangeExec, LocalExecutionPlannerContext context) {
        throw new UnsupportedOperationException("Exchange needs to be replaced with a sink/source");
    }

    private PhysicalOperation planExchangeSink(ExchangeSinkExec exchangeSink, LocalExecutionPlannerContext context) {
        Objects.requireNonNull(exchangeSinkSupplier, "ExchangeSinkHandler wasn't provided");
        var child = exchangeSink.child();
        PhysicalOperation source;
        if (child instanceof AggregateExec aggregate) {
            // allow partitioned output if both partial and final on the same node
            // This does not go through plan(), which tags the operators of a node with its id. Left untagged they would take the id of the
            // sink, and PROFILE would report the aggregation as an operator of the exchange sink.
            source = planAggregation(aggregate, context, context.singleNodeOptimizations()).tagPlanNode(aggregate.planId().toString());
        } else {
            source = plan(child, context);
        }
        if (Assertions.ENABLED) {
            List<Attribute> inputAttributes = exchangeSink.child().output();
            for (Attribute attr : inputAttributes) {
                assert source.layout.get(attr.id()) != null
                    : "input attribute [" + attr + "] does not exist in the source layout [" + source.layout + "]";
            }
        }
        return source.withSink(new ExchangeSinkOperatorFactory(exchangeSinkSupplier), source.layout);
    }

    private PhysicalOperation planExchangeSource(ExchangeSourceExec exchangeSource, Supplier<ExchangeSource> exchangeSourceSupplier) {
        Objects.requireNonNull(exchangeSourceSupplier, "ExchangeSourceHandler wasn't provided");

        var builder = new Layout.Builder();
        builder.append(exchangeSource.output());
        // decorate the layout
        var l = builder.build();
        var layout = exchangeSource.isIntermediateAgg() ? new ExchangeLayout(l) : l;

        return PhysicalOperation.fromSource(new ExchangeSourceOperatorFactory(exchangeSourceSupplier), layout);
    }

    private PhysicalOperation planTopN(TopNExec topNExec, LocalExecutionPlannerContext context) {
        context.lastVisitedTopN.set(topNExec);
        final Integer rowSize = topNExec.estimatedRowSize();
        LuceneMinCompetitiveTimestampTopN luceneMinCompetitivePilot = context.plannerSettings().minCompetitiveTimestampOptimizationEnabled()
            ? tryBuildLuceneMinCompetitiveTimestampTopN(topNExec, context.blockFactory, context.foldCtx(), context.sortBound())
            : null;
        if (luceneMinCompetitivePilot != null) {
            context.luceneMinCompetitivePilot.set(luceneMinCompetitivePilot);
        }
        try {
            PhysicalOperation source = plan(topNExec.child(), context);
            // Specialisation: a single-key sort over an ExternalSourceExec narrowed by
            // InsertExternalFieldExtraction to {@code [sortKey, _rowPosition]} can run on the
            // primitive {@link NumericTopNOperator} instead of the generic byte-encoding one. We
            // make the decision here — rather than as a separate plan node + optimizer rule — because
            // the choice is purely an implementation detail (same TopN semantics, different operator)
            // and every input we need is already on hand at translation time. If the predicate
            // doesn't match we fall through to the generic factory below; the rule predicate and the
            // generic fallback share the same plan node.
            NumericTopNOperator.NumericTopNOperatorFactory numericFactory = tryBuildNumericTopN(topNExec, source, context);
            if (numericFactory != null) {
                return source.with(numericFactory, source.layout);
            }
            var common = topNCommon(rowSize, topNExec.order(), topNExec.limit(), topNExec.docValuesAttributes(), source, context);
            TopNOperator.ParallelWorkerConfig parallelWorkerConfig = null;
            if (parallelWorkerExecutor != null) {
                int workerCount = Math.max(1, Math.min(context.plannerSettings.parallelTopNMaxWorkers(), esqlWorkerPoolSize / 2));
                parallelWorkerConfig = new TopNOperator.ParallelWorkerConfig(
                    parallelWorkerExecutor,
                    workerCount,
                    2 * workerCount,
                    context.plannerSettings.parallelTopNPromotionThresholdRows()
                );
            }
            // For a single- or multi-key sort whose leading key is a supported column on an external
            // source, publish the generic TopNOperator's competitive bound to DynamicThresholdAware
            // format readers so they can skip row groups/stripes that cannot contain a globally
            // competitive row. Wiring the readers and obtaining the supplier are done together so a
            // pre-set supplier on the TopNExec can never reach the operator without the readers also
            // being wired to it.
            SharedMinCompetitive.Supplier minCompetitive = tryBuildExternalMinCompetitive(topNExec, source, topNExec.minCompetitive());
            TopNOperator.GlobalTopKMergeConfig globalTopKMerge = null;
            if (minCompetitive != null) {
                if (common.limit > 1 && context.plannerSettings().minCompetitiveGlobalMergeEnabled()) {
                    SharedGlobalTopK.Supplier globalTopK = new SharedGlobalTopK.Supplier(
                        blockFactory.breaker(),
                        common.limit,
                        minCompetitive
                    );
                    globalTopKMerge = new TopNOperator.GlobalTopKMergeConfig(
                        globalTopK,
                        context.plannerSettings().minCompetitiveGlobalMergeBatchPages(),
                        context.plannerSettings().minCompetitiveGlobalMergeMaxPendingKeys()
                    );
                }
            } else if (luceneMinCompetitivePilot != null) {
                minCompetitive = luceneMinCompetitivePilot.supplier();
                if (luceneMinCompetitivePilot.globalTopK() != null
                    && common.limit > 1
                    && context.plannerSettings().minCompetitiveGlobalMergeEnabled()) {
                    globalTopKMerge = new TopNOperator.GlobalTopKMergeConfig(
                        luceneMinCompetitivePilot.globalTopK(),
                        context.plannerSettings().minCompetitiveGlobalMergeBatchPages(),
                        context.plannerSettings().minCompetitiveGlobalMergeMaxPendingKeys()
                    );
                }
            }
            return source.with(
                new TopNOperatorFactory(
                    common.limit,
                    asList(common.elementTypes),
                    asList(common.encoders),
                    common.orders,
                    context.pageSize(topNExec, rowSize),
                    context.plannerSettings.valuesLoadingJumboSize().getBytes(),
                    topNExec.inputOrdering(),
                    minCompetitive,
                    globalTopKMerge,
                    parallelWorkerConfig
                ),
                source.layout
            );
        } finally {
            if (luceneMinCompetitivePilot != null) {
                context.luceneMinCompetitivePilot.set(null);
            }
        }
    }

    /**
     * Builds and wires a {@link SharedMinCompetitive} side-channel so the generic
     * {@code TopNOperator} can publish its leading-key competitive bound (either {@code BYTES_REF}
     * or fixed-width numeric) to the external source's {@code DynamicThresholdAware} format
     * readers, or returns {@code null} when the plan shape does not qualify. The same supplier is
     * handed back to the caller so the operator and the readers share one channel.
     *
     * <p>Preconditions, all checked here:
     * <ul>
     *     <li>At least one sort {@link Order} (the channel exposes the leading key's bound).</li>
     *     <li>The leading sort attribute is a plain keyword/text or supported numeric
     *         {@link Attribute} that is a real column of the external source (same id in
     *         {@link ExternalSourceExec#output()}). A computed sort key would publish a bound that
     *         does not line up with the file column statistics the reader compares against, so it
     *         is rejected.</li>
     *     <li>The source operator factory is an {@link AsyncExternalSourceOperatorFactory}.</li>
     *     <li>The source carries no {@code pushedTopN} hint (the source already prunes; layering a
     *         threshold on top would be redundant).</li>
     * </ul>
     *
     * <p>When {@code preexisting} is non-null it is reused (e.g. a supplier already carried on the
     * {@link TopNExec}) instead of building a fresh one, but the readers are always wired to whichever
     * supplier is returned. Wiring and supplier creation are intentionally kept together so a supplier
     * can never reach the operator without the format readers being wired to the same channel.
     *
     * @param preexisting a supplier already attached to the plan node, or {@code null} to build one
     */
    @Nullable
    private SharedMinCompetitive.Supplier tryBuildExternalMinCompetitive(
        TopNExec topNExec,
        PhysicalOperation source,
        @Nullable SharedMinCompetitive.Supplier preexisting
    ) {
        List<Order> orders = topNExec.order();
        if (orders.isEmpty()) {
            return null;
        }
        Order order = orders.getFirst();
        Attribute sortAttribute = Expressions.attribute(order.child());
        if (sortAttribute == null) {
            return null;
        }
        DataType dataType = sortAttribute.dataType();
        if (isBytesRefThresholdSupportedSortType(dataType) == false && isNumericTopNSupportedSortType(dataType) == false) {
            return null;
        }
        return wireExternalMinCompetitive(
            topNExec.child(),
            source,
            sortAttribute,
            dataType,
            PlannerUtils.toElementType(dataType),
            order.direction() == Order.OrderDirection.ASC,
            order.nullsPosition() == Order.NullsPosition.FIRST,
            preexisting,
            topNExec::minCompetitiveKeyConfig
        );
    }

    @Nullable
    private SharedMinCompetitive.Supplier wireExternalMinCompetitive(
        PhysicalPlan child,
        PhysicalOperation source,
        Attribute leadingKey,
        @Nullable DataType leadingDataType,
        ElementType leadingElementType,
        boolean asc,
        boolean nullsFirst,
        @Nullable SharedMinCompetitive.Supplier preexisting,
        Supplier<List<SharedMinCompetitive.KeyConfig>> keyConfigs
    ) {
        if (source.sourceOperatorFactory instanceof AsyncExternalSourceOperatorFactory == false) {
            return null;
        }
        AsyncExternalSourceOperatorFactory externalSourceFactory = (AsyncExternalSourceOperatorFactory) source.sourceOperatorFactory;
        ExternalSourceExec externalSource = findExternalSourceBelow(child);
        if (externalSource == null || externalSource.pushedTopN() != null) {
            return null;
        }
        // The key must be a column the source reads straight from the file (matched by id), so
        // the published bound and the reader's column statistics speak about the same values.
        Attribute sourceKey = null;
        for (Attribute attribute : externalSource.output()) {
            if (attribute.id().equals(leadingKey.id())) {
                sourceKey = attribute;
                break;
            }
        }
        if (sourceKey == null) {
            return null;
        }
        if (thresholdMatchesFileColumn(externalSource, sourceKey.name()) == false) {
            return null;
        }
        SharedMinCompetitive.Supplier supplier = preexisting != null
            ? preexisting
            : new SharedMinCompetitive.Supplier(blockFactory.breaker(), keyConfigs.get());
        externalSourceFactory.setMinCompetitiveSupplier(supplier, sourceKey.name(), leadingElementType, asc, nullsFirst);
        externalSourceFactory.reorderSplitsForThreshold();
        RemoteSplitSource remoteSplitSource = externalCompute.remoteSplitSource();
        if (leadingDataType != null && remoteSplitSource != null && remoteSplitSource.topKBoundHook() != null) {
            remoteSplitSource.topKBoundHook().attachMinCompetitive(supplier, sourceKey.name(), leadingDataType, asc, nullsFirst);
        }
        return supplier;
    }

    /**
     * True when the reader can compare a Top-N threshold on {@code columnName} with the file's own values. Two cases fail.
     * When {@code ColumnMapping} casts the column above the reader, such as DATETIME widened to DATE_NANOS, the threshold and
     * the file's values are in different units. A field of a column to expand, such as {@code items.qty} under
     * {@code items}, is not a column of the file at all.
     */
    static boolean thresholdMatchesFileColumn(ExternalSourceExec externalSource, String columnName) {
        return externalSource.isBelowExpandedColumns(columnName) == false
            && externalSource.reconciliationCastColumnNames(Set.of(columnName)).isEmpty();
    }

    /**
     * Sort-key data types eligible for the {@code BYTES_REF} external threshold. Scoped to
     * keyword/text, whose {@code UTF8} TopN encoding decodes back to the same raw UTF-8 bytes that
     * Parquet/ORC publish as string min/max statistics, so the reader's lexicographic comparison is
     * exact. IP and VERSION encode to a different byte form than the file stats and are deferred.
     */
    private static boolean isBytesRefThresholdSupportedSortType(DataType dataType) {
        return dataType == DataType.KEYWORD || dataType == DataType.TEXT;
    }

    /**
     * Decide whether the {@code TopNExec} qualifies for the specialised {@link NumericTopNOperator}
     * and, if so, return its factory; otherwise {@code null} and the caller falls back to the
     * generic operator. The predicate is intentionally narrow — every check has a documented
     * reason — so any plan that fails to qualify gets the functionally-correct generic path.
     *
     * <p>Preconditions, all checked here:
     * <ul>
     *     <li>Exactly one sort {@link Order} (Tier 1 is single-key).</li>
     *     <li>The sort attribute is a plain {@link Attribute} (no expressions over the field) of
     *         a fixed-width numeric type — currently LONG, INTEGER, DOUBLE, BOOLEAN, DATETIME,
     *         DATE_NANOS, or UNSIGNED_LONG. FLOAT, HALF_FLOAT, and SCALED_FLOAT are deferred to a
     *         follow-up PR; they need a tiny encoding addition but no operator surface change.</li>
     *     <li>The limit is a literal foldable to a positive {@code int}. Non-literal limits go
     *         to the generic operator (the bytes-encoding path doesn't need a literal).</li>
     *     <li>The {@code TopNExec} sits directly above (or via a {@link UnaryExec} spine ending
     *         in) an {@link ExternalSourceExec}.</li>
     *     <li>The source's narrowed output is exactly {@code [sortKey, _rowPosition]} — two
     *         channels, sort key at channel 0, synthetic row-position column at channel 1.
     *         {@code InsertExternalFieldExtraction} produces this shape; any extra eager column
     *         (pushed-filter input, virtual {@code _file.*}) leaves more than two channels and
     *         disqualifies the substitution because the specialised operator's 2-channel layout
     *         cannot pass extra columns through.</li>
     *     <li>The source carries no {@code pushedTopN} hint. If
     *         {@code PushTopNIntoExternalSource} already annotated the source, the BlockHash will
     *         prune during aggregation and the generic TopN above must remain as the safety net
     *         (replacing it would double-count the budget).</li>
     *     <li>If the source operator factory is an {@link AsyncExternalSourceOperatorFactory},
     *         the planner shares the live threshold with external format readers.</li>
     * </ul>
     *
     * <p>No plan-time multi-value exclude: the operator supports multi-valued sort keys natively
     * via {@code NumericSortKeyExtractor} (MV-min for ASC, MV-max for DESC, empty MV slot treated
     * as null). This matches the generic {@code TopNOperator}'s behaviour through its
     * {@code KeyExtractorForX} family, so the substitution is semantics-preserving on MV input.
     */
    private NumericTopNOperator.NumericTopNOperatorFactory tryBuildNumericTopN(
        TopNExec topNExec,
        PhysicalOperation source,
        LocalExecutionPlannerContext context
    ) {
        List<Order> orders = topNExec.order();
        if (orders.size() != 1) {
            return null;
        }
        Order sortOrder = orders.get(0);
        Attribute sortAttribute = Expressions.attribute(sortOrder.child());
        if (sortAttribute == null) {
            return null;
        }
        if (isNumericTopNSupportedSortType(sortAttribute.dataType()) == false) {
            return null;
        }
        // Two guards, working at different layers. The first one (the layout check) is the real
        // gate on what {@link NumericTopNOperator#addInput} actually sees: if any intervening
        // {@link UnaryExec} on the spine — pushed filter, residual evaluator, future plan-node
        // insertion — adds a column, it shows up in {@code source.layout} and disqualifies the
        // rewrite. The second one (the source-output check below) is a belt-and-braces guard
        // against an ExternalSourceExec that was never narrowed in the first place (e.g. the
        // rule didn't run, or kept extras). Together they reject everything that isn't the exact
        // narrowed shape the operator expects: [sortKey, _rowPosition] with sortKey at channel 0.
        if (source.layout.numberOfChannels() != 2) {
            return null;
        }
        Layout.ChannelAndType sortEntry = source.layout.get(sortAttribute.id());
        if (sortEntry == null || sortEntry.channel() != NumericTopNOperator.SORT_KEY_CHANNEL) {
            return null;
        }
        // Walk down the UnaryExec spine (stopping at limiting, stateful, aggregating, and exchange
        // boundaries via {@link #findExternalSourceBelow}) to confirm we're sitting over a
        // narrowed ExternalSourceExec and to inspect its pushedTopN hint.
        ExternalSourceExec externalSource = findExternalSourceBelow(topNExec.child());
        if (externalSource == null) {
            return null;
        }
        List<Attribute> sourceOutput = externalSource.output();
        if (sourceOutput.size() != 2) {
            return null;
        }
        if (ColumnExtractor.ROW_POSITION_COLUMN.equals(sourceOutput.get(1).name()) == false) {
            return null;
        }
        if (externalSource.pushedTopN() != null) {
            return null;
        }
        // Limit must be a positive integer literal. We re-fold here (rather than carrying a
        // rule-folded value) so the planner remains the single source of truth for the literal's
        // primitive form.
        Expression limitExpr = topNExec.limit();
        if (limitExpr.foldable() == false) {
            return null;
        }
        Object folded = limitExpr.fold(context.foldCtx());
        Integer limit = numericTopNFoldedLimit(folded);
        if (limit == null || limit <= 0) {
            return null;
        }
        ElementType keyElementType = PlannerUtils.toElementType(sortAttribute.dataType());
        boolean asc = sortOrder.direction() == Order.OrderDirection.ASC;
        boolean nullsFirst = sortOrder.nullsPosition() == Order.NullsPosition.FIRST;
        SharedNumericThreshold.Supplier thresholdSupplier = null;
        Attribute sourceSortAttribute = sourceOutput.get(0);
        if (source.sourceOperatorFactory instanceof AsyncExternalSourceOperatorFactory externalSourceFactory
            && sourceSortAttribute.id().equals(sortAttribute.id())
            && thresholdMatchesFileColumn(externalSource, sourceSortAttribute.name())) {
            thresholdSupplier = new SharedNumericThreshold.Supplier(asc, nullsFirst);
            externalSourceFactory.setNumericThresholdSupplier(
                thresholdSupplier,
                sourceSortAttribute.name(),
                keyElementType,
                asc,
                nullsFirst
            );
            externalSourceFactory.reorderSplitsForThreshold();
            RemoteSplitSource remoteSplitSource = externalCompute.remoteSplitSource();
            if (remoteSplitSource != null && remoteSplitSource.topKBoundHook() != null) {
                remoteSplitSource.topKBoundHook()
                    .attachNumeric(thresholdSupplier, sourceSortAttribute.name(), sortAttribute.dataType(), asc, nullsFirst);
            }
        }
        return new NumericTopNOperator.NumericTopNOperatorFactory(limit, keyElementType, asc, nullsFirst, thresholdSupplier);
    }

    /**
     * Path B pilot: wire {@link SharedMinCompetitive} between engine {@code TopNOperator} and
     * {@code LuceneSourceOperator} for {@code TopN → (Project|Filter|FieldExtract)* → EsQuery}
     * with a {@code @timestamp}-like first sort key. The other keys only order the rows that tie on it.
     */
    @Nullable
    private static LuceneMinCompetitiveTimestampTopN tryBuildLuceneMinCompetitiveTimestampTopN(
        TopNExec topNExec,
        BlockFactory blockFactory,
        FoldContext foldCtx,
        @Nullable SharedSortBound sortBound
    ) {
        List<Order> orders = topNExec.order();
        if (orders.isEmpty()) {
            return null;
        }
        Order order = orders.getFirst();
        if (order.child() instanceof FieldAttribute fa == false) {
            return null;
        }
        FieldAttribute sortField = (FieldAttribute) order.child();
        if (PlannerUtils.toElementType(sortField.dataType()) != ElementType.LONG) {
            return null;
        }
        if (topNExec.limit() == null || topNExec.limit().foldable() == false) {
            return null;
        }
        EsQueryExec esQuery = findEsQueryExecForMinCompetitivePilot(topNExec.child());
        if (esQuery == null) {
            return null;
        }
        if (esQuery.sorts() != null && esQuery.sorts().isEmpty() == false) {
            return null;
        }
        if (esQuery.queryBuilderAndTags().size() != 1) {
            return null;
        }
        // The bound of the request carries over to the batches of shards that run later
        SharedMinCompetitive.Supplier supplier = sortBound == null || sortBound.sharedWith(orders.size()) == false
            ? null
            : sortBound.minCompetitive(sortField.name(), blockFactory.breaker(), topNExec.minCompetitiveKeyConfig());
        if (supplier == null) {
            supplier = new SharedMinCompetitive.Supplier(blockFactory.breaker(), topNExec.minCompetitiveKeyConfig());
        }
        int topCount = ((Number) topNExec.limit().fold(foldCtx)).intValue();
        SharedGlobalTopK.Supplier globalTopKSupplier = topCount > 0
            ? new SharedGlobalTopK.Supplier(blockFactory.breaker(), topCount, supplier)
            : null;
        return new LuceneMinCompetitiveTimestampTopN(supplier, sortField.qualifiedName(), sortField.dataType(), globalTopKSupplier, false);
    }

    @Nullable
    private static EsQueryExec findEsQueryExecForMinCompetitivePilot(PhysicalPlan plan) {
        PhysicalPlan current = plan;
        while (current instanceof UnaryExec unary) {
            if (current instanceof FilterExec || current instanceof ProjectExec || current instanceof FieldExtractExec) {
                current = unary.child();
                continue;
            }
            break;
        }
        return current instanceof EsQueryExec esQueryExec ? esQueryExec : null;
    }

    /**
     * Sort-key element types the specialised {@link NumericTopNOperator} can rank. Mirrors the
     * operator's own {@code assertSupportedType} — DATETIME and DATE_NANOS collapse to
     * {@link ElementType#LONG} at planning time (see {@link PlannerUtils#toElementType}), so they
     * go through the LONG path. Keeping the predicate here rather than on the operator lets the
     * planner cleanly skip the optimisation without instantiating the factory.
     *
     * <p>{@code UNSIGNED_LONG} is included: ESQL stores it sign-flip-encoded
     * ({@code raw ^ Long.MIN_VALUE}) so that signed-long ordering over the encoded form already
     * matches unsigned ordering over the true value. The operator's own
     * {@code ~raw} ASC/DESC bit flip then applies on top of that encoding exactly as it does for
     * a plain {@code LONG} sort key — no operator change needed.
     *
     * <p>Deliberately excluded:
     * <ul>
     *     <li>{@code FLOAT}, {@code HALF_FLOAT}, {@code SCALED_FLOAT}: ESQL widens these to
     *         {@link DataType#DOUBLE} at load time, so a sort attribute with one of these data
     *         types never reaches this predicate in practice — {@link PlannerUtils#toElementType}
     *         throws on them outright. Listing them here as "rejected" would be misleading; the
     *         load-time widening already routes them through the DOUBLE branch.</li>
     * </ul>
     */
    private static boolean isNumericTopNSupportedSortType(DataType dataType) {
        return dataType == DataType.LONG
            || dataType == DataType.INTEGER
            || dataType == DataType.DOUBLE
            || dataType == DataType.BOOLEAN
            || dataType == DataType.DATETIME
            || dataType == DataType.DATE_NANOS
            || dataType == DataType.UNSIGNED_LONG;
    }

    /**
     * Folds a TopN limit expression to a positive {@link Integer}, returning {@code null} when
     * the limit is non-integral, negative, or out of {@code int} range.
     */
    private static Integer numericTopNFoldedLimit(Object folded) {
        if (folded instanceof Integer i) {
            return i;
        }
        if (folded instanceof Number n) {
            long l = n.longValue();
            if (l < 0 || l > Integer.MAX_VALUE) {
                return null;
            }
            return (int) l;
        }
        return null;
    }

    /**
     * Walk down a {@link UnaryExec} spine looking for an {@link ExternalSourceExec}; returns
     * {@code null} when the spine ends in any other leaf or hits an explicit stop boundary.
     *
     * <p>Stops at:
     * <ul>
     *     <li>Competing threshold and aggregation boundaries ({@link AggregateExec},
     *         {@link TopNExec}, {@link TopNPreFilterExec}) so two threshold installers cannot reach
     *         the same {@link ExternalSourceExec} (e.g. on collapsed single-split plans).</li>
     *     <li>Positional, sampling, per-group, dedupe, and diversification boundaries
     *         ({@link LimitExec}, {@link SampleExec}, {@link LimitByExec}, {@link TopNByExec},
     *         {@link DistinctByExec}, {@link MMRExec}) where skipping rows upstream would alter the
     *         input seen by the stateful/limiting operator.</li>
     *     <li>Exchange boundaries ({@link ExchangeExec}, {@link ExchangeSinkExec}) so the walk
     *         never crosses an in-process driver boundary.</li>
     * </ul>
     *
     * <p>Streaming row-preserving {@link UnaryExec} nodes (including {@link FilterExec},
     * {@link EvalExec}, {@link ProjectExec}, {@link DissectExec}, {@link GrokExec},
     * {@link MvExpandExec}, {@link EnrichExec}, and {@link CompoundOutputEvalExec} nodes) continue
     * to be traversed; callers still require the threshold key to match a column of the
     * {@link ExternalSourceExec} by attribute ID.
     */
    static ExternalSourceExec findExternalSourceBelow(PhysicalPlan start) {
        PhysicalPlan p = start;
        while (true) {
            if (p instanceof ExternalSourceExec es) {
                return es;
            }
            if (p instanceof AggregateExec
                || p instanceof TopNExec
                || p instanceof TopNPreFilterExec
                || p instanceof LimitExec
                || p instanceof SampleExec
                || p instanceof ExchangeExec
                || p instanceof ExchangeSinkExec
                || p instanceof LimitByExec
                || p instanceof TopNByExec
                || p instanceof DistinctByExec
                || p instanceof MMRExec) {
                return null;
            }
            if (p instanceof UnaryExec u) {
                p = u.child();
                continue;
            }
            return null;
        }
    }

    private PhysicalOperation planTopNBy(TopNByExec topNByExec, LocalExecutionPlannerContext context) {
        final Integer rowSize = topNByExec.estimatedRowSize();
        PhysicalOperation source = plan(topNByExec.child(), context);
        var common = topNCommon(rowSize, topNByExec.order(), topNByExec.limitPerGroup(), topNByExec.docValuesAttributes(), source, context);
        List<Integer> groupKeys = topNByExec.groupings()
            .stream()
            .map(grouping -> getAttributeChannel(grouping, source.layout, "LIMIT BY expression must be an attribute"))
            .toList();
        if (groupKeys.isEmpty()) {
            throw new EsqlIllegalArgumentException("TopNBy groupings cannot be empty at runtime");
        }
        return source.with(
            new GroupedTopNOperator.GroupedTopNOperatorFactory(
                common.limit,
                asList(common.elementTypes),
                asList(common.encoders),
                common.orders,
                groupKeys,
                context.pageSize(topNByExec, rowSize),
                context.plannerSettings.valuesLoadingJumboSize().getBytes(),
                topNByExec.outputOrdering()
            ),
            source.layout
        );
    }

    private record TopNCommon(ElementType[] elementTypes, TopNEncoder[] encoders, List<TopNOperator.SortOrder> orders, int limit) {}

    private TopNCommon topNCommon(
        Integer rowSize,
        List<Order> order,
        Expression limitExpr,
        Set<Attribute> docValuesAttributes,
        PhysicalOperation source,
        LocalExecutionPlannerContext context
    ) {
        assert rowSize != null && rowSize > 0 : "estimated row size [" + rowSize + "] wasn't set";

        ElementType[] elementTypes = new ElementType[source.layout.numberOfChannels()];
        TopNEncoder[] encoders = new TopNEncoder[source.layout.numberOfChannels()];
        List<Layout.ChannelSet> inverse = source.layout.inverse();
        DocVectorEncoder docEncoder = fetchOperators.receivesDetachedDocuments()
            ? DocVectorEncoder.detached()
            : new DocVectorEncoder(context.shardContexts);
        for (int channel = 0; channel < inverse.size(); channel++) {
            var fieldExtractPreference = fieldExtractPreference(docValuesAttributes, inverse.get(channel).nameIds());
            elementTypes[channel] = PlannerUtils.toElementType(inverse.get(channel).type(), fieldExtractPreference);
            encoders[channel] = TopNExec.encoder(inverse.get(channel).type(), docEncoder);
        }
        List<TopNOperator.SortOrder> orders = order.stream().map(o -> {
            int sortByChannel = getAttributeChannel(o.child(), source.layout, "order by expression must be an attribute");
            return new TopNOperator.SortOrder(
                sortByChannel,
                o.direction().equals(Order.OrderDirection.ASC),
                o.nullsPosition().equals(Order.NullsPosition.FIRST)
            );
        }).toList();

        int limit;
        if (limitExpr instanceof Literal literal) {
            Object val = literal.value() instanceof BytesRef br ? BytesRefs.toString(br) : literal.value();
            limit = stringToInt(val.toString());
        } else {
            throw new EsqlIllegalArgumentException("limit only supported with literal values");
        }
        return new TopNCommon(elementTypes, encoders, orders, limit);
    }

    private static int getAttributeChannel(Expression expression, Layout layout, String errMessage) {
        if (expression instanceof Attribute a) {
            return layout.get(a.id()).channel();
        } else {
            throw new EsqlIllegalArgumentException(errMessage);
        }
    }

    private static MappedFieldType.FieldExtractPreference fieldExtractPreference(Set<Attribute> docValuesAttributes, Set<NameId> nameIds) {
        // See if any of the NameIds is marked as having been loaded with doc-values preferences, which will affect the ElementType chosen.
        for (NameId nameId : nameIds) {
            for (Attribute withDocValues : docValuesAttributes) {
                if (nameId.equals(withDocValues.id())) {
                    return MappedFieldType.FieldExtractPreference.DOC_VALUES;
                }
            }
        }
        return MappedFieldType.FieldExtractPreference.NONE;
    }

    private PhysicalOperation planEval(EvalExec eval, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(eval.child(), context);
        if (eval.fields().isEmpty()) {
            return source;
        }
        Layout layout = source.layout;
        Layout.Builder outputLayout = layout.builder();
        Set<NameId> pendingAliases = new HashSet<>();
        List<OperatorFactory> operatorFactories = new ArrayList<>();
        // Aliases evaluated against the same input layout are mutually independent, so one EvalOperator can produce
        // their blocks and append them with a single Page#appendBlocks, instead of one EvalOperator (and one whole
        // block-array copy) per column. The run accumulates until an alias references one produced earlier in the same
        // EVAL, which forces the layout to be rebuilt; that boundary ends the run.
        List<ExpressionEvaluator.Factory> runEvaluators = new ArrayList<>();
        for (Alias field : eval.fields()) {
            // don't rebuild the layout for every Alias (which comes with a memory baggage and additional operations), but only when
            // an Alias references a previous one (in the same EVAL), for example EVAL x = salary + 1, y = coalesce(x, 0), or after
            // all Aliases of the EVAL have been iterated over
            if (pendingAliases.isEmpty() == false && refersToPendingAlias(field.child(), pendingAliases)) {
                operatorFactories.add(evalFactory(runEvaluators));
                runEvaluators = new ArrayList<>();
                layout = outputLayout.build();
                pendingAliases.clear();
            }
            var evaluatorSupplier = EvalMapper.toEvaluator(
                context.foldCtx(),
                field.child(),
                layout,
                context.shardContexts,
                context.analysisRegistry(),
                context.plannerSettings
            );
            outputLayout.append(field.toAttribute());
            pendingAliases.add(field.id());
            runEvaluators.add(evaluatorSupplier);
        }
        operatorFactories.add(evalFactory(runEvaluators));
        return source.with(operatorFactories, outputLayout.build());
    }

    private static OperatorFactory evalFactory(List<ExpressionEvaluator.Factory> evaluators) {
        return new EvalOperatorFactory(evaluators);
    }

    private static boolean refersToPendingAlias(Expression expression, Set<NameId> pendingAliases) {
        for (Attribute attribute : expression.references()) {
            if (pendingAliases.contains(attribute.id())) {
                return true;
            }
        }
        return false;
    }

    private PhysicalOperation planDissect(DissectExec dissect, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(dissect.child(), context);
        Layout.Builder layoutBuilder = source.layout.builder();
        layoutBuilder.append(dissect.extractedFields());
        final Expression expr = dissect.inputExpression();
        // Names in the pattern and layout can differ.
        // Attributes need to be rename-able to avoid problems with shadowing - see GeneratingPlan resp. PushDownRegexExtract.
        String[] patternNames = Expressions.names(dissect.parser().keyAttributes(Source.EMPTY)).toArray(new String[0]);

        Layout layout = layoutBuilder.build();
        source = source.with(
            new StringExtractOperator.StringExtractOperatorFactory(
                patternNames,
                EvalMapper.toEvaluator(context.foldCtx(), expr, layout, context.analysisRegistry()),
                () -> (input) -> dissect.parser().parser().parse(input)
            ),
            layout
        );
        return source;
    }

    private PhysicalOperation planGrok(GrokExec grok, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(grok.child(), context);
        Layout.Builder layoutBuilder = source.layout.builder();
        List<Attribute> extractedFields = grok.extractedFields();
        layoutBuilder.append(extractedFields);
        final Map<String, Integer> fieldToPos = Maps.newHashMapWithExpectedSize(extractedFields.size());
        final Map<String, ElementType> fieldToType = Maps.newHashMapWithExpectedSize(extractedFields.size());
        ElementType[] types = new ElementType[extractedFields.size()];
        List<Attribute> extractedFieldsFromPattern = grok.pattern().extractedFields();
        for (int i = 0; i < extractedFields.size(); i++) {
            DataType extractedFieldType = extractedFields.get(i).dataType();
            // Names in pattern and layout can differ.
            // Attributes need to be rename-able to avoid problems with shadowing - see GeneratingPlan resp. PushDownRegexExtract.
            String patternName = extractedFieldsFromPattern.get(i).name();
            ElementType type = PlannerUtils.toElementType(extractedFieldType);
            fieldToPos.put(patternName, i);
            fieldToType.put(patternName, type);
            types[i] = type;
        }

        Layout layout = layoutBuilder.build();
        // Rebind the matcher to this node's own grok.watchdog.max_execution_time setting instead of the
        // no-op watchdog it was parsed/deserialized with, since the pattern is about to run against real data.
        org.elasticsearch.grok.Grok watchdogGrok = Grok.pattern(grok.source(), grok.pattern().pattern(), grokMatcherWatchdog).grok();
        source = source.with(
            new ColumnExtractOperator.Factory(
                types,
                EvalMapper.toEvaluator(context.foldCtx(), grok.inputExpression(), layout, context.analysisRegistry()),
                new GrokEvaluatorExtracter.Factory(grok.source(), watchdogGrok, grok.pattern().pattern(), fieldToPos, fieldToType)
            ),
            layout
        );
        return source;
    }

    private PhysicalOperation planEnrich(EnrichExec enrich, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(enrich.child(), context);
        Layout.Builder layoutBuilder = source.layout.builder();
        layoutBuilder.append(enrich.enrichFields());
        Layout layout = layoutBuilder.build();
        String enrichIndex = enrich.concreteIndices().get(clusterAlias);
        if (enrichIndex == null) {
            throw new EsqlIllegalArgumentException("No concrete enrich index for cluster [" + clusterAlias + "]");
        }
        Layout.ChannelAndType input = source.layout.get(enrich.matchField().id());
        return source.with(
            new EnrichLookupOperator.Factory(
                sessionId,
                parentTask,
                context.queryPragmas().enrichMaxWorkers(),
                input.channel(),
                enrichLookupService,
                input.type(),
                enrichIndex,
                enrich.matchType(),
                enrich.policyMatchField(),
                enrich.enrichFields(),
                enrich.source()
            ),
            layout
        );
    }

    private PhysicalOperation planRerank(RerankExec rerank, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(rerank.child(), context);

        List<ExpressionEvaluator.Factory> rerankFieldsEvaluators = rerank.rerankFields()
            .stream()
            .map(rerankField -> EvalMapper.toEvaluator(context.foldCtx(), rerankField.child(), source.layout, context.analysisRegistry()))
            .toList();

        assert rerankFieldsEvaluators.size() > 0 : "rerank expression evaluators must not be empty";

        String inferenceId = BytesRefs.toString(rerank.inferenceId().fold(context.foldCtx));
        String queryText = BytesRefs.toString(rerank.queryText().fold(context.foldCtx));

        Layout outputLayout = source.layout;
        if (source.layout.get(rerank.scoreAttribute().id()) == null) {
            outputLayout = source.layout.builder().append(rerank.scoreAttribute()).build();
        }

        int scoreChannel = outputLayout.get(rerank.scoreAttribute().id()).channel();

        return source.with(
            new RerankOperator.Factory(
                inferenceService,
                inferenceId,
                queryText,
                rerankFieldsEvaluators,
                scoreChannel,
                RerankOperator.DEFAULT_BATCH_SIZE,
                rerank.timeout()
            ),
            outputLayout
        );
    }

    // TODO: when highlighting can run directly against shard data, use real index offsets instead of re-analyzing
    // each row in a MemoryIndex.
    private PhysicalOperation planHighlight(HighlightExec highlight, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(highlight.child(), context);

        Expression queryExpr = highlight.query();
        if (queryExpr == null) {
            throw new EsqlIllegalArgumentException("HIGHLIGHT requires an explicit query");
        }
        // TODO: Merge HighlightOptions and HighlightConfig so we don't have to copy every option here.
        HighlightOptions options = HighlightOptions.from(highlight.options(), context.foldCtx());
        List<String> fieldNames = highlight.fields().stream().map(NamedExpression::name).toList();
        String analyzerName = options.analyzerName();

        HighlightAnalyzers.Resolved resolved = HighlightAnalyzers.resolve(
            highlight.fields(),
            highlight.fieldMappings(),
            analyzerName,
            context.analysisRegistry(),
            highlight.indexKey() != null,
            w -> {} // already emitted at verification
        );
        List<HighlightConfig.AnalysisGroup> analysisGroups = resolved.analysisGroups()
            .stream()
            .map(
                fieldAnalyzers -> new HighlightConfig.AnalysisGroup(
                    fieldNames.stream().map(fieldAnalyzers::get).toList(),
                    HighlightQueryBuilders.translate(queryExpr, fieldAnalyzers, context.analysisRegistry()).query()
                )
            )
            .toList();
        HighlightConfig config = new HighlightConfig(
            HighlightQueryBuilders.queryText(queryExpr),
            options.preTag(),
            options.postTag(),
            options.encoder(),
            options.numberOfFragments(),
            options.fragmentSize(),
            options.noMatchSize(),
            HighlightOptions.BOUNDARY_SCANNER_WORD.equals(options.boundaryScanner()),
            options.boundaryScannerLocale(),
            HighlightOptions.ORDER_SCORE.equals(options.order()),
            analyzerName,
            options.maxAnalyzedOffset()
        ).withExecutionContext(analysisGroups, resolved.groupByIndex(), fieldNames);

        List<ExpressionEvaluator.Factory> fieldEvaluators = highlight.fields()
            .stream()
            .map(field -> EvalMapper.toEvaluator(context.foldCtx(), field, source.layout, context.analysisRegistry()))
            .toList();
        ExpressionEvaluator.Factory indexEvaluator = resolved.groupByIndex().isEmpty()
            ? null
            : EvalMapper.toEvaluator(context.foldCtx(), highlight.indexKey(), source.layout, context.analysisRegistry());

        Layout.Builder layoutBuilder = source.layout.builder();
        // Append one keyword column per highlighted field.
        // The generated attributes are appended in the same order as the ON fields,
        // so the operator's appended blocks line up with these layout channels.
        layoutBuilder.append(highlight.generatedFields());

        return source.with(new HighlightOperator.Factory(config, fieldEvaluators, indexEvaluator), layoutBuilder.build());
    }

    private PhysicalOperation planHashJoin(HashJoinExec join, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(join.left(), context);
        int positionsChannel = source.layout.numberOfChannels();
        LocalSourceExec localSourceExec = (LocalSourceExec) join.joinData();
        // The lookup operators never take ownership of these blocks: RowInTableLookupOperator builds its table from
        // them without keeping them, and ColumnLoadOperator copies the values it keeps into each driver's block factory
        Page localData = localSourceExec.supplier().peek();

        List<Attribute> addedFields = join.addedFields();
        Layout layout = source.layout.builder().append(addedFields).build();
        boolean hasMarker = addedFields.isEmpty() == false
            && Mapper.isJoinMarker(addedFields.getFirst())
            && localSourceExec.outputSet().contains(addedFields.getFirst()) == false;
        List<Attribute> fieldsToLoad = hasMarker ? addedFields.subList(1, addedFields.size()) : addedFields;

        RowInTableLookupOperator.Key[] keys = new RowInTableLookupOperator.Key[join.leftFields().size()];
        int[] blockMapping = new int[join.leftFields().size()];
        for (int k = 0; k < join.leftFields().size(); k++) {
            Attribute left = join.leftFields().get(k);
            Attribute right = join.rightFields().get(k);
            Block localField = null;
            List<Attribute> output = join.joinData().output();
            for (int l = 0; l < output.size(); l++) {
                if (output.get(l).name().equals(right.name())) {
                    localField = localData.getBlock(l);
                }
            }
            if (localField == null) {
                throw new IllegalArgumentException("can't find local data for [" + right + "]");
            }

            keys[k] = new RowInTableLookupOperator.Key(left.name(), localField);
            Layout.ChannelAndType input = source.layout.get(left.id());
            blockMapping[k] = input.channel();
        }

        // Load the "positions" of each match
        source = source.with(new RowInTableLookupOperator.Factory(keys, blockMapping, join.repeatedKeys(), join.source()), layout);
        if (join.repeatedKeys()) {
            // A probe row gets one position for each build row it matches: give each match a row of its own before loading its values.
            // Pages hold as many matches as LOOKUP JOIN's lookup pages, so a probe row with many matches doesn't make one huge page.
            source = source.with(new MvExpandOperator.Factory(positionsChannel, LookupQueryOperator.DEFAULT_MAX_PAGE_SIZE), layout);
        }

        // Load the "values" from each match
        var joinDataOutput = join.joinData().output();
        for (Attribute f : fieldsToLoad) {
            Block localField = null;
            for (int l = 0; l < joinDataOutput.size(); l++) {
                if (joinDataOutput.get(l).name().equals(f.name())) {
                    localField = localData.getBlock(l);
                }
            }
            if (localField == null) {
                throw new IllegalArgumentException("can't find local data for [" + f + "]");
            }
            source = source.with(
                new ColumnLoadOperator.Factory(new ColumnLoadOperator.Values(f.name(), localField), positionsChannel),
                layout
            );
        }

        if (hasMarker) {
            // The "positions" channel is requested as an added field; nothing to drop.
            return source;
        }
        // Drop the "positions" of the match
        List<Integer> projection = new ArrayList<>();
        IntStream.range(0, positionsChannel).boxed().forEach(projection::add);
        IntStream.range(positionsChannel + 1, positionsChannel + 1 + fieldsToLoad.size()).boxed().forEach(projection::add);
        return source.with(new ProjectOperatorFactory(projection), layout);
    }

    private PhysicalOperation planDistinctBy(DistinctByExec distinctBy, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(distinctBy.child(), context);
        var key = source.layout.get(distinctBy.key().id());
        if (key == null || PlannerUtils.toElementType(key.type()) != ElementType.INT) {
            throw new IllegalStateException("distinct-by requires non-null integer key, got [" + distinctBy.key() + "]");
        }

        return source.with(new DistinctByOperator.OrdinalIntKeyFactory(key.channel(), distinctBy.failOnDuplicate()), source.layout);
    }

    private PhysicalOperation planLookupJoin(LookupJoinExec join, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(join.left(), context);
        Layout layout = source.layout.builder().append(join.addedFields()).build();

        EsRelation esRelation = findEsRelation(join.lookup());
        if (esRelation == null || esRelation.indexMode() != IndexMode.LOOKUP) {
            throw new IllegalArgumentException("can't plan [" + join + "]");
        }

        // After enabling remote joins, we can have one of the two situations here:
        // 1. We've just got one entry - this should be the one relevant to the join, and it should be for this cluster
        // 2. We have got multiple entries - this means each cluster has its own one, and we should extract one relevant for this cluster
        Map.Entry<String, IndexProperties> entry;
        if (esRelation.indexProperties().size() == 1) {
            entry = esRelation.indexProperties().entrySet().iterator().next();
        } else {
            var maybeEntry = esRelation.indexProperties()
                .entrySet()
                .stream()
                .filter(e -> RemoteClusterAware.splitIndexName(e.getKey()).getClusterGroupingKey().equals(clusterAlias))
                .findFirst();
            entry = maybeEntry.orElseThrow(
                () -> new IllegalStateException(
                    "can't plan [" + join + "]: no matching index found " + EsqlCCSUtils.inClusterName(clusterAlias)
                )
            );
        }

        if (entry.getValue().indexMode() != IndexMode.LOOKUP) {
            throw new IllegalStateException("can't plan [" + join + "], found index with mode [" + entry.getValue().indexMode() + "]");
        }
        var indexSplit = RemoteClusterAware.splitIndexName(entry.getKey());
        // No prefix is ok, prefix with this cluster is ok, something else is not
        if (indexSplit.clusterAlias() != null && clusterAlias.equals(indexSplit.clusterAlias()) == false) {
            throw new IllegalStateException(
                "can't plan [" + join + "]: no matching index found " + EsqlCCSUtils.inClusterName(clusterAlias)
            );
        }
        String indexName = indexSplit.indexExpression();
        if (join.leftFields().size() != join.rightFields().size()) {
            throw new IllegalArgumentException("can't plan [" + join + "]: mismatching left and right field count");
        }
        List<MatchConfig> matchFields = new ArrayList<>(join.leftFields().size());
        for (int i = 0; i < join.leftFields().size(); i++) {
            TypedAttribute left = (TypedAttribute) join.leftFields().get(i);
            FieldAttribute right = (FieldAttribute) join.rightFields().get(i);
            Layout.ChannelAndType input = source.layout.get(left.id());
            if (input == null) {
                throw new IllegalArgumentException("can't plan [" + join + "][" + left + "]");
            }

            // TODO: Using exactAttribute was supposed to handle TEXT fields with KEYWORD subfields - but we don't allow these in lookup
            // indices, so the call to exactAttribute looks redundant now.
            String fieldName = right.exactAttribute().fieldName().string();

            // we support 2 types of joins: Field name joins and Expression joins
            // for Field name join, we do not ship any join on expression.
            // we built the Lucene query on the field name that is passed in the MatchConfig.fieldName
            // so for Field name we need to pass the attribute name from the right side, because that is needed to build the query
            // For expression joins, we pass an expression such as left_id > right_id.
            // So in this case we pass in left_id as the field name, because that is what we are shipping to the lookup node
            // The lookup node will replace that name, with the actual values for each row and perform the lookup join
            // We need to pass the left name, because we need to know what data we have shipped.
            // It is not acceptable to just use the left or right side of the operator because the same field can be joined multiple times
            // e.g. LOOKUP JOIN ON left_id < right_id_1 and left_id >= right_id_2
            // we want to be able to optimize this in the future and only ship the left_id once
            if (join.isOnJoinExpression()) {
                fieldName = left.name();
            }
            matchFields.add(new MatchConfig(fieldName, input));
        }
        boolean useStreamingOperator = shouldUseStreamingOperator(lookupFromIndexService, indexName);
        return source.with(
            new LookupFromIndexOperator.Factory(
                matchFields,
                sessionId,
                parentTask,
                context.queryPragmas().enrichMaxWorkers(),
                ctx -> lookupFromIndexService,
                esRelation.indexPattern(),
                indexName,
                join.addedFields().stream().map(f -> (NamedExpression) f).toList(),
                join.source(),
                join.right(),
                join.joinOnConditions(),
                useStreamingOperator,
                context.queryPragmas().exchangeBufferSize(),
                configuration.profile(),
                configuration
            ),
            layout
        );
    }

    private static final TransportVersion ESQL_LOOKUP_PLANNING = TransportVersion.fromName("esql_lookup_planning");

    /**
     * Determines whether streaming lookup should be used based on the {@link EsqlPlugin#LOOKUP_JOIN_STREAMING}
     * setting and the target nodes' transport versions.
     * Streaming lookup requires all target nodes to support the streaming protocol.
     */
    private boolean shouldUseStreamingOperator(LookupFromIndexService service, String indexName) {
        try {
            if (service.getClusterService().getClusterSettings().get(EsqlPlugin.LOOKUP_JOIN_STREAMING) == false) {
                return false;
            }

            ClusterState clusterState = service.getClusterService().state();

            // Resolve target nodes for the lookup index
            var projectState = service.getProjectResolver().getProjectState(clusterState);
            var shardIterators = service.getClusterService()
                .operationRouting()
                .searchShards(projectState, new String[] { indexName }, Map.of(), "_local");

            // Check ALL shard routings (primary + replicas) to ensure every node
            // that could potentially handle the lookup supports streaming
            for (ShardIterator shardIt : shardIterators) {
                for (ShardRouting shardRouting : shardIt) {
                    DiscoveryNode node = clusterState.nodes().get(shardRouting.currentNodeId());
                    Transport.Connection connection = service.getTransportService().getConnection(node);
                    TransportVersion nodeVersion = connection.getTransportVersion();
                    if (nodeVersion.supports(ESQL_LOOKUP_PLANNING) == false) {
                        logger.debug(
                            "Using non-streaming lookup operator: node [{}] has transport version [{}] which does not support [{}]",
                            node.getId(),
                            nodeVersion,
                            ESQL_LOOKUP_PLANNING
                        );
                        return false;
                    }
                }
            }
            return true;
        } catch (Exception e) {
            // If we can't determine the version, fall back to non-streaming for safety
            logger.debug("Failed to determine target node version for lookup, using non-streaming operator", e);
            return false;
        }
    }

    private static EsRelation findEsRelation(PhysicalPlan node) {
        if (node instanceof FragmentExec fragmentExec) {
            List<LogicalPlan> esRelations = fragmentExec.fragment().collectFirstChildren(x -> x instanceof EsRelation);
            if (esRelations.size() == 1) {
                return (EsRelation) esRelations.get(0);
            }
        }
        return null;
    }

    private PhysicalOperation planLocal(LocalSourceExec localSourceExec, LocalExecutionPlannerContext context) {
        Layout.Builder layout = new Layout.Builder();
        layout.append(localSourceExec.output());
        LocalSourceOperator.PageSupplier supplier = () -> localSourceExec.supplier().get();
        var operator = new LocalSourceOperator(supplier);
        return PhysicalOperation.fromSource(new LocalSourceFactory(() -> operator), layout.build());
    }

    private PhysicalOperation planMetricsInfo(MetricsInfoExec metricsInfoExec, LocalExecutionPlannerContext context) {
        if (metricsInfoExec.mode() == MetricsInfoExec.Mode.FINAL || metricsInfoExec.mode() == MetricsInfoExec.Mode.INTERMEDIATE) {
            return planMetricsInfoFinal(metricsInfoExec, context);
        }
        // INITIAL mode: extraction on data nodes.
        Attribute docAttr = FieldExtractExec.extractSourceAttributesFrom(metricsInfoExec.child());
        if (docAttr == null) {
            if (logger.isDebugEnabled()) {
                logger.debug(
                    "planMetricsInfo: no _doc attribute found in child [{}], outputSet [{}]; falling back to empty source",
                    metricsInfoExec.child().nodeName(),
                    metricsInfoExec.child().outputSet()
                );
            }
            return emptySourceForAttributes(metricsInfoExec.output());
        }
        // Step 1: Extract _tsid only
        FieldAttribute tsidAttr = new FieldAttribute(
            metricsInfoExec.source(),
            null,
            null,
            MetadataAttribute.TSID_FIELD,
            new EsField(MetadataAttribute.TSID_FIELD, DataType.TSID_DATA_TYPE, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
            true
        );

        FieldExtractExec tsidExtractExec = new FieldExtractExec(
            metricsInfoExec.source(),
            metricsInfoExec.child(),
            List.of(tsidAttr),
            MappedFieldType.FieldExtractPreference.DOC_VALUES
        );

        PhysicalOperation tsidSource = planFieldExtractNode(tsidExtractExec, context);

        // Step 2: Dedup by _tsid within each shard. The _tsid fixes the dimension names of a time series, and its metric names
        // too when they are a dimension, like _metric_names_hash in OTel data.
        PhysicalOperation dedupedSource = dedupTimeSeriesPerShard(tsidSource, docAttr, tsidAttr);

        // Step 3: Find which dimension and metric fields each sampled document has
        ReferenceAttribute indexAttr = new ReferenceAttribute(metricsInfoExec.source(), null, MetadataAttribute.INDEX, DataType.KEYWORD);
        ReferenceAttribute fieldNamesAttr = new ReferenceAttribute(metricsInfoExec.source(), null, "field_names", DataType.KEYWORD);
        Layout fieldSetsLayout = new Layout.Builder().append(List.of(indexAttr, fieldNamesAttr)).build();
        IndexedByShardId<? extends ShardContext> shardContexts = context.shardContexts;
        PhysicalOperation fieldSets = dedupedSource.with(
            new FieldPresenceOperator.Factory(
                shard -> createTimeSeriesFields(shardContexts.get(shard)),
                dedupedSource.layout.get(docAttr.id()).channel()
            ),
            fieldSetsLayout
        );

        Layout.Builder layoutBuilder = new Layout.Builder();
        layoutBuilder.append(metricsInfoExec.output());

        MetricsInfoOperator.MetricFieldLookup fieldLookup = createMetricFieldLookup(context.shardContexts);

        return fieldSets.with(
            new MetricsInfoOperator.Factory(
                fieldLookup,
                createDataStreamLookup(context.shardContexts),
                fieldSetsLayout.get(indexAttr.id()).channel(),
                fieldSetsLayout.get(fieldNamesAttr.id()).channel()
            ),
            layoutBuilder.build()
        );
    }

    /**
     * Builds the presence checks of every dimension and metric field of a shard's mapping. Runs on the driver thread that
     * reads the shard first, so it uses {@link ShardContext#existsQuery}, which leaves the shard's search context alone.
     */
    private FieldPresenceOperator.ShardFields createTimeSeriesFields(ShardContext shard) {
        String indexName = RemoteClusterAware.buildRemoteIndexName(clusterAlias, shard.indexSettings().getIndex().getName());
        IndexSearcher searcher = shard.searcher();
        List<FieldPresenceOperator.Field> fields = new ArrayList<>();
        if (shard.indexSettings().getMode().isTsdb()) {
            for (String fieldName : timeSeriesFieldNames(shard.mappingLookup())) {
                try {
                    // Bypasses the query cache, which could build a bitset per segment for each of the many fields.
                    Weight presence = searcher.rewrite(shard.existsQuery(fieldName))
                        .createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
                    fields.add(new FieldPresenceOperator.Field(fieldName, presence));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        return new FieldPresenceOperator.ShardFields(indexName, searcher.getIndexReader(), fields);
    }

    /**
     * The dimension and metric fields of a mapping. A dimension that groups several keys, like a {@code flattened}
     * field, contributes one field per dimension key.
     */
    private static List<String> timeSeriesFieldNames(MappingLookup mapping) {
        List<String> names = new ArrayList<>();
        for (FieldMapper mapper : mapping.dimensionFieldMappers().values()) {
            MappedFieldType fieldType = mapper.fieldType();
            if (fieldType.dimensions().isEmpty()) {
                names.add(fieldType.name());
            } else {
                for (String key : fieldType.dimensions()) {
                    names.add(fieldType.name() + "." + key);
                }
            }
        }
        for (FieldMapper mapper : mapping.metricFieldMappers().values()) {
            names.add(mapper.fieldType().name());
        }
        return names;
    }

    /**
     * FINAL mode: runs on the coordinator. Reads the 6-column MetricsInfo output from the
     * exchange (produced by data-node INITIAL phases) and merges rows by metric signature.
     */
    private PhysicalOperation planMetricsInfoFinal(MetricsInfoExec metricsInfoExec, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(metricsInfoExec.child(), context);

        List<Attribute> outputAttrs = metricsInfoExec.output();
        int[] channels = new int[outputAttrs.size()];
        for (int i = 0; i < outputAttrs.size(); i++) {
            channels[i] = source.layout.get(outputAttrs.get(i).id()).channel();
        }

        Layout.Builder layoutBuilder = new Layout.Builder();
        layoutBuilder.append(outputAttrs);

        return source.with(new MetricsInfoOperator.FinalFactory(channels), layoutBuilder.build());
    }

    private PhysicalOperation planTsInfo(TsInfoExec tsInfoExec, LocalExecutionPlannerContext context) {
        if (tsInfoExec.mode() == TsInfoExec.Mode.FINAL || tsInfoExec.mode() == TsInfoExec.Mode.INTERMEDIATE) {
            return planTsInfoFinal(tsInfoExec, context);
        }
        // INITIAL mode: extraction on data nodes.
        Attribute docAttr = FieldExtractExec.extractSourceAttributesFrom(tsInfoExec.child());
        if (docAttr == null) {
            if (logger.isDebugEnabled()) {
                logger.debug(
                    "planTsInfo: no _doc attribute found in child [{}], outputSet [{}]; falling back to empty source",
                    tsInfoExec.child().nodeName(),
                    tsInfoExec.child().outputSet()
                );
            }
            return emptySourceForAttributes(tsInfoExec.output());
        }
        // Step 1: Extract _tsid only
        FieldAttribute tsidAttr = new FieldAttribute(
            tsInfoExec.source(),
            null,
            null,
            MetadataAttribute.TSID_FIELD,
            new EsField(MetadataAttribute.TSID_FIELD, DataType.TSID_DATA_TYPE, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
            true
        );

        FieldExtractExec tsidExtractExec = new FieldExtractExec(
            tsInfoExec.source(),
            tsInfoExec.child(),
            List.of(tsidAttr),
            MappedFieldType.FieldExtractPreference.DOC_VALUES
        );

        PhysicalOperation tsidSource = planFieldExtractNode(tsidExtractExec, context);

        // Step 2: Dedup by _tsid within each shard
        PhysicalOperation dedupedSource = dedupTimeSeriesPerShard(tsidSource, docAttr, tsidAttr);
        int sampleRows = tsInfoSampleRows(tsInfoExec.limit(), context.plannerSettings());
        if (sampleRows != TsInfoOperator.NO_LIMIT) {
            dedupedSource = dedupedSource.with(new LimitOperator.Factory(sampleRows), dedupedSource.layout);
        }

        // Step 3: Extract _timeseries metadata and _index
        FieldAttribute metadataSourceAttr = new FieldAttribute(
            tsInfoExec.source(),
            null,
            null,
            "_timeseries_metadata",
            new FunctionEsField(
                new EsField(SourceFieldMapper.NAME, DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.DIMENSION),
                DataType.KEYWORD,
                new BlockLoaderFunctionConfig.TimeSeriesMetadata(true, Set.of())
            ),
            true
        );

        FieldAttribute indexAttr = new FieldAttribute(
            tsInfoExec.source(),
            null,
            null,
            MetadataAttribute.INDEX,
            new EsField(MetadataAttribute.INDEX, DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
            true
        );

        FieldExtractExec metadataExtractExec = new FieldExtractExec(
            tsInfoExec.source(),
            tsidExtractExec,
            List.of(metadataSourceAttr, indexAttr),
            MappedFieldType.FieldExtractPreference.NONE
        );

        PhysicalOperation sourceWithMetadata = physicalOperationProviders.fieldExtractPhysicalOperation(
            metadataExtractExec,
            dedupedSource,
            context
        );

        int metadataSourceChannel = sourceWithMetadata.layout.get(metadataSourceAttr.id()).channel();
        int indexChannel = sourceWithMetadata.layout.get(indexAttr.id()).channel();

        Layout.Builder layoutBuilder = new Layout.Builder();
        layoutBuilder.append(tsInfoExec.output());

        MetricsInfoOperator.MetricFieldLookup fieldLookup = createMetricFieldLookup(context.shardContexts);

        return sourceWithMetadata.with(
            new TsInfoOperator.Factory(
                fieldLookup,
                createDataStreamLookup(context.shardContexts),
                metadataSourceChannel,
                indexChannel,
                context.plannerSettings().tsInfoPartialEmitThreshold(),
                ByteSizeValue.ofBytes(Operator.TARGET_PAGE_SIZE)
            ),
            layoutBuilder.build()
        );
    }

    private static int tsInfoSampleRows(Integer limit, PlannerSettings plannerSettings) {
        if (limit == null) {
            return TsInfoOperator.NO_LIMIT;
        }
        long sampleRows = Math.max(plannerSettings.tsInfoSampleMinRows(), (long) limit * plannerSettings.tsInfoSampleLimitMultiplier());
        return (int) Math.min(sampleRows, Integer.MAX_VALUE);
    }

    /**
     * FINAL mode: runs on the coordinator. Reads the 7-column TsInfo output from the
     * exchange (produced by data-node INITIAL phases) and merges rows by ts signature.
     */
    private PhysicalOperation planTsInfoFinal(TsInfoExec tsInfoExec, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(tsInfoExec.child(), context);

        List<Attribute> outputAttrs = tsInfoExec.output();
        int[] channels = new int[outputAttrs.size()];
        for (int i = 0; i < outputAttrs.size(); i++) {
            channels[i] = source.layout.get(outputAttrs.get(i).id()).channel();
        }

        Layout.Builder layoutBuilder = new Layout.Builder();
        layoutBuilder.append(outputAttrs);

        int limit = switch (tsInfoExec.mode()) {
            case FINAL -> tsInfoExec.limit() == null ? TsInfoOperator.NO_LIMIT : tsInfoExec.limit();
            case INTERMEDIATE -> tsInfoSampleRows(tsInfoExec.limit(), context.plannerSettings());
            case INITIAL -> throw new IllegalStateException("unexpected mode [" + tsInfoExec.mode() + "]");
        };
        return source.with(
            new TsInfoOperator.FinalFactory(channels, limit, ByteSizeValue.ofBytes(Operator.TARGET_PAGE_SIZE)),
            layoutBuilder.build()
        );
    }

    /**
     * Drops the repeated rows of each time series within a shard. Deduplicating across shards would be wrong: a time series
     * exists in every backing index it was written to, and each of those indices contributes its own data stream and
     * mapping to {@code METRICS_INFO} and {@code TS_INFO}.
     */
    private static PhysicalOperation dedupTimeSeriesPerShard(PhysicalOperation source, Attribute docAttr, Attribute tsidAttr) {
        int docChannel = source.layout.get(docAttr.id()).channel();
        int tsidChannel = source.layout.get(tsidAttr.id()).channel();
        return source.with(new DistinctByOperator.BytesRefKeyPerShardFactory(docChannel, tsidChannel), source.layout);
    }

    private PhysicalOperation emptySourceForAttributes(List<Attribute> attributes) {
        Layout.Builder layout = new Layout.Builder();
        layout.append(attributes);
        LocalSourceOperator.PageSupplier empty = () -> null;
        return PhysicalOperation.fromSource(new LocalSourceFactory(() -> new LocalSourceOperator(empty)), layout.build());
    }

    private Map<String, String> createDataStreamLookup(IndexedByShardId<? extends ShardContext> shardContexts) {
        Map<String, String> dataStreamsByIndex = new HashMap<>();
        for (ShardContext shard : shardContexts.iterable()) {
            String indexName = RemoteClusterAware.buildRemoteIndexName(clusterAlias, shard.indexSettings().getIndex().getName());
            dataStreamsByIndex.computeIfAbsent(indexName, name -> resolveDataStreamName(projectMetadata, name));
        }
        return Map.copyOf(dataStreamsByIndex);
    }

    /**
     * Resolves the parent data stream from the local project's metadata while preserving the query's cluster qualifier.
     * Returns {@code null} for missing or standalone indices so the lookup stores only data-stream membership.
     */
    @Nullable
    static String resolveDataStreamName(ProjectMetadata projectMetadata, String indexName) {
        var split = RemoteClusterAware.splitIndexName(indexName);
        var index = projectMetadata.getIndicesLookup().get(split.indexExpression());
        if (index == null || index.getParentDataStream() == null) {
            return null;
        }
        return RemoteClusterAware.buildRemoteIndexName(split.clusterAlias(), index.getParentDataStream().getName());
    }

    private MetricsInfoOperator.MetricFieldLookup createMetricFieldLookup(IndexedByShardId<? extends ShardContext> shardContexts) {
        Map<String, MappingLookup> mappingsByIndex = new HashMap<>();
        for (ShardContext shard : shardContexts.iterable()) {
            if (shard.indexSettings().getMode().isTsdb()) {
                mappingsByIndex.putIfAbsent(shard.indexSettings().getIndex().getName(), shard.mappingLookup());
            }
        }

        return (indexName, fieldName) -> {
            String localIndexName = RemoteClusterAware.splitIndexName(indexName).indexExpression();
            MappingLookup mappingLookup = mappingsByIndex.get(localIndexName);
            if (mappingLookup == null) {
                return null;
            }
            MappedFieldType fieldType = mappingLookup.getFieldType(fieldName);
            if (fieldType == null) {
                return null;
            }
            TimeSeriesParams.MetricType tsMetricType = fieldType.getMetricType();
            if (tsMetricType == null) {
                return null;
            }
            String unit = fieldType.meta().get("unit");
            if (unit != null && unit.isBlank()) {
                unit = null;
            }
            return new MetricFieldInfo(fieldName, indexName, fieldType.typeName(), tsMetricType.toString(), unit);
        };
    }

    /**
     * Plans a generic external source using the OperatorFactoryRegistry.
     *
     * <p>This method uses the registry to create the appropriate operator factory based on
     * the source type and path. The registry will:
     * <ol>
     *   <li>Check if a plugin has registered a custom factory for the source type</li>
     *   <li>Fall back to the generic AsyncExternalSourceOperatorFactory using
     *       storage and format registries</li>
     * </ol>
     *
     * @param externalSource the external source physical plan node
     * @param context the planner context
     * @return the physical operation
     */
    private PhysicalOperation planExternalSource(ExternalSourceExec externalSource, LocalExecutionPlannerContext context) {
        // Federation gate, operator-build backstop. This is where an external source becomes a running operator, so
        // enforcing here refuses any already-rewritten ExternalSourceExec that reaches a node without federation
        // regardless of who planned the query: an enabled coordinator, a remote cluster in CCS/CPS, or an enabled
        // coordinator during a rolling restart that has not yet reached this node. An external request arriving at a
        // data node is already refused earlier, in DataNodeComputeHandler.handleExternalSourceRequest, which also
        // covers the plans this backstop cannot see because local planning folded the source away. The coordinator
        // FROM <dataset> path is closed earlier by the DatasetResolver gate; a source planned from a path rather than a
        // dataset bypasses that gate and is stopped only here, after its planning-time source resolution and split discovery
        // have run.
        Federation.ensureEnabled(settings);

        Layout.Builder layout = new Layout.Builder();
        layout.append(externalSource.output());

        int pageSize = externalSourcePageSize(
            context.queryPragmas().pageSize(),
            externalSource.estimatedRowSize(),
            // An explicit page_size ignores the width, so skip the statistics scan it would cost.
            context.queryPragmas().pageSize() > 0 ? null : externalReaderRowBytes(externalSource)
        );

        if (operatorFactoryRegistry == null) {
            throw new IllegalStateException("OperatorFactoryRegistry is required for external sources");
        }
        // The plan carries the source type, but registered dataset settings are only valid with the file source factory.
        // Only that factory hands the columns to expand to its reader. Any other would read one row per source row.
        if (operatorFactoryRegistry.isFileSourceFactory(externalSource.sourceType()) == false) {
            if (externalSource.datasetName() != null) {
                throw new IllegalArgumentException(
                    "external dataset ["
                        + externalSource.datasetName()
                        + "] cannot be read through non-file source type ["
                        + externalSource.sourceType()
                        + "]"
                );
            }
            // The planner, not the query, gives a scan columns to expand, so a source that cannot read them is its mistake
            if (externalSource.expandedColumns().isEmpty() == false) {
                throw new IllegalStateException(
                    "source type ["
                        + externalSource.sourceType()
                        + "] cannot expand "
                        + externalSource.expandedColumns().stream().map(DatasetField::name).toList()
                );
            }
        }

        StoragePath path = StoragePath.of(externalSource.sourcePath());
        List<String> projectedColumns = new ArrayList<>();
        for (Attribute attr : externalSource.output()) {
            projectedColumns.add(attr.name());
        }

        // ProjectAwayColumns inserts a single synthetic attribute when all real columns are pruned.
        // Treat it the same as empty, so the decoder takes the row-count-only fast path. Columns to expand still reach the
        // reader through expandedColumns below, so the read still gives one row per element.
        if (projectedColumns.size() == 1 && ProjectAwayColumns.ALL_FIELDS_PROJECTED.equals(projectedColumns.getFirst())) {
            projectedColumns = List.of();
        }

        int pushedLimit = externalSource.pushedLimit();
        boolean filterPushed = externalSource.pushedFilter() != null;

        FileList fileList = externalSource.fileList();
        int splitCount = externalSource.splits().size();
        ListingContinuation listingContinuation = externalSource.listingContinuation();
        RemoteSplitSource remoteSplitSource = externalCompute.remoteSplitSource();
        boolean hasDynamicSplitSource = remoteSplitSource != null;
        ExternalSliceQueue sliceQueue = null;

        /*
         * Whenever explicit splits are assigned to this instance, route execution through the slice queue so
         * the operator reads exactly those splits (expanding a single coalesced split into its leaf
         * FileSplits). This must hold even when a resolved FileList is also present — the coordinator keeps
         * one, but a data node does not (it isn't serialized). Falling through to the resolved-FileList
         * multi-file read when splits are assigned would re-read the entire glob behind the assigned splits,
         * double-counting the rows the slice-queue instances also read. The multi-file read path is therefore
         * only for the no-splits case, where this instance owns the whole resolved FileList.
         * <p>
         * A paged-listing continuation or remote split broker keeps the slice-queue path open even when the
         * initial seed has zero splits: refill may still deliver work. instanceCount stays at least 1 so one driver starts.
         */
        boolean useSliceQueue = splitCount > 0 || listingContinuation != null || hasDynamicSplitSource;
        int taskConcurrency = context.queryPragmas().taskConcurrency(context.settings());
        int maxConcurrentOpenSegments = context.queryPragmas().maxConcurrentOpenSegments();
        ExternalScanShape shape = externalScanShape(
            externalSource,
            taskConcurrency,
            context.reducingExternalScan(),
            false,
            pageSize,
            maxConcurrentOpenSegments,
            hasDynamicSplitSource
        );
        int instanceCount = shape.instanceCount();
        int filteredLimitRampStart = shape.filteredLimitRampStart();
        if (useSliceQueue) {
            if (hasDynamicSplitSource) {
                sliceQueue = ExternalSliceQueue.forRemotePull(
                    externalSource.splits(),
                    (isCancelled, listener) -> remoteSplitSource.puller().pull(remoteSplitSource.ref(), isCancelled, listener),
                    shape.lowWater()
                );
            } else {
                sliceQueue = new ExternalSliceQueue(externalSource.splits(), listingContinuation, shape.lowWater(), shape.coalesceFloor());
                if (listingContinuation != null && listingContinuation.pagedStatsFoldSpec() != null) {
                    context.pagedStatsQueues().put(externalSource, sliceQueue);
                }
            }
        }
        int effectiveBufferSize = shape.bufferPages();
        // Hive-style partition column names from the serialized PARTITION_COLUMNS_KEY stamp via the
        // node-safe accessor, not the fileList: on a data node the resolved FileList is not serialized
        // (see the slice-queue note above), so reading it there yields nothing, whereas the stamp
        // travels with the relation. VirtualColumnIterator materialises each as a constant block even
        // when only a partition column is projected (e.g., COUNT(p) that safe-missed to a scan):
        // otherwise the operator treats it as a data column, the reader emits a 0-block page, and the
        // downstream aggregator reads a non-existent block. The assert checks that on the coordinator
        // (where the fileList is resolved) the stamp already covers every fileList partition name.
        Set<String> partitionColumnNames = externalSource.partitionColumnNames();
        assert fileList == null
            || fileList.partitionMetadata() == null
            || partitionColumnNames.containsAll(fileList.partitionMetadata().partitionColumns().keySet())
            : "partition stamp "
                + partitionColumnNames
                + " is missing resolved fileList partition columns "
                + fileList.partitionMetadata().partitionColumns().keySet();

        SourceOperatorContext operatorContext = SourceOperatorContext.builder()
            .sourceType(externalSource.sourceType())
            .path(path)
            .projectedColumns(projectedColumns)
            .attributes(externalSource.output())
            // Projection-independent, unlike attributes(): a read-configuration identity must not vary with what the query
            // selects, or a coordinator and a data node would derive different identities for the same read.
            .unifiedSchema(externalSource.unifiedSchema())
            .batchSize(externalReaderBatchSize(pageSize, pushedLimit, filterPushed, instanceCount))
            .maxBufferSize(effectiveBufferSize)
            .rowLimit(pushedLimit)
            .executor(attributedExecutor(externalSource.datasetName()))
            .fileReadExecutor(attributedFileReadExecutor(externalSource.datasetName()))
            .queryId(externalCompute.queryId())
            .config(externalSource.config())
            .declaredReadSpec(externalSource.declaredReadSpec())
            .sourceMetadata(externalSource.sourceMetadata())
            .pushedFilter(externalSource.pushedFilter())
            .pushedExpressions(externalSource.pushedExpressions())
            .pruningConditions(externalSource.pruningConditions())
            .expandedColumns(externalSource.expandedColumns())
            .fileList(fileList)
            .schemaMap(externalSource.schemaMap())
            .partitionColumnNames(partitionColumnNames)
            .sliceQueue(sliceQueue)
            .parsingParallelism(context.queryPragmas().parsingParallelism(context.settings()))
            .maxConcurrentOpenSegments(maxConcurrentOpenSegments)
            .maxRecordBytes(Math.toIntExact(context.queryPragmas().maxRecordSize().getBytes()))
            .parallelism(instanceCount)
            .filteredLimitRampStart(filteredLimitRampStart)
            .deferredExtraction(externalSource.deferredExtraction())
            .minTransportVersion(minTransportVersion)
            .build();

        SourceOperator.SourceOperatorFactory factory = operatorFactoryRegistry.factory(operatorContext);
        annotateDatasetLabel(externalSource, factory);
        context.driverParallelism(new DriverParallelism(DriverParallelism.Type.DATA_PARALLELISM, instanceCount));
        return PhysicalOperation.fromSource(factory, layout.build());
    }

    private Executor attributedExecutor(@Nullable String datasetName) {
        return chargedOrSelf(operatorFactoryRegistry.executor(), externalCompute.loadFor(datasetName));
    }

    private Executor attributedFileReadExecutor(@Nullable String datasetName) {
        return chargedOrSelf(operatorFactoryRegistry.fileReadExecutor(), externalCompute.ioTargetFor(datasetName));
    }

    private static Executor chargedOrSelf(Executor executor, @Nullable TaskLoadAttribution.Target target) {
        return target == null ? executor : TaskLoadAttribution.charging(executor, target);
    }

    private static void annotateDatasetLabel(ExternalSourceExec externalSource, SourceOperator.SourceOperatorFactory factory) {
        if (!(factory instanceof AsyncExternalSourceOperatorFactory asyncFactory)) {
            return;
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> ctx = externalSource.config() == null
            ? null
            : (Map<String, Object>) externalSource.config().get(ExternalSourceResolver.DATASET_CONTEXT_KEY);
        String datasetName = externalSource.datasetName();
        String datasourceName = ctx == null ? null : (String) ctx.get("datasource");
        String datasourceType = ctx == null ? null : (String) ctx.get("type");
        if (datasetName == null && datasourceName == null) {
            return;
        }
        asyncFactory.setDatasetContext(datasetName, datasourceName, datasourceType);
    }

    private PhysicalOperation planShow(ShowExec showExec) {
        Layout.Builder layout = new Layout.Builder();
        layout.append(showExec.output());
        return PhysicalOperation.fromSource(new ShowOperator.ShowOperatorFactory(showExec.values()), layout.build());
    }

    private PhysicalOperation planEqlSource(EqlSourceExec eqlSource, LocalExecutionPlannerContext context) {
        Layout.Builder layout = new Layout.Builder();
        layout.append(eqlSource.output());
        assert executionInfo != null : "an EQL source is planned on the coordinator, which has the execution info";
        String[] pattern = Strings.splitStringByCommaToArray(eqlSource.indices());
        String[] indices = EqlRequests.searchableIndices(pattern, executionInfo, crossProjectEnabled);
        Set<String> searchedClusters = EqlRequests.searchedClusters(indices, executionInfo.clusterAliases(), crossProjectEnabled);
        EqlSearchRequest request = indices.length == 0 ? null : eqlRequest(eqlSource, indices);
        int rowSize = 0;
        for (Attribute attribute : eqlSource.output()) {
            if (attribute.dataType() != DataType.UNSUPPORTED) {
                rowSize += attribute.dataType().estimatedSize();
            }
        }
        return PhysicalOperation.fromSource(
            new EqlSourceOperator.Factory(
                client,
                request,
                searchedClusters,
                eqlSource.mode(),
                eqlSource.output(),
                context.pageSize(eqlSource, Math.max(1, rowSize)),
                context.plannerSettings().valuesLoadingJumboSize().getBytes(),
                eqlSource.source(),
                request != null && EqlRequests.usesDefaultSize(eqlSource.options(), eqlSource.pushedLimit()),
                exchangeSinkSupplier != null,
                executionInfo
            ),
            layout.build()
        );
    }

    private EqlSearchRequest eqlRequest(EqlSourceExec eqlSource, String[] indices) {
        EqlSearchRequest request = EqlRequests.build(
            eqlSource.query(),
            String.join(",", indices),
            eqlSource.output(),
            eqlSource.options(),
            eqlSource.pushedLimit(),
            new EqlRequests.EnclosingQuery(
                // Bridge the enclosing ES|QL query's own contracts so an EQL source honors them like FROM does.
                configuration.allowPartialResults(),
                crossProjectEnabled,
                QuerySettings.PROJECT_ROUTING.get(configuration.resolvedSettings()),
                eqlSource.requestFilter()
            )
        );
        // Reuse the coordinator's already-fetched field-caps so the EQL engine skips its own resolution; a null carrier
        // (none retained) falls back to the EQL engine resolving field-caps itself. The EQL engine self-defends against
        // runtime mappings (which would change the mapping it sees) by ignoring the reuse in that case, so the planner
        // just hands over what it has. This is a read, not a consume, so every branch of a FORK that re-runs this source
        // reuses the same resolution.
        FieldCapabilitiesResponse preResolved = eqlSource.preResolvedFieldCaps();
        if (preResolved != null) {
            request.preResolvedFieldCaps(preResolved);
        }
        return request;
    }

    private PhysicalOperation planProject(ProjectExec project, LocalExecutionPlannerContext context) {
        var source = plan(project.child(), context);
        return planProject(project, source);
    }

    public static PhysicalOperation planProject(ProjectExec project, PhysicalOperation source) {
        List<? extends NamedExpression> projections = project.projections();
        List<Integer> projectionList = new ArrayList<>(projections.size());

        Layout.Builder layout = new Layout.Builder();
        for (NamedExpression ne : projections) {
            NameId inputId = ne instanceof Alias a ? ((NamedExpression) a.child()).id() : ne.id();
            Layout.ChannelAndType input = source.layout.get(inputId);
            if (input == null) {
                throw new IllegalStateException("can't find input for [" + ne + "]");
            }
            layout.append(ne);
            projectionList.add(input.channel());
        }

        return source.with(new ProjectOperatorFactory(projectionList), layout.build());
    }

    /**
     * Plans a filter that searches children of the expansion below it, see {@link NestedChildSearch}: the expansion also gives the
     * child document of each row, which the searches read, and the filter drops that column.
     */
    private PhysicalOperation planChildSearchFilter(
        FilterExec filter,
        NestedChildSearch.Search search,
        LocalExecutionPlannerContext context
    ) {
        ReferenceAttribute childDocs = new ReferenceAttribute(
            Source.EMPTY,
            null,
            Attribute.rawTemporaryName("child_doc"),
            DataType.DOC_DATA_TYPE
        );
        context.childDocsByExpansion().put(search.expand(), childDocs);
        FilterExec childSearch = new FilterExec(filter.source(), filter.child(), search.wrap(filter.condition(), childDocs));
        PhysicalOperation filtered = planFilter(childSearch, context);
        List<Integer> channels = filter.output().stream().map(attribute -> filtered.layout.get(attribute.id()).channel()).toList();
        return filtered.with(new ProjectOperatorFactory(channels), new Layout.Builder().append(filter.output()).build());
    }

    private PhysicalOperation planFilter(FilterExec filter, LocalExecutionPlannerContext context) {
        NestedChildSearch.Search search = NestedChildSearch.of(filter);
        if (search != null) {
            return planChildSearchFilter(filter, search, context);
        }
        PhysicalOperation source = plan(filter.child(), context);
        // Scoring normally needs a data node, which can run the query against the resulting docs. A runtime search is the
        // exception: it scores per row from the values in the page, so it also contributes on the coordinator.
        if (PlannerUtils.usesScoring(filter) == false
            || (context.shardContexts.isEmpty() && scoresWithoutShards(filter.condition()) == false)) {
            return planFilterCondition(source, filter.condition(), context);
        }
        Attribute scoreAttribute = null;

        for (Attribute attribute : filter.output()) {
            if (MetadataAttribute.isScoreAttribute(attribute)) {
                scoreAttribute = attribute;
            }
        }
        assert scoreAttribute != null : "Couldn't find _score attribute in a WHERE clause";

        // A filter adds its searches' scores only once it has filtered. So that a predicate on _score sees the scores of the
        // searches outside its own conjunct, as it sees the score of a search Lucene runs at the source, plan in stages: the
        // conjuncts that don't read _score, then those that read it alongside a search, then those that only read it.
        boolean holdsSearch = FullTextFunction.containsScoringSearch(filter.condition());
        List<Expression> searchConditions = new ArrayList<>();
        List<Expression> searchConditionsReadingScore = new ArrayList<>();
        List<Expression> scorePredicates = new ArrayList<>();
        for (Expression conjunct : Predicates.splitAnd(filter.condition())) {
            if (holdsSearch == false || conjunct.anyMatch(MetadataAttribute::isScoreAttribute) == false) {
                searchConditions.add(conjunct);
            } else if (FullTextFunction.containsScoringSearch(conjunct)) {
                searchConditionsReadingScore.add(conjunct);
            } else {
                scorePredicates.add(conjunct);
            }
        }
        if (searchConditionsReadingScore.isEmpty() && scorePredicates.isEmpty()) {
            return planScoredFilter(source, filter.condition(), scoreAttribute, context);
        }
        PhysicalOperation filterOperation = source;
        if (searchConditions.isEmpty() == false) {
            Expression condition = Predicates.combineAnd(searchConditions);
            filterOperation = FullTextFunction.containsScoringSearch(condition)
                ? planScoredFilter(filterOperation, condition, scoreAttribute, context)
                : planFilterCondition(filterOperation, condition, context);
        }
        if (searchConditionsReadingScore.isEmpty() == false) {
            filterOperation = planScoredFilter(
                filterOperation,
                Predicates.combineAnd(searchConditionsReadingScore),
                scoreAttribute,
                context
            );
        }
        if (scorePredicates.isEmpty() == false) {
            filterOperation = planFilterCondition(filterOperation, Predicates.combineAnd(scorePredicates), context);
        }
        return filterOperation;
    }

    /**
     * Filters on {@code condition}, then adds the scores of its searches to {@code _score} for the rows that pass.
     */
    private static PhysicalOperation planScoredFilter(
        PhysicalOperation source,
        Expression condition,
        Attribute scoreAttribute,
        LocalExecutionPlannerContext context
    ) {
        PhysicalOperation filterOperation = planFilterCondition(source, condition, context);
        int scoreBlock = filterOperation.layout.get(scoreAttribute.id()).channel();
        return filterOperation.with(
            new ScoreOperator.ScoreOperatorFactory(
                ScoreMapper.toScorer(
                    condition,
                    context.shardContexts,
                    EvalMapper.toEvaluatorContext(
                        context.foldCtx(),
                        filterOperation.layout,
                        context.shardContexts,
                        context.analysisRegistry(),
                        context.plannerSettings
                    )
                ),
                scoreBlock
            ),
            filterOperation.layout
        );
    }

    private static PhysicalOperation planFilterCondition(
        PhysicalOperation source,
        Expression condition,
        LocalExecutionPlannerContext context
    ) {
        // TODO: should this be extracted into a separate eval block?
        return source.with(
            new FilterOperatorFactory(
                EvalMapper.toEvaluator(
                    context.foldCtx(),
                    condition,
                    source.layout,
                    context.shardContexts,
                    context.analysisRegistry(),
                    context.plannerSettings
                )
            ),
            source.layout
        );
    }

    /**
     * Whether {@code condition} contains a scoring contributor that can be evaluated without a shard context, which
     * today means a runtime full-text search.
     */
    private static boolean scoresWithoutShards(Expression condition) {
        return condition.anyMatch(e -> e instanceof FullTextFunction ftf && ftf.isRuntimeSearch() && ftf.contributesToScore());
    }

    private PhysicalOperation planInsertEmptyBuckets(InsertEmptyBucketsExec insertEmptyBuckets, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(insertEmptyBuckets.child(), context);

        SequencedMap<Integer, InsertEmptyBucketsOperator.BucketCursorFactory> bucketChannels = new LinkedHashMap<>();
        insertEmptyBuckets.buckets().forEach((attribute, bucket) -> {
            Layout.ChannelAndType channelAndType = source.layout().get(attribute.id());
            if (channelAndType != null) {
                bucketChannels.put(channelAndType.channel(), bucketCursorFactory(bucket, context.foldCtx));
            }
        });

        List<Integer> groupChannels = insertEmptyBuckets.groups()
            .stream()
            .map(group -> getAttributeChannel(group, source.layout(), "InsertEmptyBuckets group must be an attribute"))
            .toList();

        // One entry per value channel (= every input channel that is neither a bucket nor a group).
        Map<Integer, InsertEmptyBucketsOperator.DefaultValue> defaultValues = new HashMap<>();
        if (insertEmptyBuckets.defaultValues() != null) {
            insertEmptyBuckets.defaultValues().forEach((attribute, defaultValue) -> {
                Layout.ChannelAndType channelAndType = source.layout().get(attribute.id());
                if (channelAndType != null) {
                    defaultValues.put(channelAndType.channel(), defaultValue);
                }
            });
        }
        List<Layout.ChannelSet> inverse = source.layout.inverse();
        for (int channel = 0; channel < source.layout.numberOfChannels(); channel++) {
            if (bucketChannels.containsKey(channel) || groupChannels.contains(channel) || defaultValues.containsKey(channel)) {
                continue;
            }
            defaultValues.put(
                channel,
                new InsertEmptyBucketsOperator.DefaultValue(PlannerUtils.toElementType(inverse.get(channel).type()), null)
            );
        }

        return source.with(
            new InsertEmptyBucketsOperator.Factory(
                bucketChannels,
                groupChannels,
                defaultValues,
                context.pageSize(insertEmptyBuckets, insertEmptyBuckets.estimatedRowSize())
            ),
            source.layout
        );
    }

    private static InsertEmptyBucketsOperator.BucketCursorFactory bucketCursorFactory(Bucket bucket, FoldContext foldCtx) {
        return switch (bucket.dataType()) {
            case DATETIME, DATE_NANOS -> new InsertEmptyBucketsOperator.DateCursorFactory(
                bucket.getDateRoundingOrNull(foldCtx),
                bucket.rangeFromMillis(foldCtx),
                bucket.rangeToMillis(foldCtx),
                bucket.dataType() == DataType.DATE_NANOS
            );
            case DOUBLE -> new InsertEmptyBucketsOperator.NumericCursorFactory(
                bucket.getNumberRoundTo(foldCtx),
                ((Number) Foldables.valueOf(foldCtx, bucket.from())).doubleValue(),
                ((Number) Foldables.valueOf(foldCtx, bucket.to())).doubleValue()
            );
            default -> throw new EsqlIllegalArgumentException("unexpected data type [{}]", bucket.dataType());
        };
    }

    private PhysicalOperation planLimit(LimitExec limit, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(limit.child(), context);
        LimitOperator.Factory factory = new LimitOperator.Factory((Integer) limit.limit().fold(context.foldCtx));
        observeExternalLimit(limit.child(), source.sourceOperatorFactory, factory);
        return source.with(factory, source.layout);
    }

    /**
     * Installs the downstream limiter on an external source when {@code child} is a
     * {@link FilterExec} / {@link EvalExec} / {@link ProjectExec} chain over
     * {@link ExternalSourceExec}. Pushed LIMIT still wires; the source ignores
     * observed remaining when it owns a {@code sourceLimiter}.
     */
    static void observeExternalLimit(PhysicalPlan child, SourceOperatorFactory sourceFactory, LimitOperator.Factory limitFactory) {
        if (canObserveExternalLimit(child) == false) {
            return;
        }
        if (sourceFactory instanceof AsyncExternalSourceOperatorFactory aesof) {
            aesof.setObservedLimiter(limitFactory.limiter());
        } else if (sourceFactory instanceof AsyncConnectorSourceOperatorFactory acsof) {
            acsof.setObservedLimiter(limitFactory.limiter());
        }
    }

    /**
     * True when {@code plan} is an {@link ExternalSourceExec} reached through only
     * {@link FilterExec} / {@link EvalExec} / {@link ProjectExec}. Aggregates, {@code MV_EXPAND},
     * joins, and {@code LIMIT BY} sit between LIMIT and the source too often for a remaining-row
     * observation to be meaningful.
     */
    static boolean canObserveExternalLimit(PhysicalPlan plan) {
        return observedExternalSource(plan) != null;
    }

    static boolean hasObservedExternalLimit(PhysicalPlan plan, ExternalSourceExec target) {
        boolean[] observed = new boolean[1];
        plan.forEachDown(LimitExec.class, limit -> {
            if (observed[0] == false && observedExternalSource(limit.child()) == target) {
                observed[0] = true;
            }
        });
        return observed[0];
    }

    @Nullable
    private static ExternalSourceExec observedExternalSource(PhysicalPlan plan) {
        PhysicalPlan p = plan;
        while (true) {
            if (p instanceof ExternalSourceExec source) {
                return source;
            }
            if (p instanceof FilterExec || p instanceof EvalExec || p instanceof ProjectExec) {
                p = ((UnaryExec) p).child();
                continue;
            }
            return null;
        }
    }

    /**
     * Rows per page for an external source: the page size the driver count and buffer sizing are derived from, and,
     * capped by a pushed LIMIT (see {@link #externalReaderBatchSize}), the batch size handed to the format reader.
     * <ul>
     *   <li>An explicit {@code page_size} pragma wins, as it does for Lucene sources (see
     *       {@link LocalExecutionPlannerContext#pageSize}), capped at {@link #MAX_EXTERNAL_SOURCE_PAGE_SIZE_ROWS}.</li>
     *   <li>Otherwise {@link #DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS}, bounded by the reader's row width
     *       ({@code readerRowBytes}, see {@link #externalReaderRowBytes}): {@link #EXTERNAL_SOURCE_PAGE_BYTES_BUDGET} divided
     *       by the width, linearly, between {@link #MIN_WIDTH_BOUND_PAGE_SIZE_ROWS} and the default. An unknown width
     *       ({@code null}) means some projected column is variable-width with nothing measuring it, and gets the floor.</li>
     *   <li>The plan's {@code estimatedRowSize} can lower that further, to stay within {@link SourceOperator#TARGET_PAGE_SIZE}
     *       bytes, but never below {@link SourceOperator#MIN_TARGET_PAGE_SIZE}. On an {@link ExternalSourceExec} that
     *       estimate counts only bytes added by operators above the source (such as {@code EVAL} outputs, including any
     *       above the exchange on the coordinator), not the reader's own columns, so it bites only when those add more
     *       than 64 bytes per row. That behaviour predates the 4,096-row default; it used to raise pages up to 32k rows
     *       for narrow {@code EVAL}s and is now capped at the default.</li>
     * </ul>
     */
    static int externalSourcePageSize(int pragmaPageSize, @Nullable Integer estimatedRowSize, @Nullable Long readerRowBytes) {
        if (pragmaPageSize > 0) {
            return Math.min(pragmaPageSize, MAX_EXTERNAL_SOURCE_PAGE_SIZE_ROWS);
        }
        int pageSize = MIN_WIDTH_BOUND_PAGE_SIZE_ROWS;
        if (readerRowBytes != null) {
            long byWidth = EXTERNAL_SOURCE_PAGE_BYTES_BUDGET / Math.max(1L, readerRowBytes);
            pageSize = Math.clamp(byWidth, MIN_WIDTH_BOUND_PAGE_SIZE_ROWS, DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS);
        }
        if (estimatedRowSize != null && estimatedRowSize > 0) {
            int byEstimate = SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize;
            pageSize = Math.min(pageSize, Math.max(byEstimate, SourceOperator.MIN_TARGET_PAGE_SIZE));
        }
        return pageSize;
    }

    /**
     * Rows the format reader decodes per batch: the page size, but no more than a pushed LIMIT's share per reader
     * ({@code instanceCount} readers split it). Not every reader stops at the limit inside a batch (CSV decodes whole
     * batches, ORC allocates its row batch up front), so without this a {@code LIMIT 10} would decode a full page, and
     * with {@code LIMIT 6000} and a 6,000-row page two readers would each decode 6,000 rows for 6,000 admitted. A LIMIT
     * pushed together with a filter ({@code filtered}) is not applied:
     * the reader may have to decode many batches to find N matches, and small batches would only add per-batch cost.
     * The page size itself stays unclamped for driver and buffer sizing, as {@code LuceneSourceOperator} does with its
     * limit.
     */
    static int externalReaderBatchSize(int pageSize, int pushedLimit, boolean filtered, int instanceCount) {
        if (pushedLimit == FormatReader.NO_LIMIT || filtered) {
            return pageSize;
        }
        int sharePerReader = Math.toIntExact(Math.ceilDiv((long) Math.max(1, pushedLimit), (long) Math.max(1, instanceCount)));
        return Math.min(pageSize, sharePerReader);
    }

    /**
     * The reader's bytes per row for the columns {@code exec} reads, or {@code null} when unknown. Uses only what the plan
     * already carries: per-column statistics of every split that has them (falling back to the listing's), the schema
     * sample width for inferred text schemas, and fixed widths for fixed-width types. Partition and per-file metadata
     * columns are constant per file and the synthetic all-pruned column reads nothing, so none of them count.
     */
    @Nullable
    static Long externalReaderRowBytes(ExternalSourceExec exec) {
        List<SplitStats> stats = new ArrayList<>();
        boolean allLeavesMeasured = collectLeafSplitStats(exec.splits(), stats);
        // Only a mix matters: with no measured leaf at all there is nothing for the fallback to lower.
        boolean mixedLeaves = allLeavesMeasured == false && stats.isEmpty() == false;
        if (allLeavesMeasured == false || stats.isEmpty()) {
            // The listing's statistics stand in for leaves that have none (or for all of them when there are no splits).
            SplitStats listing = exec.sourceMetadataStats();
            if (listing != null) {
                stats.add(listing);
            }
        }
        Set<String> constantColumns = new HashSet<>(exec.partitionColumnNames());
        constantColumns.addAll(ExternalMetadataColumns.metadataNames(exec.output()));
        constantColumns.add(ProjectAwayColumns.ALL_FIELDS_PROJECTED);
        List<Attribute> columns = new ArrayList<>();
        for (Attribute attribute : exec.output()) {
            if (constantColumns.contains(attribute.name()) == false) {
                columns.add(attribute);
            }
        }
        DeclaredReadSpec declaredReadSpec = exec.declaredReadSpec();
        boolean declared = declaredReadSpec != null && declaredReadSpec.isEmpty() == false;
        Map<String, String> renames = declaredReadSpec == null ? Map.of() : declaredReadSpec.renames();
        Map<String, Object> sourceMetadata = exec.sourceMetadata();
        long sampleBytes = declared ? 0 : longValue(sourceMetadata, SourceMetadata.SAMPLE_BYTES_KEY);
        long sampleRows = declared ? 0 : longValue(sourceMetadata, SourceMetadata.SAMPLE_ROWS_KEY);
        ExternalSchema schema = exec.unifiedSchema();
        return externalReaderRowBytes(columns, stats, renames, sampleBytes, sampleRows, schema == null ? 0 : schema.size(), mixedLeaves);
    }

    static Long externalReaderRowBytes(
        List<Attribute> columns,
        List<? extends SplitStats> stats,
        Map<String, String> renames,
        long sampleBytes,
        long sampleRows
    ) {
        return externalReaderRowBytes(columns, stats, renames, sampleBytes, sampleRows, 0);
    }

    static Long externalReaderRowBytes(
        List<Attribute> columns,
        List<? extends SplitStats> stats,
        Map<String, String> renames,
        long sampleBytes,
        long sampleRows,
        int schemaColumns
    ) {
        return externalReaderRowBytes(columns, stats, renames, sampleBytes, sampleRows, schemaColumns, false);
    }

    /**
     * As {@link #measuredRowBytes} with {@code unmeasuredLeaves} set when some leaf split has no statistics. Those leaves
     * are covered by the sample's whole-row width, and that fallback never lowers what the measured leaves show, so an
     * unmeasured sibling cannot make a known wide split look narrow. With no sample the width stays unknown.
     */
    @Nullable
    static Long externalReaderRowBytes(
        List<Attribute> columns,
        List<? extends SplitStats> stats,
        Map<String, String> renames,
        long sampleBytes,
        long sampleRows,
        int schemaColumns,
        boolean unmeasuredLeaves
    ) {
        Long measured = measuredRowBytes(columns, stats, renames, sampleBytes, sampleRows, schemaColumns);
        if (unmeasuredLeaves == false) {
            return measured;
        }
        if (sampleBytes <= 0 || sampleRows <= 0) {
            // Nothing measures the unmeasured leaves, so a measured width cannot stand for them: unknown, which sizes
            // pages conservatively.
            return null;
        }
        long fallback = Math.ceilDiv(sampleBytes, sampleRows);
        return measured == null ? fallback : Math.max(measured, fallback);
    }

    /**
     * Collects statistics per leaf split. A {@link CoalescedSplit} reports its children's statistics merged, which would
     * average a wide file with narrow ones although the reader decodes each file on its own. Returns whether every leaf
     * had statistics.
     */
    private static boolean collectLeafSplitStats(List<ExternalSplit> splits, List<SplitStats> into) {
        boolean allMeasured = true;
        for (ExternalSplit split : splits) {
            if (split instanceof CoalescedSplit coalesced) {
                allMeasured &= collectLeafSplitStats(coalesced.children(), into);
                continue;
            }
            SplitStats splitStats = split.splitStats();
            if (splitStats != null) {
                into.add(splitStats);
            } else {
                allMeasured = false;
            }
        }
        return allMeasured;
    }

    /**
     * Bytes per row for {@code columns}, or {@code null} when unknown.
     * <ol>
     *   <li>A fixed-width type counts at least its fixed width, since a statistic can understate it (Parquet records
     *       encoded sizes, a fraction of the decoded block for delta, bit-packed or RLE numbers) but a value can also hold
     *       many values, as an NDJSON array does, which a statistic or, lacking one, the sample's average width per
     *       schema column reveals.</li>
     *   <li>A variable-width column counts the widest of its per-split widths (uncompressed size over row count), looked
     *       up by its name and, failing that, by the physical name {@code renames} maps it to. For Parquet that is the
     *       encoded column-chunk size, so dictionary-encoded columns count compactly.</li>
     *   <li>If a variable-width column has no statistics: the schema sample width, {@code sampleBytes / sampleRows},
     *       which covers the whole row and overstates the block bytes (CSV samples count Java string overhead, NDJSON
     *       samples count raw JSON text with keys). Zero when the schema was declared rather than sampled.</li>
     *   <li>Otherwise unknown.</li>
     * </ol>
     */
    @Nullable
    private static Long measuredRowBytes(
        List<Attribute> columns,
        List<? extends SplitStats> stats,
        Map<String, String> renames,
        long sampleBytes,
        long sampleRows,
        int schemaColumns
    ) {
        long width = 0;
        boolean needsSampleFloor = false;
        int[] sizelessColumns = sizelessColumnsPerSplit(columns, stats, renames);
        for (Attribute column : columns) {
            ColumnWidth measured = widestColumnBytesPerRow(column.name(), columns.size(), sizelessColumns, stats, renames);
            long columnBytes = measured.widest();
            if (FIXED_WIDTH_TYPES.contains(column.dataType())) {
                if (columnBytes >= 0 || sampleBytes <= 0 || sampleRows <= 0) {
                    width += Math.max(column.dataType().estimatedSize(), columnBytes);
                    continue;
                }
                // No statistics, but a sampled text schema: the column may hold arrays (NDJSON), so its type's width is
                // only a floor and the sampled row's average width per schema column stands in, not the whole row.
                long sampledColumnBytes = schemaColumns > 0 ? Math.ceilDiv(Math.ceilDiv(sampleBytes, sampleRows), schemaColumns) : 0L;
                width += Math.max(column.dataType().estimatedSize(), sampledColumnBytes);
                continue;
            }
            if (columnBytes >= 0) {
                width += columnBytes;
            }
            // A column no split measures, or only some do, needs the sample as well: it floors the width, so it never
            // lowers what the measured columns and splits show.
            if (columnBytes < 0 || measured.complete() == false) {
                needsSampleFloor = true;
            }
        }
        if (needsSampleFloor) {
            if (sampleBytes <= 0 || sampleRows <= 0) {
                return null;
            }
            return Math.max(width, Math.ceilDiv(sampleBytes, sampleRows));
        }
        return width;
    }

    /** A column's widest per-row size over the splits that measure it, and whether every split with rows measures it. */
    private record ColumnWidth(long widest, boolean complete) {}

    /** For each split, how many of the requested {@code columns} it records no size for. */
    private static int[] sizelessColumnsPerSplit(List<Attribute> columns, List<? extends SplitStats> stats, Map<String, String> renames) {
        int[] sizeless = new int[stats.size()];
        for (int i = 0; i < sizeless.length; i++) {
            SplitStats splitStats = stats.get(i);
            for (Attribute column : columns) {
                String name = column.name();
                if (splitStats.columnSizeBytes(renames.getOrDefault(name, name)) < 0 && splitStats.columnSizeBytes(name) < 0) {
                    sizeless[i]++;
                }
            }
        }
        return sizeless;
    }

    /**
     * The widest per-row size of {@code name} over {@code stats} ({@code -1} when none of them knows it), and whether every
     * split that has rows reports it. A split that is known to lack the column (see {@link #knownAbsent}) is all nulls: it
     * counts as measured with no width rather than as unknown, so it does not force the sample fallback.
     */
    private static ColumnWidth widestColumnBytesPerRow(
        String name,
        int requestedColumns,
        int[] sizelessColumns,
        List<? extends SplitStats> stats,
        Map<String, String> renames
    ) {
        String physical = renames.getOrDefault(name, name);
        long widest = -1;
        boolean complete = true;
        boolean sawAbsent = false;
        for (int i = 0; i < stats.size(); i++) {
            SplitStats splitStats = stats.get(i);
            long rowCount = splitStats.rowCount();
            if (rowCount <= 0) {
                continue;
            }
            long bytes = splitStats.columnSizeBytes(name);
            if (bytes < 0 && physical.equals(name) == false) {
                bytes = splitStats.columnSizeBytes(physical);
            }
            if (bytes >= 0) {
                widest = Math.max(widest, Math.ceilDiv(bytes, rowCount));
            } else if (knownAbsent(splitStats, name, physical, requestedColumns, sizelessColumns[i])) {
                sawAbsent = true;
            } else {
                complete = false;
            }
        }
        if (widest < 0 && sawAbsent && complete) {
            // Absent from every split that has rows: a constant null block.
            widest = 0;
        }
        return new ColumnWidth(widest, complete);
    }

    /**
     * Whether {@code splitStats} is known to lack {@code name}, so the reader emits a constant null block for it
     * (UNION_BY_NAME). A split reports an absent column as all nulls without a size, which is also what it reports for a
     * column it holds but has no statistics for (a text format that never harvested it, or an ORC stripe, which keys its
     * statistics by top-level column only). Absence is therefore believed only when this column is the one requested
     * column the split has no size for while it has a size for another: the footer formats record a size for every
     * column they hold, so a split that is otherwise fully measured and lacks only this column does not have it.
     */
    private static boolean knownAbsent(SplitStats splitStats, String name, String physical, int requestedColumns, int sizelessColumns) {
        if (requestedColumns < 2 || sizelessColumns != 1 || name.indexOf('.') >= 0 || physical.indexOf('.') >= 0) {
            // A nested leaf (dotted logical or renamed physical name) is never believed absent: a split's statistics
            // may be keyed by top-level column only, which would make a present leaf look absent.
            return false;
        }
        long rowCount = splitStats.rowCount();
        return splitStats.columnNullCount(name) == rowCount && (physical.equals(name) || splitStats.columnNullCount(physical) == rowCount);
    }

    private static long longValue(@Nullable Map<String, Object> map, String key) {
        return map != null && map.get(key) instanceof Number number ? number.longValue() : 0L;
    }

    /**
     * Driver count for an external source. Pushed LIMIT needs {@link #MIN_ROWS_PER_LIMIT_DRIVER}
     * rows of work per driver so first-byte skew cannot leave a sibling idle. Covering-split
     * and buffer sizing run after this. No change for no limit, or filtered LIMIT (no pushed
     * limit). {@code taskConcurrency} still caps the result.
     */
    static int limitDriverCount(int pushedLimit, int splitCount, int taskConcurrency) {
        if (splitCount <= 1) {
            return 1;
        }
        int capped = Math.min(splitCount, Math.max(1, taskConcurrency));
        if (pushedLimit == FormatReader.NO_LIMIT) {
            return capped;
        }
        return Math.min(ExternalLimitSplits.driverCount(pushedLimit, taskConcurrency), capped);
    }

    /**
     * Caps driver count at how many splits in list order cover {@code pushedLimit} rows.
     * Fail closed (return {@code instanceCount} unchanged) when any split lacks stats or the
     * error policy may drop rows.
     */
    static int capInstanceCountByCoveringSplits(
        int instanceCount,
        int pushedLimit,
        List<ExternalSplit> splits,
        Map<String, Object> config
    ) {
        if (pushedLimit == FormatReader.NO_LIMIT || splits.isEmpty()) {
            return instanceCount;
        }
        if (ErrorPolicy.forReader(config, null).isStrict() == false) {
            return instanceCount;
        }
        for (ExternalSplit split : splits) {
            if (split.splitStats() == null) {
                return instanceCount;
            }
        }
        return Math.min(instanceCount, coveringSplitCount(splits, pushedLimit));
    }

    /**
     * Walks {@code splits} in list order (the same order {@link ExternalSliceQueue} claims),
     * summing {@code splitStats().rowCount()}. A {@code CoalescedSplit} counts as one queue item.
     * Callers must have verified every split has stats.
     */
    static int coveringSplitCount(List<ExternalSplit> splits, int pushedLimit) {
        long covered = 0;
        int count = 0;
        for (ExternalSplit split : splits) {
            count++;
            covered += split.splitStats().rowCount();
            if (covered >= pushedLimit) {
                return count;
            }
        }
        return count;
    }

    /**
     * The pushed LIMIT when it bounds how many rows the source scans, else {@link FormatReader#NO_LIMIT}. A filter pushed
     * whole into the source (no {@code FilterExec} left above it) still lets {@code PushLimitToExternalSource} push the
     * LIMIT, but how many rows the reader must scan to find N matches is unknown, so covering-split and buffer sizing
     * treat it as a full scan and every driver starts ({@link #fullScanDriverCount}). The reader keeps the pushed limit
     * as its row cap, so results are unchanged, and the source opens splits through the filtered-LIMIT reader ramp
     * rather than all at once.
     */
    static int scanBoundingLimit(int pushedLimit, boolean filterPushed) {
        return filterPushed ? FormatReader.NO_LIMIT : pushedLimit;
    }

    /**
     * Drivers a full scan over {@code splitCount} splits starts: one per split, capped by {@code task_concurrency}, as
     * {@link #limitDriverCount} gives without a LIMIT.
     */
    static int fullScanDriverCount(int splitCount, int taskConcurrency) {
        return Math.min(splitCount, Math.max(1, taskConcurrency));
    }

    static boolean isReducingExternalScan(PhysicalPlan plan) {
        return plan.anyMatch(
            p -> p instanceof AggregateExec || p instanceof TopNExec || p instanceof TopNByExec || p instanceof LimitByExec
        );
    }

    record ExternalScanShape(
        int instanceCount,
        int bufferPages,
        int filteredLimitRampStart,
        int lowWater,
        int coalesceFloor,
        long openSegmentWindow
    ) {}

    /**
     * Computes driver count, per-driver page buffer size, open-segment window, and slice-queue parameters for an
     * external source. Shared between {@link #planExternalSource} and {@link ExternalReadEstimate}.
     */
    static ExternalScanShape externalScanShape(
        ExternalSourceExec externalSource,
        int taskConcurrency,
        boolean reducingExternalScan,
        boolean hasObservedLimit,
        int pageSize,
        int maxConcurrentOpenSegments,
        boolean hasDynamicSplitSource
    ) {
        int pushedLimit = externalSource.pushedLimit();
        boolean filterPushed = externalSource.pushedFilter() != null;
        int scanBoundingLimit = scanBoundingLimit(pushedLimit, filterPushed);
        int splitCount = externalSource.splits().size();
        ListingContinuation listingContinuation = externalSource.listingContinuation();
        int instanceCount = 1;
        if (splitCount > 1) {
            instanceCount = limitDriverCount(pushedLimit, splitCount, taskConcurrency);
        }
        // The drivers a LIMIT without a filter starts, covering-split cap included. With a pushed filter the LIMIT cannot
        // bound the scan, so every driver starts, and the reader ramp opens this many splits first so a large LIMIT does
        // not start below that, nor above what the same LIMIT without the filter would start.
        int filteredLimitRampStart = capInstanceCountByCoveringSplits(
            instanceCount,
            pushedLimit,
            externalSource.splits(),
            externalSource.config()
        );
        // Without a filter the ramp start is already the final count; with one the scan is unbounded, so the covering-split
        // cap (scanBoundingLimit is NO_LIMIT) is a no-op and every driver starts.
        instanceCount = filterPushed && splitCount > 1 ? fullScanDriverCount(splitCount, taskConcurrency) : filteredLimitRampStart;
        // A paged reducing scan must fill task_concurrency from page 1, even when that page holds 0 or 1
        // splits. limitDriverCount(splitCount<=1) would start a single driver and refill would feed it
        // alone. LIMIT-only paging, including unpushed WHERE | LIMIT (filter not pushed so LIMIT is
        // not either, pushedLimit == NO_LIMIT), keeps the existing driver count.
        int lowWater = 0;
        int coalesceFloor = 0;
        // The scan fragment often has no AggregateExec/TopNExec (those sit above the exchange),
        // so reducingExternalScan is false there. ListingContinuation.reducing is the coordinator
        // stamp from requestPagedListing; remote workers pull from a coordinator broker and inherit
        // the same reducing-scan sizing via hasDynamicSplitSource.
        boolean pagedReducing = (listingContinuation != null && (reducingExternalScan || listingContinuation.reducing()))
            || hasDynamicSplitSource;
        if (pagedReducing && pushedLimit == FormatReader.NO_LIMIT) {
            instanceCount = Math.max(1, taskConcurrency);
            lowWater = instanceCount;
            coalesceFloor = listingContinuation != null ? instanceCount : 0;
        }
        int bufferPages = externalSourceBufferSize(scanBoundingLimit, instanceCount, pageSize);
        int perReaderSegmentWindow = AsyncExternalSourceOperatorFactory.effectiveOpenSegmentWindow(
            pushedLimit != FormatReader.NO_LIMIT,
            hasObservedLimit,
            maxConcurrentOpenSegments
        );
        long openSegmentWindow = (long) Math.max(1, instanceCount) * perReaderSegmentWindow;
        return new ExternalScanShape(instanceCount, bufferPages, filteredLimitRampStart, lowWater, coalesceFloor, openSegmentWindow);
    }

    /**
     * Per-driver page buffer after {@code instanceCount} is final. Floor 2, cap 10. Not a row cap.
     */
    static int externalSourceBufferSize(int pushedLimit, int instanceCount, int pageSize) {
        if (pushedLimit == FormatReader.NO_LIMIT) {
            return 10;
        }
        int sharePages = (int) Math.ceilDiv((long) pushedLimit, (long) instanceCount * pageSize);
        return Math.min(10, Math.max(2, sharePages + 1));
    }

    private PhysicalOperation planLimitBy(LimitByExec limitBy, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(limitBy.child(), context);
        int limitValue = (Integer) limitBy.limitPerGroup().fold(context.foldCtx);
        Layout layout = source.layout;
        List<Integer> groupKeys = limitBy.groupings()
            .stream()
            .map(g -> getAttributeChannel(g, layout, "LIMIT BY expression must be an attribute"))
            .toList();
        List<Layout.ChannelSet> inverse = layout.inverse();
        List<ElementType> elementTypes = new ArrayList<>(layout.numberOfChannels());
        for (int channel = 0; channel < inverse.size(); channel++) {
            elementTypes.add(PlannerUtils.toElementType(inverse.get(channel).type()));
        }
        return source.with(new GroupedLimitOperator.Factory(limitValue, groupKeys, elementTypes), source.layout);
    }

    private PhysicalOperation planFetch(FetchExec fetch, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(fetch.child(), context);
        Layout.ChannelAndType doc = source.layout.get(fetch.doc().id());
        if (doc == null || doc.type() != DataType.DOC_DATA_TYPE) {
            throw new IllegalStateException("fetch reads documents from [" + fetch.doc() + "] but the input has " + doc);
        }
        Layout layout = source.layout.builder().append(fetch.fetchedAttributes()).build();
        return source.with(fetchOperators.fetchOperator(fetch, doc.channel()), layout);
    }

    private PhysicalOperation planMvExpand(MvExpandExec mvExpandExec, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(mvExpandExec.child(), context);
        int blockSize = 5000;// TODO estimate row size and use context.pageSize()
        Layout.Builder layout = source.layout.builder();
        layout.replace(mvExpandExec.target().id(), mvExpandExec.expanded().id());
        return source.with(
            new MvExpandOperator.Factory(source.layout.get(mvExpandExec.target().id()).channel(), blockSize),
            layout.build()
        );
    }

    private PhysicalOperation planNestedExpand(NestedExpandExec expand, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(expand.child(), context);
        ReferenceAttribute childDocs = context.childDocsByExpansion().get(expand);
        int docChannel = -1;
        for (Attribute attribute : expand.child().output()) {
            if (EsQueryExec.isDocAttribute(attribute)) {
                docChannel = source.layout.get(attribute.id()).channel();
                break;
            }
        }
        if (docChannel < 0) {
            throw new IllegalStateException("NESTED_EXPAND requires [_doc]");
        }
        Layout.Builder layout = source.layout.builder();
        layout.append(expand.expanded());
        if (childDocs != null) {
            layout.append(childDocs);
        }
        List<DataType> types = expand.expanded().stream().map(Attribute::dataType).toList();
        // Enumeration does not depend on how many child columns remain after pruning.
        NestedChildren.Factory children = NestedChildren.factory(
            context.shardContexts,
            expand.path(),
            expand.paths(),
            types,
            expand.expanded().stream().map(EsPhysicalOperationProviders::findUnionTypes).toList(),
            context.plannerSettings,
            configuration
        );
        return source.with(
            new NestedExpandOperator.Factory(
                docChannel,
                children,
                expand.path(),
                context.pageSize(expand, expand.estimatedRowSize()),
                childDocs != null
            ),
            layout.build()
        );
    }

    private PhysicalOperation planTimeSeriesCollapse(TimeSeriesCollapseExec collapse, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(collapse.child(), context);
        Layout layout = source.layout;

        List<BlockHash.GroupSpec> groups = collapse.dimensions().stream().map(attribute -> {
            Layout.ChannelAndType input = layout.get(attribute.id());
            return new BlockHash.GroupSpec(input.channel(), PlannerUtils.toElementType(input.type()));
        }).toList();
        int valueChannel = layout.get(collapse.value().id()).channel();
        int stepChannel = layout.get(collapse.step().id()).channel();

        return source.with(
            new TimeSeriesCollapseOperator.Factory(
                groups,
                valueChannel,
                stepChannel,
                collapse.start(),
                collapse.end(),
                collapse.stepMillis()
            ),
            layout
        );
    }

    private PhysicalOperation planChangePoint(ChangePointExec changePoint, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(changePoint.child(), context);
        Layout layout = source.layout.builder().append(changePoint.targetType()).append(changePoint.targetPvalue()).build();
        int valueChannel = layout.get(changePoint.value().id()).channel();
        List<Integer> groupingChannels = changePoint.groupings()
            .stream()
            .map(g -> getAttributeChannel(g, layout, "CHANGE_POINT BY expression must be an attribute"))
            .toList();
        return source.with(new ChangePointOperator.Factory(valueChannel, groupingChannels, changePoint.source()), layout);
    }

    private PhysicalOperation planSample(SampleExec rsx, LocalExecutionPlannerContext context) {
        PhysicalOperation source = plan(rsx.child(), context);
        var probability = (double) Foldables.valueOf(context.foldCtx(), rsx.probability());
        return source.with(new SampleOperator.Factory(probability), source.layout);
    }

    private PhysicalOperation planTopNPreFilter(TopNPreFilterExec preFilter, LocalExecutionPlannerContext context) {
        LuceneMinCompetitiveTimestampTopN minCompetitive = tryBuildLuceneMinCompetitivePreFilter(preFilter, context);
        assert context.luceneMinCompetitivePilot.get() == null : "a top N can't share its bound through a pre-filter";
        context.luceneMinCompetitivePilot.set(minCompetitive);
        PhysicalOperation source;
        try {
            source = plan(preFilter.child(), context);
        } finally {
            context.luceneMinCompetitivePilot.set(null);
        }
        ElementType keyType = PlannerUtils.toElementType(preFilter.key().dataType());
        int channel = getAttributeChannel(preFilter.key(), source.layout, "TOP N PRE-FILTER key must be an attribute");
        int limit = Math.toIntExact(((Number) Foldables.valueOf(context.foldCtx(), preFilter.limit())).longValue());
        SharedMinCompetitive.Supplier minCompetitiveSupplier = minCompetitive != null
            ? minCompetitive.supplier()
            : tryBuildExternalMinCompetitivePreFilter(preFilter, source);
        return source.with(
            new TopNPreFilterOperator.Factory(keyType, channel, preFilter.asc(), preFilter.nullsFirst(), limit, minCompetitiveSupplier),
            source.layout
        );
    }

    @Nullable
    private SharedMinCompetitive.Supplier tryBuildExternalMinCompetitivePreFilter(TopNPreFilterExec preFilter, PhysicalOperation source) {
        if (preFilter.nullsFirst() || preFilter.key().dataType() != DataType.LONG) {
            return null;
        }
        return wireExternalMinCompetitive(
            preFilter.child(),
            source,
            preFilter.key(),
            null,
            ElementType.LONG,
            preFilter.asc(),
            preFilter.nullsFirst(),
            null,
            () -> List.of(
                new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE, preFilter.asc(), preFilter.nullsFirst())
            )
        );
    }

    @Nullable
    private static LuceneMinCompetitiveTimestampTopN tryBuildLuceneMinCompetitivePreFilter(
        TopNPreFilterExec preFilter,
        LocalExecutionPlannerContext context
    ) {
        if (context.plannerSettings().minCompetitiveTimestampOptimizationEnabled() == false
            || preFilter.nullsFirst()
            || preFilter.key() instanceof FieldAttribute == false
            || preFilter.key().dataType() != DataType.LONG) {
            return null;
        }
        EsQueryExec esQuery = findEsQueryExecForMinCompetitivePilot(preFilter.child());
        if (esQuery == null
            || (esQuery.sorts() != null && esQuery.sorts().isEmpty() == false)
            || esQuery.queryBuilderAndTags().size() != 1) {
            return null;
        }
        var keyConfig = new SharedMinCompetitive.KeyConfig(
            ElementType.LONG,
            TopNEncoder.DEFAULT_SORTABLE,
            preFilter.asc(),
            preFilter.nullsFirst()
        );
        var supplier = new SharedMinCompetitive.Supplier(context.blockFactory.breaker(), List.of(keyConfig));
        return new LuceneMinCompetitiveTimestampTopN(supplier, preFilter.key().qualifiedName(), DataType.LONG, null, true);
    }

    private PhysicalOperation planSparklineGenerateEmptyBuckets(
        SparklineGenerateEmptyBucketsExec sparkline,
        LocalExecutionPlannerContext context
    ) {
        PhysicalOperation source = plan(sparkline.child(), context);
        Layout intermediateLayout = new Layout.Builder().append(sparkline.values())
            .append(sparkline.passthroughAttributes())
            .append(sparkline.groupings().stream().map(Expressions::attribute).toList())
            .build();

        PhysicalOperation withOperator = source.with(
            new SparklineGenerateEmptyBucketsOperator.Factory(
                sparkline.values().stream().map(value -> PlannerUtils.toElementType(value.dataType())).toArray(ElementType[]::new),
                sparkline.dateBucketRounding(),
                sparkline.minDate(),
                sparkline.maxDate()
            ),
            intermediateLayout
        );

        List<Integer> projection = new ArrayList<>();
        Layout.Builder finalLayoutBuilder = new Layout.Builder();
        for (Attribute attr : sparkline.output()) {
            Layout.ChannelAndType input = intermediateLayout.get(attr.id());
            projection.add(input.channel());
            finalLayoutBuilder.append(attr);
        }
        return withOperator.with(new ProjectOperatorFactory(projection), finalLayoutBuilder.build());

    }

    /**
     * Immutable physical operation.
     */
    public static class PhysicalOperation {
        final SourceOperatorFactory sourceOperatorFactory;
        final String sourcePlanNodeId;
        final List<OperatorFactory> intermediateOperatorFactories;
        /** Parallel to {@link #intermediateOperatorFactories}. Null entries are filled by {@link #tagPlanNode}. */
        final List<String> intermediatePlanNodeIds;
        final SinkOperatorFactory sinkOperatorFactory;
        final String sinkPlanNodeId;

        final Layout layout; // maps field names to channels

        /**
         * Creates a new physical operation with the given source and layout.
         */
        public static PhysicalOperation fromSource(SourceOperatorFactory sourceOperatorFactory, Layout layout) {
            return new PhysicalOperation(sourceOperatorFactory, layout);
        }

        /**
         * Creates a new physical operation from this operation with the given layout.
         */
        public PhysicalOperation with(Layout layout) {
            return new PhysicalOperation(this, List.of(), Optional.empty(), layout);
        }

        /**
         * Creates a new physical operation from this operation with the given intermediate operator and layout.
         */
        public PhysicalOperation with(OperatorFactory operatorFactory, Layout layout) {
            return new PhysicalOperation(this, List.of(operatorFactory), Optional.empty(), layout);
        }

        /**
         * Creates a new physical operation from this operation with the given intermediate operators, in order, and layout.
         */
        public PhysicalOperation with(List<OperatorFactory> operatorFactories, Layout layout) {
            return new PhysicalOperation(this, operatorFactories, Optional.empty(), layout);
        }

        /**
         * Creates a new physical operation from this operation with the given sink and layout.
         */
        public PhysicalOperation withSink(SinkOperatorFactory sink, Layout layout) {
            return new PhysicalOperation(this, List.of(), Optional.of(sink), layout);
        }

        private PhysicalOperation(SourceOperatorFactory sourceOperatorFactory, Layout layout) {
            this.sourceOperatorFactory = sourceOperatorFactory;
            this.sourcePlanNodeId = null;
            this.intermediateOperatorFactories = List.of();
            this.intermediatePlanNodeIds = List.of();
            this.sinkOperatorFactory = null;
            this.sinkPlanNodeId = null;
            this.layout = layout;
        }

        private PhysicalOperation(
            PhysicalOperation physicalOperation,
            List<OperatorFactory> intermediateOperatorFactories,
            Optional<SinkOperatorFactory> sinkOperatorFactory,
            Layout layout
        ) {
            sourceOperatorFactory = physicalOperation.sourceOperatorFactory;
            this.sourcePlanNodeId = physicalOperation.sourcePlanNodeId;
            this.intermediateOperatorFactories = new ArrayList<>(
                physicalOperation.intermediateOperatorFactories.size() + intermediateOperatorFactories.size()
            );
            this.intermediateOperatorFactories.addAll(physicalOperation.intermediateOperatorFactories);
            this.intermediateOperatorFactories.addAll(intermediateOperatorFactories);
            this.intermediatePlanNodeIds = new ArrayList<>(physicalOperation.intermediatePlanNodeIds);
            this.intermediatePlanNodeIds.addAll(Collections.nCopies(intermediateOperatorFactories.size(), null));
            this.sinkOperatorFactory = sinkOperatorFactory.isPresent() ? sinkOperatorFactory.get() : null;
            // with() clears the sink; withSink installs a new one that has not been tagged yet.
            this.sinkPlanNodeId = null;
            this.layout = layout;
        }

        private PhysicalOperation(
            PhysicalOperation physicalOperation,
            String sourcePlanNodeId,
            List<String> intermediatePlanNodeIds,
            String sinkPlanNodeId
        ) {
            this.sourceOperatorFactory = physicalOperation.sourceOperatorFactory;
            this.sourcePlanNodeId = sourcePlanNodeId;
            this.intermediateOperatorFactories = physicalOperation.intermediateOperatorFactories;
            this.intermediatePlanNodeIds = intermediatePlanNodeIds;
            this.sinkOperatorFactory = physicalOperation.sinkOperatorFactory;
            this.sinkPlanNodeId = sinkPlanNodeId;
            this.layout = physicalOperation.layout;
        }

        /**
         * Fills plan-node ids that are still null with {@code planNodeId}. Ids already set (child operators)
         * are kept. Called once per physical plan node after that node's operators have been appended.
         */
        PhysicalOperation tagPlanNode(String planNodeId) {
            return new PhysicalOperation(
                this,
                Objects.requireNonNullElse(sourcePlanNodeId, planNodeId),
                intermediatePlanNodeIds.stream().map(id -> Objects.requireNonNullElse(id, planNodeId)).toList(),
                sinkOperatorFactory == null ? null : Objects.requireNonNullElse(sinkPlanNodeId, planNodeId)
            );
        }

        /**
         * Identity map from the operators this operation just built to their plan-node ids.
         * Operators with a null id are omitted so PROFILE leaves {@code plan_node_id} out.
         */
        Map<Operator, String> planNodeIds(SourceOperator source, List<Operator> operators, SinkOperator sink) {
            if (operators.size() != intermediatePlanNodeIds.size()) {
                throw new IllegalStateException(
                    "operator count [" + operators.size() + "] != plan node id count [" + intermediatePlanNodeIds.size() + "]"
                );
            }
            Map<Operator, String> ids = new IdentityHashMap<>();
            if (source != null && sourcePlanNodeId != null) {
                ids.put(source, sourcePlanNodeId);
            }
            for (int i = 0; i < operators.size(); i++) {
                String id = intermediatePlanNodeIds.get(i);
                if (id != null) {
                    ids.put(operators.get(i), id);
                }
            }
            if (sink != null && sinkPlanNodeId != null) {
                ids.put(sink, sinkPlanNodeId);
            }
            return ids;
        }

        /**
         * Writes the operator factories of this driver, in pipeline order, each with the id of the physical plan node it was built
         * from. These are the same ids PROFILE reports as {@code plan_node_id}, and that the plan JSON uses as node {@code id}.
         * The source and the sink also say which exchange they are one side of, like PROFILE does.
         *
         * @param exchangeIdsByPlanNode the exchange id of each exchange node of the plan, by the id of the node
         */
        void operatorsToXContent(XContentBuilder builder, Map<String, String> exchangeIdsByPlanNode) throws IOException {
            builder.startArray("operators");
            operatorToXContent(builder, "source", sourceOperatorFactory, sourcePlanNodeId, exchangeIdsByPlanNode);
            for (int i = 0; i < intermediateOperatorFactories.size(); i++) {
                // Only the source and the sink are part of an exchange
                operatorToXContent(builder, "operator", intermediateOperatorFactories.get(i), intermediatePlanNodeIds.get(i), Map.of());
            }
            operatorToXContent(builder, "sink", sinkOperatorFactory, sinkPlanNodeId, exchangeIdsByPlanNode);
            builder.endArray();
        }

        private static void operatorToXContent(
            XContentBuilder builder,
            String role,
            Describable factory,
            String planNodeId,
            Map<String, String> exchangeIdsByPlanNode
        ) throws IOException {
            builder.startObject();
            builder.field("role", role);
            builder.field("factory", factory == null ? null : factory.describe());
            if (planNodeId != null) {
                builder.field("plan_node_id", planNodeId);
                String exchangeId = exchangeIdsByPlanNode.get(planNodeId);
                if (exchangeId != null) {
                    builder.field("exchange_id", exchangeId);
                }
            }
            builder.endObject();
        }

        public SourceOperator source(DriverContext driverContext) {
            return sourceOperatorFactory.get(driverContext);
        }

        public void operators(List<Operator> operators, DriverContext driverContext) {
            intermediateOperatorFactories.stream().map(opFactory -> opFactory.get(driverContext)).forEach(operators::add);
        }

        public SinkOperator sink(DriverContext driverContext) {
            return sinkOperatorFactory.get(driverContext);
        }

        public Layout layout() {
            return layout;
        }

        public Supplier<String> longDescription() {
            return new LongDescription(sourceOperatorFactory, intermediateOperatorFactories, sinkOperatorFactory);
        }

        @Override
        public String toString() {
            return longDescription().get();
        }
    }

    /**
     * Closure that builds the description. This is a subset of {@link PhysicalOperation}
     * that we pass to {@link Driver} that does not contain the quite large
     * {@link PhysicalOperation#layout} member.
     */
    private record LongDescription(
        SourceOperatorFactory sourceOperatorFactory,
        List<OperatorFactory> intermediateOperatorFactories,
        SinkOperatorFactory sinkOperatorFactory
    ) implements Supplier<String> {
        @Override
        public String get() {
            return Stream.concat(
                Stream.concat(Stream.of(sourceOperatorFactory), intermediateOperatorFactories.stream()),
                Stream.of(sinkOperatorFactory)
            ).map(describable -> describable == null ? "null" : describable.describe()).collect(joining("\n\\_", "\\_", ""));
        }
    }

    /**
     * The count and type of driver parallelism.
     */
    record DriverParallelism(Type type, int instanceCount) {

        DriverParallelism {
            if (instanceCount <= 0) {
                throw new IllegalArgumentException("instance count must be greater than zero; got: " + instanceCount);
            }
        }

        static final DriverParallelism SINGLE = new DriverParallelism(Type.SINGLETON, 1);

        enum Type {
            SINGLETON,
            DATA_PARALLELISM,
            TASK_LEVEL_PARALLELISM
        }
    }

    /**
     * Context object used while generating a local plan. Currently only collects the driver factories as well as
     * maintains information how many driver instances should be created for a given driver.
     */
    public record LocalExecutionPlannerContext(
        String description,
        List<DriverFactory> driverFactories,
        Holder<DriverParallelism> driverParallelism,
        QueryPragmas queryPragmas,
        BigArrays bigArrays,
        BlockFactory blockFactory,
        FoldContext foldCtx,
        PlannerSettings plannerSettings,
        boolean timeSeries,
        Settings settings,
        IndexedByShardId<? extends ShardContext> shardContexts,
        @Nullable AnalysisRegistry analysisRegistry,
        Holder<TopNExec> lastVisitedTopN,
        Holder<LuceneMinCompetitiveTimestampTopN> luceneMinCompetitivePilot,
        boolean singleNodeOptimizations,
        @Nullable SharedSortBound sortBound,
        boolean reducingExternalScan,
        Map<NestedExpandExec, ReferenceAttribute> childDocsByExpansion,
        Map<ExternalSourceExec, ExternalSliceQueue> pagedStatsQueues
    ) {
        void addDriverFactory(DriverFactory driverFactory) {
            driverFactories.add(driverFactory);
        }

        void driverParallelism(DriverParallelism parallelism) {
            driverParallelism.set(parallelism);
        }

        DataPartitioning.AutoStrategy autoPartitioningStrategy() {
            return timeSeries ? DataPartitioning.AutoStrategy.DEFAULT_TIME_SERIES : DataPartitioning.AutoStrategy.DEFAULT;
        }

        int pageSize(PhysicalPlan node, Integer estimatedRowSize) {
            if (estimatedRowSize == null) {
                throw new IllegalStateException("estimated row size hasn't been set");
            }
            if (estimatedRowSize == 0) {
                throw new IllegalStateException("estimated row size can't be 0");
            }
            if (queryPragmas.pageSize() != 0) {
                return queryPragmas.pageSize();
            }
            if (timeSeries && node instanceof EsQueryExec) {
                return TimeSeriesSourceOperator.pageSize(estimatedRowSize, plannerSettings.valuesLoadingJumboSize().getBytes());
            } else if (node instanceof EsQueryExec) {
                return sourcePageSize(
                    estimatedRowSize,
                    plannerSettings.valuesLoadingJumboSize().getBytes(),
                    plannerSettings.wideRowPageSize()
                );
            } else {
                return Math.max(SourceOperator.MIN_TARGET_PAGE_SIZE, SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize);
            }
        }
    }

    /**
     * Rows per Lucene source page: enough for {@link SourceOperator#TARGET_PAGE_SIZE} bytes, but at least
     * {@code wideRowPageSize} rows while the page stays below {@code maxPageSizeInBytes},
     * and never fewer than {@link SourceOperator#MIN_TARGET_PAGE_SIZE}. Uses estimated sizes.
     */
    static int sourcePageSize(long estimateRowSizeInBytes, long maxPageSizeInBytes, int wideRowPageSize) {
        int byTarget = Math.toIntExact(SourceOperator.TARGET_PAGE_SIZE / estimateRowSizeInBytes);
        long byMaxPageSize = maxPageSizeInBytes / estimateRowSizeInBytes;
        int floor = Math.clamp(
            byMaxPageSize,
            SourceOperator.MIN_TARGET_PAGE_SIZE,
            Math.max(SourceOperator.MIN_TARGET_PAGE_SIZE, wideRowPageSize)
        );
        return Math.max(byTarget, floor);
    }

    /**
     * Emits the single INITIAL intermediate page accumulated by {@link ExternalSliceQueue} once
     * paged listing reaches clean EOF, or finishes empty if zero splits folded. Any cancellation,
     * listing error, or early queue close fails {@link ExternalSliceQueue#waitForStatsFold()} so no
     * partial {@code COUNT}/{@code MIN}/{@code MAX} is ever emitted.
     */
    static final class AsyncMatchSourceOperator extends SourceOperator {
        private final ExternalSliceQueue queue;
        private SubscribableListener<Void> pendingWait;
        private boolean finished;

        AsyncMatchSourceOperator(ExternalSliceQueue queue) {
            this.queue = queue;
        }

        @Override
        public IsBlockedResult isBlocked() {
            if (finished || queue.isStatsFoldDone()) {
                return NOT_BLOCKED;
            }
            if (pendingWait == null || pendingWait.isDone()) {
                pendingWait = queue.waitForStatsFold();
                if (pendingWait.isDone()) {
                    return NOT_BLOCKED;
                }
            }
            return new IsBlockedResult(pendingWait, "waiting for paged footer stats fold");
        }

        @Override
        public void finish() {
            finished = true;
        }

        @Override
        public boolean isFinished() {
            return finished;
        }

        @Override
        public Page getOutput() {
            if (finished || queue.isStatsFoldDone() == false) {
                return null;
            }
            finished = true;
            try {
                return queue.takeStatsFoldPage();
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalStateException("paged footer stats fold failed", e);
            }
        }

        @Override
        public void close() {
            try {
                if (finished == false) {
                    queue.close();
                }
            } finally {
                queue.closeStatsFoldConsumer();
            }
        }

        @Override
        public String toString() {
            return "AsyncMatchSourceOperator";
        }
    }

    record DriverSupplier(
        String description,
        String clusterName,
        String nodeName,
        BigArrays bigArrays,
        BlockFactory blockFactory,
        IndexedByShardId<? extends ShardContext> shardContexts,
        PhysicalOperation physicalOperation,
        TimeValue statusInterval,
        Settings settings,
        /** Exchange id by the id of the plan node that is one side of the exchange. */
        Map<String, String> exchangeIdsByPlanNode
    ) implements Function<String, Driver>, Describable {
        @Override
        public Driver apply(String sessionId) {
            SourceOperator source = null;
            List<Operator> operators = new ArrayList<>();
            SinkOperator sink = null;
            boolean success = false;
            var localBreakerSettings = new LocalCircuitBreaker.SizeSettings(settings);
            final var localBreaker = new LocalCircuitBreaker(
                blockFactory.breaker(),
                localBreakerSettings.overReservedBytes(),
                localBreakerSettings.maxOverReservedBytes()
            );
            var driverContext = new DriverContext(bigArrays, blockFactory.newChildFactory(localBreaker), localBreakerSettings, description);
            try {
                source = physicalOperation.source(driverContext);
                physicalOperation.operators(operators, driverContext);
                sink = physicalOperation.sink(driverContext);
                // The ids are worked out before success is set. This throws if the operators do not match the plan nodes they came from,
                // and the operators and the breaker must be released if it does.
                Map<Operator, String> planNodeIds = physicalOperation.planNodeIds(source, operators, sink);
                Map<Operator, String> exchangeIds = exchangeIdsOf(planNodeIds, source, sink);
                success = true;
                Driver driver = new Driver(
                    sessionId,
                    description,
                    clusterName,
                    nodeName,
                    System.currentTimeMillis(),
                    System.nanoTime(),
                    driverContext,
                    physicalOperation.longDescription(),
                    source,
                    operators,
                    sink,
                    statusInterval,
                    localBreaker
                );
                driver.setPlanNodeIds(planNodeIds);
                driver.setExchangeIds(exchangeIds);
                return driver;
            } finally {
                if (false == success) {
                    Releasables.close(source, () -> Releasables.close(operators), sink, localBreaker);
                }
            }
        }

        /**
         * The exchange of the driver's source and sink operators, when their plan node is one side of an exchange. Only those two are
         * part of the exchange, so no other operator is given the id, whichever plan node it reports.
         */
        private Map<Operator, String> exchangeIdsOf(Map<Operator, String> planNodeIds, SourceOperator source, SinkOperator sink) {
            Map<Operator, String> exchangeIds = new IdentityHashMap<>();
            for (Operator operator : new Operator[] { source, sink }) {
                String exchangeId = exchangeIdsByPlanNode.get(planNodeIds.get(operator));
                if (exchangeId != null) {
                    exchangeIds.put(operator, exchangeId);
                }
            }
            return exchangeIds;
        }

        @Override
        public String describe() {
            return physicalOperation.toString();
        }
    }

    record DriverFactory(DriverSupplier driverSupplier, DriverParallelism driverParallelism) implements Describable {
        void toXContent(XContentBuilder builder) throws IOException {
            builder.startObject();
            builder.field("description", driverSupplier.description());
            builder.field("instances", driverParallelism.instanceCount());
            builder.field("parallelism", driverParallelism.type().name().toLowerCase(Locale.ROOT));
            driverSupplier.physicalOperation().operatorsToXContent(builder, driverSupplier.exchangeIdsByPlanNode());
            builder.endObject();
        }

        @Override
        public String describe() {
            return "DriverFactory(instances = "
                + driverParallelism.instanceCount()
                + ", type = "
                + driverParallelism.type()
                + ")\n"
                + driverSupplier.describe();
        }
    }

    /**
     * Plan representation that is geared towards execution on a single node
     */
    public static class LocalExecutionPlan implements Describable {
        final List<DriverFactory> driverFactories;

        LocalExecutionPlan(List<DriverFactory> driverFactories) {
            this.driverFactories = driverFactories;
        }

        public List<Driver> createDrivers(String sessionId) {
            List<Driver> drivers = new ArrayList<>();
            boolean success = false;
            try {
                for (DriverFactory df : driverFactories) {
                    for (int i = 0; i < df.driverParallelism.instanceCount; i++) {
                        logger.trace("building {} {}", i, df);
                        drivers.add(df.driverSupplier.apply(sessionId));
                    }
                }
                success = true;
                return drivers;
            } finally {
                if (success == false) {
                    Releasables.close(Releasables.wrap(drivers));
                }
            }
        }

        @Override
        public String describe() {
            return driverFactories.stream().map(DriverFactory::describe).collect(joining("\n"));
        }

        /**
         * The same drivers as {@link #describe()}, as pretty JSON for the {@code plan.json} logger. Each operator carries the
         * {@code plan_node_id} of the physical plan node it came from, so a visualizer can tie the drivers back to the plan.
         */
        public String toPrettyJsonString() {
            try (XContentBuilder builder = JsonXContent.contentBuilder().prettyPrint()) {
                builder.startObject();
                builder.startArray("drivers");
                for (DriverFactory driverFactory : driverFactories) {
                    driverFactory.toXContent(builder);
                }
                builder.endArray();
                builder.endObject();
                return Strings.toString(builder);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
