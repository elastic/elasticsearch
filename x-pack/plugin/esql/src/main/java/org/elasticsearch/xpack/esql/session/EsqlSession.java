/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFailure;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.ViewMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.TriConsumer;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.FailureCollector;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.mapper.IndexModeFieldMapper;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesExpressionGrouper;
import org.elasticsearch.iplocation.api.IpDataLookupInfo;
import org.elasticsearch.iplocation.api.IpLocationConsumer;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.crossproject.TargetProjects;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.action.PreparedEsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.TimeSpanMarker;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.AnalyzerSettings;
import org.elasticsearch.xpack.esql.analysis.ColumnDescription;
import org.elasticsearch.xpack.esql.analysis.EnrichResolution;
import org.elasticsearch.xpack.esql.analysis.InSubqueryResolver;
import org.elasticsearch.xpack.esql.analysis.IpLocationResolution;
import org.elasticsearch.xpack.esql.analysis.LetResolver;
import org.elasticsearch.xpack.esql.analysis.PreAnalyzer;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.analysis.Verifier;
import org.elasticsearch.xpack.esql.analysis.rules.ViewUtils;
import org.elasticsearch.xpack.esql.anonymizer.PlanAnonymizer;
import org.elasticsearch.xpack.esql.approximation.ApproximationDriver;
import org.elasticsearch.xpack.esql.approximation.ApproximationPlan;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.BoundSemantics;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.util.DateUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.datasources.DatasetClosedException;
import org.elasticsearch.xpack.esql.datasources.DatasetResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.ExternalStatsRequirementExtractor;
import org.elasticsearch.xpack.esql.datasources.FoldDateFunctionFiltersForListing;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor;
import org.elasticsearch.xpack.esql.datasources.PartitionSpec;
import org.elasticsearch.xpack.esql.datasources.SchemaDiscoveryPathExtractor;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.dsltranslate.QueryDslFieldNameExtractor;
import org.elasticsearch.xpack.esql.dsltranslate.RequestFilterRewriter;
import org.elasticsearch.xpack.esql.dsltranslate.ViewRequestFilterRewriter;
import org.elasticsearch.xpack.esql.enrich.EnrichPolicyResolver;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.grouping.BucketColumnMetadata;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionRegistry;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.inference.InferenceResolution;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.into.IntoDestinationAuthorizer;
import org.elasticsearch.xpack.esql.into.IntoPageWriter;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanPostOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanPreOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalPostOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalPreOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceRegexMatch;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch;
import org.elasticsearch.xpack.esql.parser.EsqlParser;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.LetBinding;
import org.elasticsearch.xpack.esql.plan.LinkedIndexPattern;
import org.elasticsearch.xpack.esql.plan.PlanJsonLog;
import org.elasticsearch.xpack.esql.plan.QuerySetting;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plan.SettingsValidationContext;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.Explain;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedIpLocation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.MarkJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.planner.premapper.PreMapper;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.TransportActionServices;
import org.elasticsearch.xpack.esql.telemetry.FeatureMetric;
import org.elasticsearch.xpack.esql.telemetry.Metrics;
import org.elasticsearch.xpack.esql.telemetry.PlanTelemetry;
import org.elasticsearch.xpack.esql.telemetry.QuerySourceCommand;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.elasticsearch.xpack.esql.view.IndexViewOrigins;
import org.elasticsearch.xpack.esql.view.ViewBoundaryPreservation;
import org.elasticsearch.xpack.esql.view.ViewCompaction;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;
import org.elasticsearch.xpack.esql.view.ViewResolver;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongFunction;

import static java.util.stream.Collectors.toSet;
import static org.elasticsearch.xpack.esql.session.SessionUtils.checkPagesBelowSize;
import static org.elasticsearch.xpack.esql.session.SessionUtils.fromPages;
import static org.elasticsearch.xpack.esql.session.SessionUtils.fromPagesBelowSize;
import static org.elasticsearch.xpack.esql.session.SessionUtils.sendableBlockFactory;

/**
 * Combines all components necessary for the coordinating node to plan and execute an ESQL query,
 * including (pre-)analyzing, optimizing and running the physical plan.
 * <p>
 * In particular, this is where we perform remote calls to pre-analyze the query,
 * that is, to resolve indices, enrich policies and their mappings.
 * <p>
 * Note that this is not a session in the traditional sense of a stateful connection. This will
 * produce a single result set that is either returned to the user directly or stored for
 * later retrieval if the query was async.
 */
public class EsqlSession {

    private static final Logger LOGGER = LogManager.getLogger(EsqlSession.class);

    /**
     * Phase label for the final main plan of a query that ran subplans first. Subplan phases are labelled {@code subplan-N}.
     */
    private static final String MAIN_PHASE = "main";

    /**
     * Interface for running the underlying plan.
     * Abstracts away the underlying execution engine.
     */
    public interface PlanRunner {
        /**
         * Whether the plan's pages are the query's answer to the client ({@code OUTPUT}) or an
         * internal intermediate result the session consumes to rewrite the main plan
         * ({@code INTERMEDIATE}). Runners that stream results to the client must only stream
         * {@code OUTPUT} plans; an {@code INTERMEDIATE} plan's pages must be returned in the
         * {@link Result} instead.
         */
        enum Role {
            OUTPUT,
            INTERMEDIATE
        }

        /**
         * @param maxResultSize limit on the result pages of an {@code INTERMEDIATE} plan that becomes a local relation, or
         *                      {@code null} for no limit. The run should fail as soon as the pages exceed it, instead of
         *                      reading its whole input first. A runner that ignores it still fails the query, because the session
         *                      checks the complete result against the same limit.
         */
        void run(
            Role role,
            PhysicalPlan plan,
            Configuration configuration,
            FoldContext foldContext,
            PlanTimeProfile planTimeProfile,
            @Nullable ByteSizeValue maxResultSize,
            ActionListener<Result> listener
        );

        default void columnMetadata(Map<NameId, Map<String, Object>> columnMetadata) {}
    }

    private static final TransportVersion LOOKUP_JOIN_CCS = TransportVersion.fromName("lookup_join_ccs");

    private final String sessionId;
    /**
     * What {@code DESCRIBE} would report about each analyzed column, collected from every analysis of this query
     * and reported in {@code _meta}.
     */
    private final Map<NameId, ColumnDescription> columnDescriptions = new HashMap<>();
    /**
     * Output of the analyzed plan. Optimization keeps the output schema but may replace attributes, so result
     * columns are matched to their semantics by position rather than by id.
     */
    private List<Attribute> analyzedOutput = List.of();
    private final TransportVersion localClusterMinimumVersion;
    private final AnalyzerSettings analyzerSettings;
    private final IndexResolver indexResolver;
    private final EnrichPolicyResolver enrichPolicyResolver;
    private final ViewResolver viewResolver;
    private final DatasetResolver datasetResolver;
    private final ExternalSourceResolver externalSourceResolver;
    /**
     * Thread CPU spent in this query's planning, on every thread that runs it. Sessions are one-shot, so one tracker
     * covers exactly one query: started in {@link #execute}, folded into the profile in {@link #executeOptimizedPlan}, or
     * in the analysis {@code onFailure} when a CCS query ends with an empty result.
     */
    private final PlanningCpuTracker planningCpu = new PlanningCpuTracker();

    private final EsqlParser parser;
    private final PreAnalyzer preAnalyzer;
    private final IntoDestinationAuthorizer intoDestinationAuthorizer;
    private final Verifier verifier;
    private final Metrics metrics;
    private final EsqlFunctionRegistry functionRegistry;
    private final PromqlFunctionRegistry promqlFunctionRegistry;
    private final AnalysisRegistry analysisRegistry;
    private final PreMapper preMapper;

    private final Mapper mapper;
    private final PlanTelemetry planTelemetry;
    private final IndicesExpressionGrouper indicesExpressionGrouper;
    private final IndexNameExpressionResolver indexNameExpressionResolver;
    private final InferenceService inferenceService;
    private final RemoteClusterService remoteClusterService;
    private final TransportService transportService;
    private final BlockFactory blockFactory;
    private final ThreadPool threadPool;
    private final Client client;
    private final PlannerSettings plannerSettings;
    private final EsqlFlags flags;
    private final ClusterService clusterService;
    private final BatchIndexingEnabled batchIndexingEnabled;
    private final CrossProjectModeDecider crossProjectModeDecider;
    private final String clusterName;
    private final String localNodeName;
    private final String clusterUuid;
    private final IpLocationService ipLocationService;

    /**
     * Non-null when executing an EXPLAIN query; null for all other queries. Created on the SEARCH
     * thread in {@link #execute} and read via a volatile reference from listener callbacks on
     * transport threads.
     */
    private volatile ExplainContext explainContext;
    private final ProjectMetadata projectMetadata;

    /**
     * Hive-partition shadow-column warning bodies from the most recent {@link ExternalSourceResolver#resolve}.
     * Written when pre-analysis completes (often on the external blob-store pool) and read in
     * {@link #attachAdditionalData} so they can be merged into {@link DriverCompletionInfo} for
     * {@code toResponse} to emit. This session is one-shot per query.
     */
    private volatile List<String> externalSourceWarnings = List.of();

    /**
     * Mutable state accumulated during EXPLAIN mode execution. All fields are written before
     * {@link #createExplainListener}'s callback fires (sequential callback chain).
     */
    private static final class ExplainContext {
        /** Parsed inner query string, captured before view resolution. */
        final String parsedPlanString;
        /** JSON for {@link #parsedPlanString}. */
        final String parsedPlanJson;
        /**
         * Coordinator-level plans of the subplans actually executed by
         * {@link EsqlSession#executeSubPlan} (INLINE STATS, IN subqueries, subquery joins,
         * approximation), in execution order. Captured before each {@code runner.run()} call:
         * first write on the SEARCH thread, subsequent writes in transport callbacks.
         * Thread safety of the list contents: all writes complete before
         * {@link EsqlSession#createExplainListener} fires (sequential chain). ({@code final}
         * publishes the reference; it does not make list contents thread-safe.)
         */
        final List<ExplainSubPlan> subPlans = new ArrayList<>();
        /**
         * Final coordinator physical plan, set by
         * {@link EsqlSession#recordExplainCoordinatorPlan}. Written from transport callbacks;
         * volatile for cross-thread visibility to the
         * {@link EsqlSession#createExplainListener} callback.
         */
        volatile String coordinatorPhysicalPlanString;
        /** JSON for {@link #coordinatorPhysicalPlanString}. */
        volatile String coordinatorPhysicalPlanJson;

        ExplainContext(String parsedPlanString, String parsedPlanJson) {
            this.parsedPlanString = parsedPlanString;
            this.parsedPlanJson = parsedPlanJson;
        }
    }

    private record ExplainSubPlan(String logicalPlan, String physicalPlan, String logicalPlanJson, String physicalPlanJson) {}

    private static List<Object> explainRow(String cluster, String node, String role, String type, String plan, String planJson) {
        // Arrays.asList permits a null planJson when a remote node did not send one.
        return Arrays.asList(cluster, node, role, type, plan, planJson);
    }

    /** A row for a plan of this node, which is in the local cluster. */
    private List<Object> localExplainRow(String role, String type, String plan, String planJson) {
        return explainRow("", localNodeName, role, type, plan, planJson);
    }

    /**
     * Snapshot of the planning stages this session has completed so far. Read once by the failure-
     * path anonymized log to surface whichever stages succeeded before the failure. The pipeline is
     * sequential per session — each stage's listener callback fires after the previous completes, so
     * writes never overlap. A single volatile reference (vs four separate volatile fields) gives the
     * failure listener an atomic, all-or-nothing view of the snapshot.
     */
    public record PlanSnapshot(
        LogicalPlan parsed,
        LogicalPlan analyzed,
        LogicalPlan optimized,
        PhysicalPlan physical,
        ResolvedSettings settings
    ) {

        static final PlanSnapshot EMPTY = new PlanSnapshot(null, null, null, null, null);

        PlanSnapshot withParsed(LogicalPlan p) {
            return new PlanSnapshot(p, analyzed, optimized, physical, settings);
        }

        PlanSnapshot withAnalyzed(LogicalPlan a) {
            return new PlanSnapshot(parsed, a, optimized, physical, settings);
        }

        PlanSnapshot withOptimized(LogicalPlan o) {
            return new PlanSnapshot(parsed, analyzed, o, physical, settings);
        }

        PlanSnapshot withPhysical(PhysicalPlan p) {
            return new PlanSnapshot(parsed, analyzed, optimized, p, settings);
        }

        PlanSnapshot withSettings(ResolvedSettings s) {
            return new PlanSnapshot(parsed, analyzed, optimized, physical, s);
        }
    }

    private volatile PlanSnapshot planSnapshot = PlanSnapshot.EMPTY;

    public PlanSnapshot planSnapshot() {
        return planSnapshot;
    }

    public EsqlSession(
        String sessionId,
        TransportVersion localClusterMinimumVersion,
        AnalyzerSettings analyzerSettings,
        IndexResolver indexResolver,
        EnrichPolicyResolver enrichPolicyResolver,
        ViewResolver viewResolver,
        DatasetResolver datasetResolver,
        ExternalSourceResolver externalSourceResolver,
        EsqlParser parser,
        PreAnalyzer preAnalyzer,
        EsqlFunctionRegistry functionRegistry,
        PromqlFunctionRegistry promqlFunctionRegistry,
        AnalysisRegistry analysisRegistry,
        Mapper mapper,
        Verifier verifier,
        Metrics metrics,
        PlanTelemetry planTelemetry,
        IndicesExpressionGrouper indicesExpressionGrouper,
        ProjectMetadata projectMetadata,
        PlannerSettings plannerSettings,
        TransportActionServices services
    ) {
        this.sessionId = sessionId;
        this.localClusterMinimumVersion = localClusterMinimumVersion;
        this.analyzerSettings = analyzerSettings;
        this.indexResolver = indexResolver;
        this.enrichPolicyResolver = enrichPolicyResolver;
        this.viewResolver = viewResolver;
        this.datasetResolver = datasetResolver;
        this.externalSourceResolver = externalSourceResolver;
        this.parser = parser;
        this.preAnalyzer = preAnalyzer;
        this.verifier = verifier;
        this.metrics = metrics;
        this.functionRegistry = functionRegistry;
        this.promqlFunctionRegistry = promqlFunctionRegistry;
        this.analysisRegistry = analysisRegistry;
        this.mapper = mapper;
        this.planTelemetry = planTelemetry;
        this.indicesExpressionGrouper = indicesExpressionGrouper;
        this.indexNameExpressionResolver = services.indexNameExpressionResolver();
        this.inferenceService = services.inferenceService();
        this.preMapper = new PreMapper(services);
        this.remoteClusterService = services.transportService().getRemoteClusterService();
        this.transportService = services.transportService();
        this.blockFactory = services.blockFactoryProvider().blockFactory();
        this.threadPool = services.transportService().getThreadPool();
        this.client = services.client();
        this.plannerSettings = plannerSettings;
        this.flags = new EsqlFlags(services.clusterService().getClusterSettings());
        this.clusterService = services.clusterService();
        this.batchIndexingEnabled = services.batchIndexingEnabled();
        this.crossProjectModeDecider = services.crossProjectModeDecider();
        this.clusterName = services.clusterService().getClusterName().value();
        this.localNodeName = services.clusterService().getNodeName();
        this.clusterUuid = resolveClusterUuid(services.clusterService());
        this.intoDestinationAuthorizer = IntoDestinationAuthorizer.create(services.client(), threadPool.executor(ThreadPool.Names.SEARCH));
        this.projectMetadata = projectMetadata;
        this.ipLocationService = services.ipLocationService();
    }

    public String sessionId() {
        return sessionId;
    }

    /**
     * Execute an ESQL request.
     */
    public void execute(
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PlanRunner planRunner,
        CancellableTask queryTask,
        ActionListener<Versioned<Result>> listener
    ) {
        executionInfo.queryProfile().planning().start();
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH);
        assert executionInfo != null : "Null EsqlExecutionInfo";
        if (externalSourceResolver != null) {
            externalSourceResolver.planningCpu(planningCpu);
        }
        planningCpu.meteredCpu(() -> doExecute(request, executionInfo, planRunner, queryTask, listener));
    }

    private void doExecute(
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PlanRunner planRunner,
        CancellableTask queryTask,
        ActionListener<Versioned<Result>> listener
    ) {
        assert planningCpu.isMeteringCurrentThread() : "planning started on a thread without an open planning CPU measurement";
        LOGGER.debug("ESQL query:\n{}", request.queryDescription());
        // Wrap the outer listener so any failure — parse, view-resolution, analyze, optimize, map,
        // execute — funnels through one place that emits the anonymized log on INTERNAL_SERVER_ERROR.
        listener = wrapForAnonymizedFailureLog(listener);
        // Planning CPU is frozen at the end of planning. A query that fails before it gets there would report none, although it
        // spent some, so it is frozen on any failure too. Freezing is idempotent: a query that fails while it executes keeps the total
        // that planning froze.
        listener = listener.delegateResponse((l, e) -> {
            executionInfo.queryProfile().planningCpuNanos(planningCpu.finish());
            l.onFailure(e);
        });
        if (fastPathEligible(request)) {
            FastPathParser.FastQuery fastQuery = FastPathParser.parse(request.query());
            if (fastQuery != null) {
                ActionListener<Versioned<Result>> finalListener = listener;
                executeFastPath(request, executionInfo, planRunner, fastQuery, finalListener, () -> {
                    // The fallback can be reached from the field caps response thread; the full pipeline runs on the search pool.
                    threadPool.executor(ThreadPool.Names.SEARCH)
                        .execute(
                            ActionRunnable.wrap(
                                finalListener,
                                l -> planningCpu.meteredCpu(() -> parseAndExecute(request, executionInfo, planRunner, queryTask, l))
                            )
                        );
                });
                return;
            }
        }
        parseAndExecute(request, executionInfo, planRunner, queryTask, listener);
    }

    private void parseAndExecute(
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PlanRunner planRunner,
        CancellableTask queryTask,
        ActionListener<Versioned<Result>> listener
    ) {
        TimeSpanMarker parsingProfile = executionInfo.queryProfile().parsing();
        parsingProfile.start();
        int maxCommandCount = request.pragmas().maxCommandCount(flags.maxCommandCount());
        String maxCommandCountSource = request.pragmas().maxCommandCountLimitSource(EsqlFlags.ESQL_MAX_COMMAND_COUNT.getKey());
        EsqlStatement statement = request.parse(
            parser,
            SettingsValidationContext.from(crossProjectModeDecider),
            inferenceService.inferenceSettings(),
            flags
        );
        // Unwrap EXPLAIN right after parsing: Explain is a leaf plan holding the target query as a
        // field rather than a child, so plan traversals do not descend into it. It must be removed
        // before view and IN subquery resolution and pre-analysis, which would otherwise silently
        // skip the inner query.
        LogicalPlan parsedPlan = statement.plan();
        // Capture the true parsed plan — before view resolution, before any analyzer rule runs.
        // PROMQL syntax still visible, views still as UnresolvedRelation, surrogate rewrites not
        // applied. This is the form closest to user intent for failure-path triage. For EXPLAIN
        // queries, the Explain(...) wrapper is captured here so that failure logs are not identical
        // to a plain failed query.
        planSnapshot = planSnapshot.withParsed(parsedPlan);
        if (parsedPlan instanceof Explain explain) {
            parsedPlan = explain.query();
            explainContext = new ExplainContext(parsedPlan.toString(), PlanJsonLog.toJsonOrNull(parsedPlan));
            // The traversal-based command telemetry only sees the unwrapped query, so count the
            // EXPLAIN command itself here.
            planTelemetry.command(explain);
        }
        parsingProfile.stop();

        // Resolve all query settings up front, immediately after parse, so every downstream phase only reads
        // resolved values (default < cluster < request body < in-query SET) and never re-derives precedence. This also
        // runs each setting's validator (e.g. the project_routing cross-project gate) over the values the user
        // supplied, before any view-resolution work. An operator's cluster default can never fail a query here: if it
        // is no longer usable the setting falls back to its built-in default, and the operator is warned on the
        // settings-update or license-transition path rather than in the request.
        ResolvedSettings resolved = QuerySettings.resolve(
            clusterService.state().metadata().settings(),
            clusterService.getSettings(),
            request.requestSettings(),
            statement,
            SettingsValidationContext.from(crossProjectModeDecider),
            verifier.licenseState()
        );
        // Resolve LET named subqueries before view resolution. This is a synchronous, local rewrite that
        // requires no cluster state — it simply substitutes named subquery bodies for their names.
        // Performing it before replaceViews ensures that LET names never reach field-caps and that
        // view bodies never see the caller's LET scope (parseView is invoked inside replaceViews).
        LetResolver.Resolution letResolution = LetResolver.resolve(
            parsedPlan,
            statement.letBindings(),
            maxCommandCount,
            maxCommandCountSource
        );
        parsedPlan = letResolution.plan();
        // Named subqueries that nothing references are not part of the plan. They are analyzed on their own once the views are
        // resolved, see analyzeUnreferencedSubqueries. A view that is read several times is parsed several times, hence the keys.
        Map<String, UnreferencedSubquery> unreferencedSubqueries = Collections.synchronizedMap(new LinkedHashMap<>());
        for (LetBinding unreferenced : letResolution.unreferenced()) {
            unreferencedSubqueries.put(unreferenced.name(), new UnreferencedSubquery(unreferenced, statement.settings(), false));
        }

        LOGGER.debug("ESQL resolved settings:\n{}", resolved);
        planSnapshot = planSnapshot.withSettings(resolved);
        request.setResolvedSettings(resolved);
        TimeSpanMarker viewResolutionProfile = executionInfo.queryProfile().viewResolution();
        viewResolutionProfile.start();
        // View and IN subquery resolution. IN_SUBQUERY telemetry is gathered from the result (ViewResolutionResult.hasInSubquery)
        // once resolution succeeds, because IN subqueries can be hidden inside view definitions and only become visible — and are
        // rewritten away into SemiJoin/AntiJoin/MarkJoin — during resolution. The WHERE counter is set by the analyzer/verifier plan
        // walk via FeatureMetric.WHERE matching SemiJoin/AntiJoin/MarkJoin too.
        // The weakest ViewBoundaryPreservation level that covers this request: a DSL filter needs view branches kept
        // so the rewriter can apply it at view outputs; a setting that must stop at view boundaries needs pass-through
        // view identity kept too — a view must produce the same rows whatever the caller's query settings say (a
        // materialized view would have baked its contents in). For a non-DEFAULT unmapped_fields, ResolveUnmapped skips
        // every view branch wholesale and null-fills outer references at the view's output instead; for
        // wildcards_match_datasets, the dataset rewrite turns wildcard dataset matching off inside view branches.
        ViewBoundaryPreservation boundaryPreservation = ViewBoundaryPreservation.NONE;
        if (ViewRequestFilterRewriter.appliesToViewOutputs(request.filter())) {
            boundaryPreservation = ViewBoundaryPreservation.KEEP_VIEW_BRANCHES;
        }
        if (ViewBoundaryPreservation.settingsRequireViewIdentity(
            QuerySettings.UNMAPPED_FIELDS.get(resolved),
            QuerySettings.WILDCARDS_MATCH_DATASETS.get(resolved)
        )) {
            boundaryPreservation = ViewBoundaryPreservation.KEEP_VIEW_IDENTITY;
        }
        viewResolver.replaceViews(
            parsedPlan,
            QuerySettings.PROJECT_ROUTING.get(resolved),
            QuerySettings.WILDCARDS_MATCH_VIEWS.get(resolved),
            QuerySettings.WILDCARDS_MATCH_DATASETS.get(resolved),
            // Resolve the view's own LET named subqueries before the resolver reads the plan. The statement is what the
            // resolver reads the definition's SET settings from, so the resolved plan has to stay on that statement.
            (query, viewName) -> planningCpu.meteredCpu(() -> {
                var viewStmt = parser.parseView(
                    query,
                    request.params(),
                    inferenceService.inferenceSettings(),
                    viewName,
                    request.pragmas(),
                    flags
                );
                LetResolver.Resolution viewLetResolution = LetResolver.resolve(
                    viewStmt.plan(),
                    viewStmt.letBindings(),
                    maxCommandCount,
                    maxCommandCountSource
                );
                // An analyze-only request is itself a check of a view definition or of an unreferenced named subquery. It
                // leaves the unreferenced named subqueries of the views it reads alone, or a view whose unreferenced named
                // subquery reads that same view would be analyzed without end.
                if (request.analyzeOnly() == false) {
                    for (LetBinding unreferenced : viewLetResolution.unreferenced()) {
                        unreferencedSubqueries.putIfAbsent(
                            viewName + "/" + unreferenced.name(),
                            new UnreferencedSubquery(unreferenced, viewStmt.settings(), true)
                        );
                    }
                }
                return new EsqlStatement(viewLetResolution.plan(), viewStmt.settings(), List.of());
            }),
            boundaryPreservation,
            maxCommandCount,
            maxCommandCountSource,
            planningCpu.meteredCpu(listener.delegateFailureAndWrap((l, viewResolution) -> {
                // Before the checks below, so that a query they reject still logs the views it resolved.
                request.setViewSettings(viewResolution.viewSettings());
                // Validate: no InSubquery expressions should survive view and subquery resolution.
                InSubqueryResolver.verify(viewResolution.plan());
                if (QuerySettings.EXEMPLARS.get(resolved).enabled()) {
                    verifyExemplarsQuery(viewResolution);
                }
                viewResolutionProfile.stop();
                analyzeUnreferencedSubqueries(
                    request,
                    List.copyOf(unreferencedSubqueries.values()),
                    queryTask,
                    l,
                    () -> analyseAndExecute(request, executionInfo, planRunner, queryTask, statement, resolved, viewResolution, l)
                );
            }))
        );
    }

    /**
     * A named subquery that neither the query nor another named subquery references, declared by the query or by the definition
     * of a view that the query reads.
     *
     * @param binding  the named subquery, its body already has the named subqueries declared before it substituted
     * @param settings the {@code SET} settings of the statement that declares it
     * @param inView   whether a view definition declares it, rather than the query
     */
    private record UnreferencedSubquery(LetBinding binding, List<QuerySetting> settings, boolean inView) {}

    /**
     * Analyzes the named subqueries that nothing references, then runs {@code next}.
     * <p>
     * Such a subquery is not part of the plan, so view resolution, field-caps, the analyzer and the verifier would never see it,
     * and a mistake in it, like an unknown index or function, would go unnoticed. Each one is analyzed as a query of its own
     * that stops after analysis, which keeps what it resolves (clusters, indices, enrich policies) apart from the state of this
     * query. A failure fails this query, as it would if the subquery were referenced. If they all pass, each gets a warning,
     * because declaring a named subquery without using it is most likely a mistake.
     * <p>
     * The analyses run one after the other, and none is started once the query is cancelled.
     */
    private void analyzeUnreferencedSubqueries(
        EsqlQueryRequest request,
        List<UnreferencedSubquery> unreferenced,
        CancellableTask queryTask,
        ActionListener<Versioned<Result>> listener,
        Runnable next
    ) {
        if (unreferenced.isEmpty()) {
            next.run();
            return;
        }
        // The analyses complete on their own threads, in their own contexts. Go back to the context of this request, which also
        // drops the warnings of the analyses themselves, and to a search thread, where planning continues.
        ActionListener<Void> analyzed = new ContextPreservingActionListener<>(
            threadPool.getThreadContext().newRestorableContext(false),
            listener.delegateFailureAndWrap(
                (l, ignored) -> threadPool.executor(ThreadPool.Names.SEARCH)
                    .execute(ActionRunnable.wrap(l, ll -> planningCpu.meteredCpu(() -> {
                        for (UnreferencedSubquery subquery : unreferenced) {
                            HeaderWarning.addWarning("{}", LetResolver.unreferencedWarning(subquery.binding()));
                        }
                        next.run();
                    })))
            )
        );
        analyzeUnreferencedSubqueries(request, unreferenced.iterator(), queryTask, analyzed);
    }

    private void analyzeUnreferencedSubqueries(
        EsqlQueryRequest request,
        Iterator<UnreferencedSubquery> remaining,
        CancellableTask queryTask,
        ActionListener<Void> listener
    ) {
        if (remaining.hasNext() == false) {
            listener.onResponse(null);
            return;
        }
        if (queryTask.isCancelled()) {
            listener.onFailure(new TaskCancelledException("cancelled"));
            return;
        }
        UnreferencedSubquery subquery = remaining.next();
        PreparedEsqlQueryRequest analysis = PreparedEsqlQueryRequest.analyzeOnly(
            request,
            new EsqlStatement(subquery.binding().plan(), subquery.settings(), List.of()),
            "LET subquery [" + subquery.binding().name() + "]"
        );
        if (subquery.inView()) {
            // The caller's settings stop at view boundaries, see ViewQuerySettings. The body of a view runs with what the
            // definition SETs, which is on the statement, and so does a named subquery that the definition declares.
            for (QuerySettingDef<?> setting : ViewQuerySettings.SETTINGS) {
                analysis.set(setting, null);
            }
            // The caller's filter applies to the rows the view returns. Here it would narrow the indices the body is analyzed
            // against, and a mistake in the body could go unnoticed.
            analysis.filter(null);
        }
        client.execute(
            EsqlQueryAction.INSTANCE,
            analysis,
            listener.delegateFailureAndWrap((l, response) -> analyzeUnreferencedSubqueries(request, remaining, queryTask, l))
        );
    }

    private static void verifyExemplarsQuery(ViewResolver.ViewResolutionResult viewResolution) {
        // TODO support views with exemplars. There's no technical reason to not support them, we just need to check them with tests
        if (viewResolution.viewQueries().isEmpty() == false) {
            throw new VerificationException(
                "The exemplars setting does not support views yet, found view(s) [{}]",
                String.join(", ", new TreeSet<>(viewResolution.viewQueries().keySet()))
            );
        }
        ExemplarsRewriter.verifyMetricsQuery(viewResolution.plan());
    }

    /**
     * Cheap request-level checks for the direct planning fast path. Everything that can change what the full pipeline
     * would plan (parameters, request filters, tables, request settings, views, datasets, cross-project mode) disables it.
     */
    private boolean fastPathEligible(EsqlQueryRequest request) {
        return request.analyzeOnly() == false
            && request.params().size() == 0
            && request.params().namedParams().isEmpty()
            && request.filter() == null
            && request.tables().isEmpty()
            && request.requestSettings().isEmpty()
            && crossProjectModeDecider.crossProjectEnabled() == false
            && projectMetadata != null
            && projectMetadata.custom(ViewMetadata.TYPE, ViewMetadata.EMPTY).views().isEmpty()
            && DatasetMetadata.get(projectMetadata).datasets().isEmpty();
    }

    /**
     * Plans a {@link FastPathParser.FastQuery} directly: one field caps round trip, then the same optimized logical fragment and
     * coordinator physical plan the full pipeline produces for these shapes, without running the analyzer or optimizer rule
     * engines. Any field the query uses that is missing, of an unsupported type or ambiguous makes it fall back to the full
     * pipeline through {@code fallback}; that only ever happens before anything observable (execution info, profile markers)
     * has been touched.
     */
    private void executeFastPath(
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PlanRunner planRunner,
        FastPathParser.FastQuery fastQuery,
        ActionListener<Versioned<Result>> listener,
        Runnable fallback
    ) {
        ResolvedSettings resolved = QuerySettings.resolve(
            clusterService.state().metadata().settings(),
            clusterService.getSettings(),
            request.requestSettings(),
            null,
            SettingsValidationContext.from(crossProjectModeDecider),
            verifier.licenseState()
        );
        if (QuerySettings.UNMAPPED_FIELDS.get(resolved) != UnmappedResolution.DEFAULT
            || ApproximationSettings.isOn(QuerySettings.APPROXIMATION.get(resolved))
            || QuerySettings.EXEMPLARS.get(resolved).enabled()) {
            fallback.run();
            return;
        }
        if (PlanJsonLog.isEnabled()) {
            // The plan of every stage is logged, and the full pipeline is what goes through all of them.
            fallback.run();
            return;
        }
        if (fastQuery.filtersOn(MetadataAttribute.TIMESTAMP_FIELD)) {
            // The full pipeline resolves the indices of such a query with the time range of the filter, which can leave indices
            // and the fields only they map out of the result, and reports the range (see QueryTimeRangeExtractor).
            fallback.run();
            return;
        }
        Integer limit = fastQuery.limit();
        if (limit == null) {
            limit = analyzerSettings.resultTruncationDefaultSize();
        } else if (limit == 0 || limit > analyzerSettings.resultTruncationMaxSize()) {
            fallback.run();
            return;
        }
        final int finalLimit = limit;
        Set<String> fieldNames;
        if (fastQuery.keep() == null) {
            fieldNames = IndexResolver.ALL_FIELDS;
        } else {
            // The parents of dotted names are asked for too: a name under a flattened field is one of its keys in that index,
            // which only the full pipeline resolves (see fastPathLogical).
            fieldNames = withParentPaths(fastQuery.referencedFields());
            if (fieldNames.isEmpty()) {
                fieldNames = IndexResolver.INDEX_METADATA_FIELD; // only _source is kept: ask for the lightest field, like the full pipeline
            }
        }
        indexResolver.resolveMainIndicesVersioned(
            fastQuery.indexPattern(),
            fieldNames,
            null,
            false,
            false,
            localClusterMinimumVersion,
            false,
            false,
            false,
            false,
            false,
            false,
            null,
            indicesExpressionGrouper,
            null,
            planningCpu.meteredCpu(ActionListener.wrap(resolution -> {
                FastPathLogical logical = null;
                Configuration configuration = null;
                try {
                    if (resolution.inner().isValid() && resolution.inner().failures().isEmpty()) {
                        configuration = fastPathConfiguration(request, resolved);
                        LogicalOptimizerContext optimizerContext = new LogicalOptimizerContext(
                            configuration,
                            configuration.newFoldContext(),
                            resolution.minimumVersion(),
                            flags
                        );
                        logical = fastPathLogical(fastQuery, finalLimit, resolution.inner().get(), optimizerContext);
                    }
                } catch (Exception e) {
                    LOGGER.debug("fast path planning failed, falling back", e);
                    logical = null;
                }
                if (logical == null) {
                    fallback.run();
                    return;
                }
                final Configuration finalConfiguration = configuration;
                final FastPathLogical finalLogical = logical;
                // Full text predicates get their query builders rewritten on the coordinator exactly like the full pipeline does
                // (PreMapper): this is where a MATCH on a semantic_text field is intercepted and its inference endpoint resolved.
                preMapper.preMapper(
                    new Versioned<>(logical.fragment(), resolution.minimumVersion()),
                    planningCpu.meteredCpu(ActionListener.wrap(rewrittenFragment -> {
                        PhysicalPlan physicalPlan;
                        try {
                            physicalPlan = fastPathPhysical(finalLogical, rewrittenFragment);
                        } catch (Exception e) {
                            LOGGER.debug("fast path planning failed, falling back", e);
                            fallback.run();
                            return;
                        }
                        // Past this point a failure is the query's failure, never a reason to run the full pipeline as well.
                        ActionListener.run(
                            listener,
                            l -> commitFastPath(
                                request,
                                executionInfo,
                                planRunner,
                                fastQuery,
                                resolved,
                                resolution,
                                finalConfiguration,
                                physicalPlan,
                                l
                            )
                        );
                    }, e -> {
                        // Let the full pipeline produce the user facing error (e.g. a missing inference endpoint).
                        LOGGER.debug("fast path query rewrite failed, falling back", e);
                        fallback.run();
                    }))
                );
            }, e -> {
                // Let the full pipeline produce the user facing error for an unknown index or a field caps failure.
                LOGGER.debug("fast path index resolution failed, falling back", e);
                fallback.run();
            }))
        );
    }

    /**
     * The point of no return of the fast path: records what the full pipeline would have recorded for this query (profile
     * markers, telemetry, execution info) and runs the plan.
     */
    private void commitFastPath(
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PlanRunner planRunner,
        FastPathParser.FastQuery fastQuery,
        ResolvedSettings resolved,
        Versioned<IndexResolution> resolution,
        Configuration configuration,
        PhysicalPlan physicalPlan,
        ActionListener<Versioned<Result>> listener
    ) {
        // Committed: from here on the query is observable as a fast path query.
        if (fastQuery.limit() == null) {
            // The analyzer's warning for a query without a LIMIT, see AddImplicitLimit.
            HeaderWarning.addWarning("No limit defined, adding default limit of [{}]", analyzerSettings.resultTruncationDefaultSize());
        }
        EsqlQueryProfile profile = executionInfo.queryProfile();
        for (TimeSpanMarker marker : List.of(
            profile.parsing(),
            profile.viewResolution(),
            profile.datasetResolution(),
            profile.preAnalysis(),
            profile.indicesResolutionMarker(),
            profile.enrichResolutionMarker(),
            profile.inferenceResolutionMarker(),
            profile.analysis()
        )) {
            marker.start();
            marker.stop();
        }
        profile.incFieldCapsCalls();
        profile.setUnmappedResolution(UnmappedResolution.DEFAULT);
        request.setResolvedSettings(resolved);
        gatherFastPathTelemetry(fastQuery, physicalPlan, resolved);
        // A fast path query reads one index pattern with FROM. Its requested time range stays unset: the request has no
        // filter and the query none on @timestamp.
        planTelemetry.sourceCommand(QuerySourceCommand.FROM);
        // Registers the local cluster the way the full pipeline does before field caps (the parser rejects remote patterns).
        EsqlCCSUtils.initCrossClusterState(
            indicesExpressionGrouper,
            verifier.licenseState(),
            Set.of(new IndexPattern(Source.EMPTY, fastQuery.indexPattern())),
            executionInfo
        );
        planSnapshot = planSnapshot.withSettings(resolved).withPhysical(physicalPlan);
        EsqlCCSUtils.updateExecutionInfoAtEndOfPlanning(executionInfo);
        profile.planningCpuNanos(planningCpu.finish());
        planRunner.columnMetadata(Map.of());
        TransportVersion minimumVersion = resolution.minimumVersion();
        planRunner.run(
            PlanRunner.Role.OUTPUT,
            physicalPlan,
            configuration,
            configuration.newFoldContext(),
            request.profile() ? new PlanTimeProfile() : null,
            null,
            listener.map(result -> attachAdditionalData(result, Map.of(), null, minimumVersion))
        );
    }

    /**
     * Records the same telemetry the full pipeline records for this query: command and function usage are gathered from the
     * parsed shape of the query (FROM, WHERE, KEEP, SORT, LIMIT), which is what the full pipeline traverses, rather than from
     * the optimized plan where KEEP has become a Project and SORT + LIMIT a TopN.
     */
    private void gatherFastPathTelemetry(FastPathParser.FastQuery fastQuery, PhysicalPlan physicalPlan, ResolvedSettings resolved) {
        Source source = Source.EMPTY;
        FragmentExec fragment = (FragmentExec) physicalPlan.collectFirstChildren(FragmentExec.class::isInstance).get(0);
        EsRelation relation = (EsRelation) fragment.fragment().collectFirstChildren(EsRelation.class::isInstance).get(0);
        Expression condition = fragment.fragment()
            .collectFirstChildren(Filter.class::isInstance)
            .stream()
            .map(f -> ((Filter) f).condition())
            .findFirst()
            .orElse(null);
        List<Order> orders = fragment.fragment()
            .collectFirstChildren(TopN.class::isInstance)
            .stream()
            .map(t -> ((TopN) t).order())
            .findFirst()
            .orElse(List.of());
        // The parsed shape, for the command and function telemetry the full pipeline gathers from the parsed plan.
        List<NamedExpression> metadataFields = fastQuery.metadata().stream().map(name -> MetadataAttribute.create(source, name)).toList();
        LogicalPlan parsedShape = new UnresolvedRelation(
            source,
            new IndexPattern(source, fastQuery.indexPattern()),
            false,
            metadataFields,
            IndexMode.STANDARD,
            null,
            "FROM"
        );
        if (metadataFields.isEmpty() == false) {
            parsedShape = new UnresolvedMetadata(source, parsedShape, metadataFields);
        }
        // The analyzed shape, for the feature metrics the analyzer and verifier gather after resolution.
        LogicalPlan analyzedShape = relation;
        if (condition != null) {
            parsedShape = new Filter(source, parsedShape, condition);
            analyzedShape = new Filter(source, analyzedShape, condition);
        }
        if (fastQuery.keep() != null) {
            List<Attribute> kept = relation.output().stream().filter(a -> fastQuery.keep().contains(a.name())).toList();
            parsedShape = new Keep(source, parsedShape, kept);
            analyzedShape = new Keep(source, analyzedShape, kept);
        }
        if (orders.isEmpty() == false) {
            parsedShape = new OrderBy(source, parsedShape, orders);
            analyzedShape = new OrderBy(source, analyzedShape, orders);
        }
        if (fastQuery.limit() != null) {
            Literal limit = Literal.integer(source, fastQuery.limit());
            parsedShape = new Limit(source, limit, parsedShape);
            analyzedShape = new Limit(source, limit, analyzedShape);
        }
        gatherPlanTelemetry(parsedShape, List.of(), resolved, Map.of());
        if (metrics != null) {
            BitSet bits = new BitSet(FeatureMetric.values().length);
            if (fastQuery.limit() != null) {
                bits.set(FeatureMetric.LIMIT.ordinal());
            }
            analyzedShape.forEachDown(p -> FeatureMetric.set(p, bits));
            for (int i = bits.nextSetBit(0); i >= 0; i = bits.nextSetBit(i + 1)) {
                metrics.inc(FeatureMetric.values()[i]);
            }
            Set<Class<?>> functions = new HashSet<>();
            analyzedShape.forEachExpressionDown(Function.class, f -> functions.add(f.getClass()));
            functions.forEach(metrics::incFunctionMetric);
            metrics.incResolvedSettings(resolved);
            metrics.incViewSettings(List.of());
        }
    }

    /** The names plus every parent path of the dotted ones, e.g. {@code a.b.c} adds {@code a} and {@code a.b}. */
    private static Set<String> withParentPaths(Set<String> names) {
        Set<String> all = new LinkedHashSet<>(names);
        for (String name : names) {
            for (int dot = name.indexOf('.'); dot > 0; dot = name.indexOf('.', dot + 1)) {
                all.add(name.substring(0, dot));
            }
        }
        return all;
    }

    private Configuration fastPathConfiguration(EsqlQueryRequest request, ResolvedSettings resolved) {
        ZoneId timeZone = QuerySettings.TIME_ZONE.get(resolved);
        return new Configuration(
            Instant.now(Clock.tick(Clock.system(timeZone), Duration.ofNanos(1))),
            request.locale() != null ? request.locale() : Locale.US,
            null,
            clusterName,
            request.pragmas(),
            analyzerSettings.resultTruncationMaxSize(),
            analyzerSettings.resultTruncationDefaultSize(),
            request.query(),
            request.profile(),
            request.tables(),
            System.nanoTime(),
            request.allowPartialResults(),
            analyzerSettings.timeseriesResultTruncationMaxSize(),
            analyzerSettings.timeseriesResultTruncationDefaultSize(),
            resolved,
            Map.of()
        );
    }

    /**
     * The optimized logical fragment of a fast path query plus what the coordinator plan on top of it needs.
     */
    private record FastPathLogical(
        LogicalPlan fragment,
        List<Order> orders,
        Literal limit,
        List<Attribute> fragmentOutput,
        List<? extends NamedExpression> output,
        @Nullable Fetch fetch
    ) {}

    /**
     * Builds the optimized logical fragment the full pipeline would produce for a fast path query, or {@code null} when a field
     * it uses is not usable as is (missing, unsupported, ambiguous across indices, or of a type the fast path does not translate).
     */
    private static FastPathLogical fastPathLogical(
        FastPathParser.FastQuery fastQuery,
        int limit,
        EsIndex esIndex,
        LogicalOptimizerContext optimizerContext
    ) {
        Source source = Source.EMPTY;
        List<Attribute> mapped = Analyzer.mappingAsAttributes(source, esIndex.mapping());
        Map<String, FieldAttribute> byName = new HashMap<>();
        // A parent that is a flattened field in some index holds the name as one of its keys there. The parent is then either
        // flattened everywhere or, when another index maps it differently (say a keyword with this name as a multi-field), a
        // field with conflicting types, so any parent that is not a plain field of another type sends the query to the full
        // pipeline, which knows how to read keys.
        Set<String> mayHoldKeys = new HashSet<>();
        for (Attribute attribute : mapped) {
            if (attribute.dataType() == DataType.FLATTENED
                || (attribute instanceof FieldAttribute fieldAttribute && isPlainField(fieldAttribute.field()) == false)) {
                mayHoldKeys.add(attribute.name());
            }
        }
        for (String name : fastQuery.referencedFields()) {
            for (int dot = name.indexOf('.'); dot > 0; dot = name.indexOf('.', dot + 1)) {
                if (mayHoldKeys.contains(name.substring(0, dot))) {
                    return null;
                }
            }
        }
        for (Attribute attribute : mapped) {
            if (attribute instanceof FieldAttribute fieldAttribute) {
                if (isPlainField(fieldAttribute.field()) == false) {
                    if (fastQuery.keep() == null) {
                        return null; // every field is output, and this one needs the analyzer's treatment
                    }
                    continue;
                }
                byName.put(attribute.name(), fieldAttribute);
            } else {
                return null;
            }
        }
        // The relation only carries the fields the plan reads, like the optimized plan does.
        Set<String> referenced = fastQuery.referencedFields();
        List<Attribute> relationAttributes = new ArrayList<>();
        for (Attribute attribute : mapped) {
            if (fastQuery.keep() == null || referenced.contains(attribute.name())) {
                relationAttributes.add(attribute);
            }
        }
        if (relationAttributes.isEmpty() && fastQuery.metadata().isEmpty()) {
            return null; // an index without fields needs the analyzer's "no fields" handling
        }
        for (String name : referenced) {
            FieldAttribute attribute = byName.get(name);
            if (attribute == null || attribute.dataType() == DataType.OBJECT) {
                return null;
            }
        }
        // The analyzer appends the metadata attributes after the mapped fields, in the order requested; the optimizer then
        // prunes the ones the plan does not read (a pruned _score means the data nodes do not score at all).
        Map<String, Attribute> metadataByName = new HashMap<>();
        for (String name : fastQuery.metadata()) {
            Attribute attribute = MetadataAttribute.create(source, name).toAttribute();
            metadataByName.put(name, attribute);
            if (fastQuery.keep() == null
                || fastQuery.keep().contains(name)
                || fastQuery.sort().stream().anyMatch(k -> k.field().equals(name))) {
                relationAttributes.add(attribute);
            }
        }
        LogicalPlan plan = new EsRelation(
            source,
            esIndex.name(),
            IndexMode.STANDARD,
            esIndex.originalIndices(),
            esIndex.concreteIndices(),
            esIndex.indexProperties(),
            relationAttributes.isEmpty() ? Analyzer.NO_FIELDS : relationAttributes
        );
        if (fastQuery.where() != null) {
            Expression condition = fastPathCondition(fastQuery.where(), byName, optimizerContext);
            if (condition == null) {
                return null;
            }
            plan = new Filter(source, plan, condition);
        }
        Literal limitLiteral = Literal.integer(source, limit);
        List<Order> orders = new ArrayList<>();
        for (FastPathParser.SortKey key : fastQuery.sort()) {
            Attribute attribute = byName.containsKey(key.field()) ? byName.get(key.field()) : metadataByName.get(key.field());
            if (attribute == null) {
                return null; // sorting on an unknown field is the analyzer's error to report
            }
            DataType type = attribute.dataType();
            if (DataType.isString(type) == false && type.isNumeric() == false && type != DataType.BOOLEAN && type != DataType.DATETIME) {
                return null;
            }
            if (type == DataType.TEXT) {
                return null; // the analyzer rejects sorting on text fields
            }
            // _source fails the type check above; _id (keyword) and _score (double) sort like mapped fields of those types
            Order.OrderDirection direction = key.ascending() ? Order.OrderDirection.ASC : Order.OrderDirection.DESC;
            Order.NullsPosition nulls = key.nullsFirst() == null
                ? (key.ascending() ? Order.NullsPosition.LAST : Order.NullsPosition.FIRST)
                : (key.nullsFirst() ? Order.NullsPosition.FIRST : Order.NullsPosition.LAST);
            orders.add(new Order(source, attribute, direction, nulls));
        }
        if (orders.isEmpty()) {
            plan = new Limit(source, limitLiteral, plan);
        } else {
            plan = new TopN(source, plan, orders, limitLiteral, false);
        }
        List<Attribute> output;
        List<Attribute> fragmentOutput;
        if (fastQuery.keep() != null) {
            List<Attribute> projections = new ArrayList<>();
            for (String name : fastQuery.keep()) {
                Attribute attribute = metadataByName.containsKey(name) ? metadataByName.get(name) : byName.get(name);
                if (attribute == null) {
                    return null; // KEEP of a metadata field that was not requested is the analyzer's error to report
                }
                projections.add(attribute);
            }
            output = projections;
            // The fragment also ships what the coordinator's TopN sorts on, in relation order, like ProjectAwayColumns does.
            Set<String> required = new HashSet<>(fastQuery.keep());
            for (Order order : orders) {
                required.add(((Attribute) order.child()).name());
            }
            fragmentOutput = relationAttributes.stream().filter(a -> required.contains(a.name())).toList();
        } else {
            output = relationAttributes;
            fragmentOutput = relationAttributes;
        }
        // The fetch phase loads the columns the cut does not read for the global winners only. The rule of the logical optimizer
        // that plans it decides here as well, on the plan the optimizer would hand it: when it rewrites the plan, the data nodes
        // run what is below the Fetch and the coordinator fetches on top of its own cut (see fastPathPhysical).
        LogicalPlan optimized = new Project(source, plan, output);
        LogicalPlan withFetch = new PlanFetch().apply(optimized, optimizerContext);
        if (withFetch != optimized) {
            if (withFetch instanceof Project project && project.child() instanceof Fetch fetch) {
                return new FastPathLogical(fetch.child(), orders, limitLiteral, fetch.child().output(), project.projections(), fetch);
            }
            return null; // a shape of the rule this method does not know
        }
        // The full pipeline always projects inside the fragment (ProjectAwayColumns) and keeps a projection on top.
        plan = new Project(source, plan, fragmentOutput);
        return new FastPathLogical(plan, orders, limitLiteral, fragmentOutput, output, null);
    }

    /**
     * The coordinator plan the full pipeline would produce on top of a (query builder rewritten) fast path fragment.
     */
    private static PhysicalPlan fastPathPhysical(FastPathLogical logical, LogicalPlan fragment) {
        Source source = Source.EMPTY;
        PhysicalPlan physical = new ExchangeExec(source, logical.fragmentOutput(), false, new FragmentExec(fragment));
        physical = logical.orders().isEmpty()
            ? new LimitExec(source, physical, logical.limit(), null)
            : new TopNExec(source, physical, logical.orders(), logical.limit(), null).withSortedInput();
        Fetch fetch = logical.fetch();
        if (fetch != null) {
            // What the mapper builds for a Fetch: the projection below it, then the fetch of the other columns for the winners.
            physical = new ProjectExec(source, physical, logical.fragmentOutput());
            physical = new FetchExec(
                fetch.source(),
                physical,
                fetch.doc(),
                fetch.fetchedAttributes(),
                fetch.indexPattern(),
                fetch.originalIndices(),
                null
            );
        }
        physical = new ProjectExec(source, physical, logical.output());
        return EstimatesRowSize.estimateRowSize(0, physical);
    }

    /**
     * Whether a field resolved the same way in every index, with a type the fast path can ship and translate as is. Anything
     * else (type conflicts, union types, unsupported, unmapped-in-some-index, runtime function fields) needs the analyzer.
     */
    private static boolean isPlainField(EsField field) {
        return field.getClass() == EsField.class
            || field.getClass() == KeywordEsField.class
            || field.getClass() == TextEsField.class
            || field.getClass() == DateEsField.class;
    }

    private static Expression fastPathCondition(
        FastPathParser.Cond cond,
        Map<String, FieldAttribute> byName,
        LogicalOptimizerContext optimizerContext
    ) {
        Configuration configuration = optimizerContext.configuration();
        return switch (cond) {
            case FastPathParser.And and -> {
                Expression left = fastPathCondition(and.left(), byName, optimizerContext);
                Expression right = fastPathCondition(and.right(), byName, optimizerContext);
                yield left == null || right == null ? null : new And(and.source(), left, right);
            }
            case FastPathParser.Or or -> {
                Expression left = fastPathCondition(or.left(), byName, optimizerContext);
                Expression right = fastPathCondition(or.right(), byName, optimizerContext);
                yield left == null || right == null ? null : new Or(or.source(), left, right);
            }
            case FastPathParser.Not not -> {
                Expression child = fastPathCondition(not.child(), byName, optimizerContext);
                yield child == null ? null : new Not(not.source(), child);
            }
            case FastPathParser.LikePred like -> {
                FieldAttribute resolved = byName.get(like.field());
                if (resolved == null || DataType.isString(resolved.dataType()) == false) {
                    yield null;
                }
                Attribute field = resolved.withLocation(like.fieldSource());
                WildcardLike wildcardLike;
                try {
                    wildcardLike = new WildcardLike(like.source(), field, new WildcardPattern(like.pattern()));
                } catch (Exception e) {
                    yield null; // an invalid pattern: the full parser reports it
                }
                // The logical optimizer's rewrite of a LIKE (equality, IsNotNull, StartsWith/EndsWith/Contains decompositions).
                yield ReplaceRegexMatch.replace(wildcardLike, optimizerContext);
            }
            case FastPathParser.MatchPred match -> {
                FieldAttribute resolved = byName.get(match.field());
                if (resolved == null) {
                    yield null;
                }
                Attribute field = resolved.withLocation(match.fieldSource());
                // A string query on a string field, or a number on a numeric field; the other combinations the full
                // pipeline accepts (a string query on any field type) are left to it.
                Literal query = switch (match.lit().kind()) {
                    case STRING -> DataType.isString(field.dataType()) ? Literal.keyword(match.source(), match.lit().text()) : null;
                    case INTEGER, DECIMAL -> field.dataType().isNumeric() ? numericLiteral(match.source(), match.lit()) : null;
                    case BOOLEAN -> null;
                };
                if (query == null) {
                    yield null;
                }
                yield switch (match.kind()) {
                    case OPERATOR -> new MatchOperator(match.source(), field, query);
                    case MATCH -> new Match(match.source(), field, query, null, null);
                    case MATCH_PHRASE -> new MatchPhrase(match.source(), field, query, null, null);
                };
            }
            case FastPathParser.Cmp cmp -> {
                FieldAttribute resolved = byName.get(cmp.field());
                if (resolved == null) {
                    yield null;
                }
                Attribute field = resolved.withLocation(cmp.fieldSource());
                DataType type = field.dataType();
                FastPathParser.Lit lit = cmp.lit();
                Literal literal;
                try {
                    literal = switch (lit.kind()) {
                        case STRING -> {
                            if (type == DataType.KEYWORD) {
                                yield Literal.keyword(cmp.source(), lit.text());
                            }
                            if (type == DataType.DATETIME || type == DataType.DATE_NANOS) {
                                // The analyzer's implicit cast of a string literal compared to a date field (ImplicitCasting).
                                yield new Literal(
                                    cmp.source(),
                                    EsqlDataTypeConverter.convert(new BytesRef(lit.text()), type, configuration),
                                    type
                                );
                            }
                            yield null;
                        }
                        case BOOLEAN -> type == DataType.BOOLEAN
                            ? new Literal(cmp.source(), Booleans.parseBoolean(lit.text()), DataType.BOOLEAN)
                            : null;
                        case INTEGER -> type == DataType.INTEGER || type == DataType.LONG || type == DataType.DOUBLE
                            ? numericLiteral(cmp.source(), lit)
                            : null;
                        case DECIMAL -> type == DataType.DOUBLE ? numericLiteral(cmp.source(), lit) : null;
                    };
                } catch (Exception e) {
                    // An unparsable number or date: the full pipeline reports it.
                    literal = null;
                }
                if (literal == null) {
                    yield null;
                }
                ZoneId zoneId = DateUtils.UTC; // what the parser uses for comparisons
                yield switch (cmp.op()) {
                    case EQ -> new Equals(cmp.source(), field, literal, zoneId);
                    case NEQ -> new Not(cmp.source(), new Equals(cmp.source(), field, literal, zoneId));
                    case LT -> new LessThan(cmp.source(), field, literal, zoneId);
                    case LTE -> new LessThanOrEqual(cmp.source(), field, literal, zoneId);
                    case GT -> new GreaterThan(cmp.source(), field, literal, zoneId);
                    case GTE -> new GreaterThanOrEqual(cmp.source(), field, literal, zoneId);
                };
            }
        };
    }

    /** The literal the full parser builds for a number token: an integer when it fits, a long otherwise, a double with a dot. */
    private static Literal numericLiteral(Source source, FastPathParser.Lit lit) {
        if (lit.kind() == FastPathParser.Lit.Kind.DECIMAL) {
            return Literal.fromDouble(source, Double.parseDouble(lit.text()));
        }
        long value = Long.parseLong(lit.text());
        return value == (int) value ? Literal.integer(source, (int) value) : Literal.fromLong(source, value);
    }

    private void analyseAndExecute(
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PlanRunner planRunner,
        CancellableTask queryTask,
        EsqlStatement statement,
        ResolvedSettings resolved,
        ViewResolver.ViewResolutionResult viewResolution,
        ActionListener<Versioned<Result>> listener
    ) {
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH);
        assert planningCpu.isMeteringCurrentThread() : "analyseAndExecute reached on an unmetered thread";

        // Skip all telemetry and side effects for diagnostic invocations: explain mode and the analyze-only pass
        // that validates a view definition. The EXPLAIN command itself was already counted at parse time
        // (planTelemetry.command(explain)). Traversing the inner query would inflate FeatureMetric.VIEW,
        // FeatureMetric.IN_SUBQUERY, STATS, WHERE, etc. with diagnostic invocations that are not real feature
        // usage; and requestIpLocationDownloads must not trigger a real database download for a diagnostic call.
        if (explainContext == null && request.analyzeOnly() == false) {
            // stack telemetry
            gatherViewMetrics(viewResolution);
            gatherInSubqueryMetrics(viewResolution);
            gatherLetMetrics(statement);
            gatherSettingsMetrics(request, statement, resolved, viewResolution.viewSettings());
            // APM
            gatherPlanTelemetry(viewResolution.plan(), statement.settings(), resolved, viewResolution.viewSettings());
            // Trigger IP location database downloads for any IP_LOCATION command
            requestIpLocationDownloads(viewResolution.plan());
        }

        PlanTimeProfile planTimeProfile = request.profile() ? new PlanTimeProfile() : null;

        ZoneId timeZone = QuerySettings.TIME_ZONE.get(resolved);
        boolean hasInto = viewResolution.plan().anyMatch(Into.class::isInstance);
        try {
            VerificationException remoteSource = hasInto ? remoteSourceOfInto(viewResolution.plan()) : null;
            if (remoteSource != null) {
                listener.onFailure(remoteSource);
                return;
            }
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        if (hasInto && request.allowPartialResultsRequested()) {
            HeaderWarning.addWarning("INTO does not return partial results, so [allow_partial_results] is ignored");
        }
        // A partial INTO would still have written the rows of the shards that succeeded
        boolean allowPartialResults = request.allowPartialResults() && hasInto == false;
        Configuration configuration = new Configuration(
            Instant.now(Clock.tick(Clock.system(timeZone), Duration.ofNanos(1))),
            request.locale() != null ? request.locale() : Locale.US,
            // TODO: plug-in security
            null,
            clusterName,
            request.pragmas(),
            analyzerSettings.resultTruncationMaxSize(),
            analyzerSettings.resultTruncationDefaultSize(),
            request.query(),
            request.profile(),
            request.tables(),
            System.nanoTime(),
            allowPartialResults,
            analyzerSettings.timeseriesResultTruncationMaxSize(),
            analyzerSettings.timeseriesResultTruncationDefaultSize(),
            resolved,
            viewResolution.viewQueries()
        ).withFlattenedKeys(EsqlPlugin.FLATTENED_KEYS_FEATURE_FLAG.isEnabled() && indexResolver.flattenedDataTypeEnabled());

        // Pre-analysis pass over the uncompacted plan from ViewResolver: reshape user-written
        // Subquery/UnionAll structures into BranchPlan. ViewShadowRelation siblings and nested
        // BranchPlans are intentionally preserved here — they are stripped/flattened in
        // ViewCompaction.postIndexResolution(), which runs as an analyzer rule after ResolveTable so
        // lenient field-caps can pair each shadow with its strict sibling.
        LogicalPlan plan = ViewCompaction.preIndexResolution(viewResolution.plan());
        // For EXPLAIN (detected and unwrapped right after parsing), enable profile to capture plans from all nodes
        final Configuration finalConfiguration = explainContext != null ? configuration.withExplainOnly() : configuration;
        final FoldContext foldContext = finalConfiguration.newFoldContext();
        // Extract timestamp bounds eagerly from the request filter so they can be threaded through to the analyzer
        // and to listing, even when index resolution is retried without the filter (e.g. because the filter covers
        // an empty time range). Extraction uses configuration::absoluteStartedTimeInMillis, the query's now.
        // Also kept on the request, combined with the range in the query itself, so the time range the query asked for is known
        // however the query ends from here on. It is deliberately not extracted earlier, against a now of its own: planning must
        // resolve date math against the same now as NOW() and the filter on the data nodes.
        TimestampBounds timestampBounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(
            request.filter(),
            finalConfiguration::absoluteStartedTimeInMillis
        );
        request.setRequestedTimeRange(
            QueryTimeRangeExtractor.requestedTimeRange(plan, timestampBounds, finalConfiguration, functionRegistry)
        );
        // The time range of a WHERE ahead of each METRICS_INFO and TS_INFO, which is read from the plan before it is analyzed
        final MetricsInfoTimeRangeRewriter.QueryTimeRanges infoCommandsTimeRanges = MetricsInfoTimeRangeRewriter.queryTimeRanges(
            plan,
            flags.metricsInfoMaxTimeRange(),
            finalConfiguration,
            functionRegistry
        );

        analyzedPlan(
            plan,
            QuerySettings.UNMAPPED_FIELDS.get(finalConfiguration.resolvedSettings()),
            finalConfiguration,
            executionInfo,
            request.filter(),
            timestampBounds,
            viewResolution.indexViewOrigins(),
            viewResolution.viewSettings(),
            new ActionListener<Versioned<LogicalPlan>>() {
                @Override
                public void onResponse(Versioned<LogicalPlan> analyzedPlan) {
                    assert ThreadPool.assertCurrentThreadPool(
                        ThreadPool.Names.SEARCH,
                        ThreadPool.Names.SEARCH_COORDINATION,
                        ThreadPool.Names.SYSTEM_READ,
                        // External source resolution ({@link ExternalSourceResolver}) dispatches through the external
                        // blob-store pool and this callback is reached on that thread.
                        EsqlPlugin.externalBlobStorePool()
                    );
                    assert planningCpu.isMeteringCurrentThread() : "analyzed-plan callback reached on an unmetered thread";

                    TransportVersion minimumVersion = analyzedPlan.minimumVersion();
                    analyzedOutput = analyzedPlan.inner().output();
                    // Data nodes read the keys of flattened fields only if every node does
                    Configuration executionConfiguration = finalConfiguration.withFlattenedKeys(
                        finalConfiguration.flattenedKeys(minimumVersion)
                    );

                    if (request.analyzeOnly()) {
                        EsqlCCSUtils.updateExecutionInfoAtEndOfPlanning(executionInfo);
                        executionInfo.queryProfile().planningCpuNanos(planningCpu.finish());
                        listener.onResponse(
                            new Versioned<>(
                                new Result(
                                    analyzedPlan.inner().output(),
                                    List.of(),
                                    Map.of(),
                                    finalConfiguration,
                                    DriverCompletionInfo.EMPTY,
                                    executionInfo,
                                    null
                                ),
                                minimumVersion
                            )
                        );
                        return;
                    }

                    // Apply the out-of-band request filter to external-source (dataset) leaves, translated
                    // against each source's schema. Index leaves keep their existing filter path.
                    // Applies the translatable subset and drops the rest with a warning naming each clause.
                    // This callback runs outside the SubscribableListener chain below, so a synchronous throw here
                    // would not be routed to the listener — catch it and fail the query explicitly.
                    final LogicalPlan plan;
                    try {
                        LogicalPlan afterDatasetFilter = RequestFilterRewriter.rewrite(
                            analyzedPlan.inner(),
                            request.filter(),
                            finalConfiguration,
                            minimumVersion,
                            true
                        );
                        LogicalPlan afterEqlFilter = applyRequestFilterToEqlSources(afterDatasetFilter, request.filter(), minimumVersion);
                        // Apply the request filter to view subplan outputs: the filter is translated against each
                        // view's output schema and inserted as an ordinary Filter above the view's subplan, so it
                        // applies after the view's own processing (STATS, EVAL, RENAME, …) rather than being
                        // pushed into the view's source indices as a Lucene query.
                        LogicalPlan afterViewFilter = ViewRequestFilterRewriter.rewrite(
                            afterEqlFilter,
                            request.filter(),
                            finalConfiguration,
                            minimumVersion
                        );
                        // Cap how far back METRICS_INFO and TS_INFO read
                        plan = MetricsInfoTimeRangeRewriter.capTimeRange(
                            afterViewFilter,
                            flags.metricsInfoMaxTimeRange(),
                            request.filter(),
                            infoCommandsTimeRanges,
                            finalConfiguration.now()
                        );
                    } catch (Exception e) {
                        listener.onFailure(e);
                        return;
                    }
                    // Capture the analyzed plan for failure-path logging: schema-resolved,
                    // PROMQL→TS conversion done, but surrogate rewrites haven't fired yet.
                    planSnapshot = planSnapshot.withAnalyzed(plan);
                    // Flag external-source usage on the execution info so the coordinator emits external-source-scoped
                    // operational metrics and query metering for any query whose analyzed plan references one, even if
                    // nothing ends up being scanned.
                    if (plan.anyMatch(ExternalRelation.class::isInstance)) {
                        executionInfo.markExternalSource();
                        recordExternalRelations(plan, planTelemetry);
                    }

                    var logicalPlanPreOptimizer = new LogicalPlanPreOptimizer(
                        new LogicalPreOptimizerContext(foldContext, inferenceService, minimumVersion)
                    );
                    var logicalPlanOptimizer = new LogicalPlanOptimizer(
                        new LogicalOptimizerContext(finalConfiguration, foldContext, minimumVersion, flags)
                    );
                    var physicalPlanOptimizer = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(configuration, minimumVersion));

                    var columnMetadata = new Holder<Map<NameId, Map<String, Object>>>();
                    SubscribableListener.<LogicalPlan>newForked(l -> preOptimizedPlan(plan, logicalPlanPreOptimizer, planTimeProfile, l))
                        .<LogicalPlan>andThen((l, p) -> {
                            assert planningCpu.isMeteringCurrentThread() : "logical optimizer reached on an unmetered thread";
                            preMapper.preMapper(
                                new Versioned<>(optimizedPlan(p, logicalPlanOptimizer, planTimeProfile), minimumVersion),
                                planningCpu.meteredCpu(l)
                            );
                        })
                        .<LogicalPlan>andThen(
                            (l, p) -> LogicalPlanPostOptimizer.INSTANCE.postOptimize(
                                p,
                                new LogicalPostOptimizerContext(
                                    finalConfiguration,
                                    request.filter(),
                                    flags,
                                    minimumVersion,
                                    transportService,
                                    queryTask
                                ),
                                planningCpu.meteredCpu(l)
                            )
                        )
                        .<Result>andThen((l, p) -> {
                            columnMetadata.set(
                                createColumnMetadata(
                                    p,
                                    foldContext,
                                    QuerySettings.COLUMN_METADATA.get(finalConfiguration.resolvedSettings())
                                )
                            );
                            planRunner.columnMetadata(columnMetadata.get());
                            executeOptimizedPlan(
                                request,
                                executionInfo,
                                planRunner,
                                p,
                                executionConfiguration,
                                foldContext,
                                new Holder<ApproximationDriver>(),
                                physicalPlanOptimizer,
                                planTimeProfile,
                                l
                            );
                        })
                        .<Versioned<Result>>andThen((l, r) -> {
                            Boolean approximationApplied;
                            if (ApproximationSettings.isOn(
                                QuerySettings.APPROXIMATION.get(finalConfiguration.resolvedSettings())
                            ) == false) {
                                approximationApplied = null;
                            } else {
                                boolean approximationAppliedCoordinator = physicalPlanOptimizer.approximationApplied();
                                boolean approximationAppliedDataNode = r.completionInfo() != null
                                    && r.completionInfo().approximationApplied();
                                approximationApplied = approximationAppliedCoordinator || approximationAppliedDataNode;
                            }
                            Versioned<Result> withAdditionalData = attachAdditionalData(
                                r,
                                columnMetadata.get(),
                                approximationApplied,
                                minimumVersion
                            );
                            // The completion info is the query total, rolled up on every node whether or not profiles are kept.
                            executionInfo.queryProfile().bytesScanned(withAdditionalData.inner().completionInfo().externalBytesRead());
                            l.onResponse(withAdditionalData);
                        })
                        .addListener(listener);
                }

                @Override
                public void onFailure(Exception e) {
                    if (EsqlCCSUtils.returnSuccessWithEmptyResult(executionInfo, e)) {
                        EsqlCCSUtils.updateExecutionInfoToReturnEmptyResult(executionInfo, e);
                        executionInfo.queryProfile().planningCpuNanos(planningCpu.finish());
                        listener.onResponse(
                            new Versioned<>(
                                new Result(
                                    Analyzer.NO_FIELDS,
                                    List.of(),
                                    Map.of(),
                                    configuration,
                                    DriverCompletionInfo.EMPTY,
                                    executionInfo,
                                    null
                                ),
                                TransportVersion.current()
                            )
                        );
                    } else {
                        listener.onFailure(e);
                    }
                }
            }
        );
    }

    /**
     * Execute an analyzed plan. Most code should prefer calling {@link #execute} but
     * this is public for testing.
     */
    private void executeOptimizedPlan(
        EsqlQueryRequest request,
        EsqlExecutionInfo executionInfo,
        PlanRunner planRunner,
        LogicalPlan optimizedPlan,
        Configuration configuration,
        FoldContext foldContext,
        Holder<ApproximationDriver> approximation,
        PhysicalPlanOptimizer physicalPlanOptimizer,
        PlanTimeProfile planTimeProfile,
        ActionListener<Result> listener
    ) {
        assert ThreadPool.assertCurrentThreadPool(
            ThreadPool.Names.SEARCH,
            ThreadPool.Names.SEARCH_COORDINATION,
            ThreadPool.Names.SYSTEM_READ,
            // Downstream of the analyzed-plan callback, which may complete on the external blob-store pool after
            // external source resolution.
            EsqlPlugin.externalBlobStorePool()
        );

        EsqlCCSUtils.updateExecutionInfoAtEndOfPlanning(executionInfo);
        assert planningCpu.isMeteringCurrentThread() : "planning reached its end on a thread without an open planning CPU measurement";
        executionInfo.queryProfile().planningCpuNanos(planningCpu.finish());

        // In explain mode, wrap the listener to transform results into EXPLAIN table format.
        // We use the same execution path as normal queries to ensure accuracy.
        listener = explainContext != null
            ? createExplainListener(listener, optimizedPlan, planTimeProfile, configuration, planRunner)
            : listener;

        PlanRunner executionRunner = explainContext != null
            ? (role, plan, cfg, foldCtx, profile, maxResultSize, l) -> planRunner.run(
                PlanRunner.Role.INTERMEDIATE,
                plan,
                cfg,
                foldCtx,
                profile,
                maxResultSize,
                l
            )
            : planRunner;

        // Always use the same execution path - executeSubPlans handles both simple queries and those with subplans
        executeSubPlans(
            optimizedPlan,
            configuration,
            foldContext,
            approximation,
            executionRunner,
            executionInfo,
            request,
            physicalPlanOptimizer,
            planTimeProfile,
            listener
        );
    }

    /**
     * Resolves the cluster UUID once at session construction. Tolerates the test-fixture case where
     * a mocked {@code ClusterService} returns a null {@code ClusterState} — falls back to empty
     * string. The UUID feeds the HMAC key used by the anonymizer; an empty key still produces a
     * deterministic HMAC, only the token namespace is shared across affected sessions (test only).
     */
    private static String resolveClusterUuid(ClusterService clusterService) {
        try {
            var state = clusterService.state();
            return state != null ? state.metadata().clusterUUID() : "";
        } catch (Exception e) {
            return "";
        }
    }

    private ActionListener<Versioned<Result>> wrapForAnonymizedFailureLog(ActionListener<Versioned<Result>> delegate) {
        return delegate.delegateResponse((next, err) -> {
            // Only log on internal server errors. User-facing failures (verification errors, parse
            // errors, type mismatches) return a 4xx with a useful message and don't need the plan.
            if (ExceptionsHelper.status(err) == RestStatus.INTERNAL_SERVER_ERROR) {
                logAnonymizedPlans(planSnapshot, err);
            }
            next.onFailure(err);
        });
    }

    private Map<NameId, Map<String, Object>> createColumnMetadata(
        LogicalPlan optimizedPlan,
        FoldContext foldContext,
        boolean columnMetadataEnabled
    ) {
        // TODO we need to enforce NameId do not change during optimization.
        // Otherwise metadata might not be found when redering result.
        Map<NameId, Map<String, Object>> bucketMetadata = Map.of();
        if (columnMetadataEnabled) {
            bucketMetadata = BucketColumnMetadata.createColumnMetadata(optimizedPlan, foldContext);
            bucketMetadata = Maps.merge(bucketMetadata, fieldColumnMetadata(optimizedPlan), (a, b) -> Maps.merge(a, b, (m1, m2) -> {
                throw new IllegalStateException("Should not produce metadata with the same key");
            }));
        }
        return Maps.merge(
            bucketMetadata,
            ApproximationPlan.createColumnMetadata(optimizedPlan.output()),
            (a, b) -> Maps.merge(a, b, (m1, m2) -> {
                throw new IllegalStateException("Should not produce metadata with the same key");
            })
        );
    }

    /**
     * The {@code _meta} entries that {@code DESCRIBE} reports as columns, under the same names, for every output column.
     */
    private Map<NameId, Map<String, Object>> fieldColumnMetadata(LogicalPlan optimizedPlan) {
        Map<NameId, Map<String, Object>> metadata = new HashMap<>();
        List<Attribute> output = optimizedPlan.output();
        boolean samePositions = output.size() == analyzedOutput.size();
        for (int i = 0; samePositions && i < output.size(); i++) {
            samePositions = output.get(i).name().equals(analyzedOutput.get(i).name());
        }
        for (int i = 0; i < output.size(); i++) {
            Attribute attribute = output.get(i);
            NameId analyzedId = samePositions ? analyzedOutput.get(i).id() : attribute.id();
            ColumnDescription description = columnDescriptions.get(analyzedId);
            if (description != null) {
                metadata.put(attribute.id(), description.toColumnMetadata());
            }
        }
        return metadata;
    }

    private Versioned<Result> attachAdditionalData(
        Result result,
        Map<NameId, Map<String, Object>> columnMetadata,
        Boolean approximationApplied,
        TransportVersion minimumVersion
    ) {
        DriverCompletionInfo completionInfo = result.completionInfo();
        if (completionInfo == null) {
            completionInfo = DriverCompletionInfo.EMPTY;
        }
        completionInfo = completionInfo.withAdditionalWarnings(externalSourceWarnings);
        return new Versioned<>(
            new Result(
                result.schema(),
                result.pages(),
                columnMetadata,
                result.configuration(),
                completionInfo,
                result.executionInfo(),
                approximationApplied
            ),
            minimumVersion
        );
    }

    /**
     * Records a coordinator-level subplan (INLINE STATS, IN subquery, subquery join, approximation)
     * for EXPLAIN output. Call once per subplan, before {@code runner.run()}, in explain mode only.
     * Both {@link #executeSubPlan} (first call on SEARCH thread; subsequent calls in runner
     * callbacks) must go through this method — adding a new subplan execution path without calling
     * it silently drops rows from EXPLAIN output.
     */
    private void recordExplainSubPlan(LogicalPlan subPlan, PhysicalPlan physicalSubPlan) {
        explainContext.subPlans.add(
            new ExplainSubPlan(
                subPlan.toString(Node.NodeStringFormat.LIMITED, NodeStringMapper.IDENTITY),
                physicalSubPlan.toString(Node.NodeStringFormat.LIMITED, NodeStringMapper.IDENTITY),
                PlanJsonLog.toJsonOrNull(subPlan),
                PlanJsonLog.toJsonOrNull(physicalSubPlan)
            )
        );
    }

    /**
     * Records the final coordinator physical plan for EXPLAIN output. Call once per query, at the
     * point the main plan is about to run (after all subplans have resolved their StubRelations).
     * Two call sites must stay in sync:
     * <ol>
     *   <li>{@link #executeSubPlans} else-branch — simple single-phase plans</li>
     *   <li>{@link #executeSubPlan} when {@code newSubPlan == null} — multi-phase plans</li>
     * </ol>
     * Adding a new execution path without calling this silently drops the optimizedPhysicalPlan
     * row from EXPLAIN output (caught by the assertion in {@link #createExplainListener}).
     */
    private void recordExplainCoordinatorPlan(PhysicalPlan physicalPlan) {
        explainContext.coordinatorPhysicalPlanString = physicalPlan.toString(Node.NodeStringFormat.LIMITED, NodeStringMapper.IDENTITY);
        explainContext.coordinatorPhysicalPlanJson = PlanJsonLog.toJsonOrNull(physicalPlan);
    }

    /**
     * Creates a listener that intercepts execution results and transforms them into EXPLAIN output.
     * This ensures EXPLAIN shows exactly the same plans that would be executed.
     */
    private ActionListener<Result> createExplainListener(
        ActionListener<Result> delegate,
        LogicalPlan optimizedPlan,
        PlanTimeProfile planTimeProfile,
        Configuration configuration,
        PlanRunner planRunner
    ) {
        // optimizedPlan may be mutated by later phases (plan substitution), so capture its string
        // now. explainContext fields written during execution (coordinatorPhysicalPlanString,
        // subPlans) are read via this inside the callback, which fires only after all writes
        // complete (sequential callback chain).
        String optimizedLogicalPlanString = optimizedPlan.toString(Node.NodeStringFormat.LIMITED, NodeStringMapper.IDENTITY);
        String optimizedLogicalPlanJson = PlanJsonLog.toJsonOrNull(optimizedPlan);

        return delegate.delegateFailureAndWrap((next, result) -> {
            List<List<Object>> values = new ArrayList<>();

            // Add coordinator plans (captured before/during execution)
            values.add(localExplainRow("coordinator", "parsedPlan", explainContext.parsedPlanString, explainContext.parsedPlanJson));
            values.add(localExplainRow("coordinator", "optimizedLogicalPlan", optimizedLogicalPlanString, optimizedLogicalPlanJson));
            // All success paths call recordExplainCoordinatorPlan before this callback fires.
            // The assert catches any new path that forgets to do so (fails loudly in tests).
            assert explainContext.coordinatorPhysicalPlanString != null
                : "EXPLAIN: coordinatorPhysicalPlanString must be set by recordExplainCoordinatorPlan on all success paths";
            if (explainContext.coordinatorPhysicalPlanString != null) {
                values.add(
                    localExplainRow(
                        "coordinator",
                        "optimizedPhysicalPlan",
                        explainContext.coordinatorPhysicalPlanString,
                        explainContext.coordinatorPhysicalPlanJson
                    )
                );
            } else {
                LOGGER.warn("EXPLAIN: coordinatorPhysicalPlanString not set; optimizedPhysicalPlan row omitted");
            }

            // Add the coordinator-level plans of the subplans that were actually executed (recorded
            // by executeSubPlan as execution progresses)
            int subPlanIndex = 0;
            for (ExplainSubPlan subPlan : explainContext.subPlans) {
                values.add(localExplainRow("subplan-" + subPlanIndex, "logicalPlan", subPlan.logicalPlan(), subPlan.logicalPlanJson()));
                values.add(localExplainRow("subplan-" + subPlanIndex, "physicalPlan", subPlan.physicalPlan(), subPlan.physicalPlanJson()));
                subPlanIndex++;
            }

            // Extract plans from profile data (captured during execution)
            // This includes: data node plans, node_reduce plans, and final coordinator plans
            if (result.completionInfo() != null && result.completionInfo().planProfiles() != null) {
                for (var planProfile : result.completionInfo().planProfiles()) {
                    String cluster = planProfile.clusterName() != null ? planProfile.clusterName() : "";
                    // nodeName is non-null in practice (PlanProfile.readString never produces null),
                    // but fall back to "" rather than localNodeName to avoid mislabelling a remote
                    // node as the local coordinator on any future BWC path.
                    String node = planProfile.nodeName() != null ? planProfile.nodeName() : "";
                    String planTree = planProfile.planTree() != null ? planProfile.planTree() : "";
                    String logicalPlanTree = planProfile.logicalPlanTree() != null ? planProfile.logicalPlanTree() : "";
                    String description = planProfile.description();

                    String planJson = planProfile.planJson();
                    String logicalPlanJson = planProfile.logicalPlanJson();
                    if (ComputeService.DATA_DESCRIPTION.equals(description)) {
                        if (logicalPlanTree.isEmpty() == false) {
                            values.add(explainRow(cluster, node, "data", "optimizedLocalLogicalPlan", logicalPlanTree, logicalPlanJson));
                        }
                        values.add(explainRow(cluster, node, "data", "localPhysicalPlan", planTree, planJson));
                    } else if (ComputeService.REDUCE_DESCRIPTION.equals(description)) {
                        values.add(explainRow(cluster, node, "node_reduce", "physicalPlan", planTree, planJson));
                    } else if (description != null && description.endsWith("final")) {
                        values.add(explainRow(cluster, node, "final", "physicalPlan", planTree, planJson));
                    }
                }
            }

            // Release pages from the intermediate result
            for (var page : result.pages()) {
                page.releaseBlocks();
            }

            // Build and return the EXPLAIN table
            finishExplain(values, configuration, configuration.newFoldContext(), planTimeProfile, planRunner, next);
        });
    }

    private void finishExplain(
        List<List<Object>> values,
        Configuration configuration,
        FoldContext foldContext,
        PlanTimeProfile planTimeProfile,
        PlanRunner planRunner,
        ActionListener<Result> listener
    ) {
        var blocks = BlockUtils.fromList(PlannerUtils.NON_BREAKING_BLOCK_FACTORY, values);
        PhysicalPlan resultPlan = new LocalSourceExec(Source.EMPTY, Explain.OUTPUT_ATTRIBUTES, LocalSupplier.of(new Page(blocks)));
        planRunner.run(PlanRunner.Role.OUTPUT, resultPlan, configuration, foldContext, planTimeProfile, null, listener);
    }

    private void executeSubPlans(
        LogicalPlan optimizedPlan,
        Configuration configuration,
        FoldContext foldContext,
        Holder<ApproximationDriver> approximation,
        PlanRunner runner,
        EsqlExecutionInfo executionInfo,
        EsqlQueryRequest request,
        PhysicalPlanOptimizer physicalPlanOptimizer,
        PlanTimeProfile planTimeProfile,
        ActionListener<Result> listener
    ) {
        var subPlansResults = Collections.newSetFromMap(new IdentityHashMap<LocalRelation, Boolean>());
        var subPlan = firstSubPlan(optimizedPlan, configuration, approximation, subPlansResults);

        // TODO: merge into one method
        if (subPlan != null) {
            // code-path to execute subplans. The pinned-read accumulator gathers union_by_name widened reads across
            // every executed plan (each subplan and the final main plan) so the single reconcile at the end strips
            // their polluting stat deltas regardless of which plan read a file pinned. Each plan's pins are collected
            // only after that plan's run succeeds, so the first discovery does not hold per-file PinnedColumns.
            DriverCompletionInfo.Accumulator completionInfoAccumulator = new DriverCompletionInfo.Accumulator();
            executeSubPlan(
                completionInfoAccumulator,
                new HashMap<>(),
                0,
                subPlan,
                configuration,
                foldContext,
                approximation,
                executionInfo,
                runner,
                request,
                subPlansResults,
                physicalPlanOptimizer,
                planTimeProfile,
                // Ensure we don't have subplan flag stuck in there on failure
                ActionListener.runAfter(listener.delegateResponse((l, e) -> {
                    // The sub-plans that completed before the failure did work that only the accumulator holds, and that the failed
                    // query would lose: a failure carries no completion info. The compute that failed reports its own.
                    executionInfo.addFailedWork(completionInfoAccumulator.finish());
                    l.onFailure(e);
                }), executionInfo::finishSubPlans)
            );
        } else {
            PhysicalPlan physicalPlan = logicalPlanToPhysicalPlan(optimizedPlan, null, request, physicalPlanOptimizer, planTimeProfile);
            if (explainContext != null) {
                recordExplainCoordinatorPlan(physicalPlan);
            }
            // execute main plan. Collect pinned reads only after execution so planning-time heap is
            // not held for every file through discovery. Reconcile data-node-captured source stats
            // into ExternalSourceCacheService before delivering Result.
            runner.run(
                PlanRunner.Role.OUTPUT,
                physicalPlan,
                configuration,
                foldContext,
                planTimeProfile,
                null,
                listener.delegateFailureAndWrap((next, result) -> {
                    Map<String, PinnedColumns> pinnedReads = new HashMap<>();
                    collectPinnedReads(optimizedPlan, pinnedReads);
                    reconcileCapturedSourceStats(result.completionInfo(), pinnedReads);
                    next.onResponse(result);
                })
            );
        }
    }

    /**
     * A file's columns read at a type its harvest does not describe (a {@code union_by_name} widening
     * pin or a {@code first_file_wins} anchor pin), plus whether that read's error policy drops whole
     * rows. See {@link SourceStatisticsSerializer#removeColumnStatFamilies} and
     * {@link ExternalSourceResolver#pinnedColumnsOf}.
     */
    record PinnedColumns(Set<String> columns, boolean dropRowCount) {
        PinnedColumns mergedWith(PinnedColumns other) {
            Set<String> union = new HashSet<>(columns);
            union.addAll(other.columns);
            return new PinnedColumns(union, dropRowCount || other.dropRowCount);
        }
    }

    /**
     * Collects pinned reads in {@code plan} ({@code union_by_name} widening and {@code first_file_wins}
     * anchor pins), keyed by the file path the data-node capture uses. Those harvests must not commit
     * into the read-schema-blind shared cache.
     */
    private void collectPinnedReads(LogicalPlan plan, Map<String, PinnedColumns> into) {
        plan.forEachDown(ExternalRelation.class, relation -> {
            var schemaMap = relation.schemaMap();
            if (schemaMap.isEmpty()) {
                return;
            }
            boolean dropRowCount = externalSourceResolver.resolvesToSkipRow(relation.sourceType(), relation.metadata().config());
            collectPinnedReads(relation, dropRowCount, into);
        });
    }

    /**
     * Records every external relation of the analyzed {@code plan} on {@code telemetry} by its storage type and format, so the
     * query's labels cover all the sources it reads. The storage type comes from each relation's location; its format is the
     * relation's source type.
     */
    static void recordExternalRelations(LogicalPlan plan, PlanTelemetry telemetry) {
        plan.forEachDown(
            ExternalRelation.class,
            relation -> telemetry.externalRelation(
                ExternalSourceMetrics.storageTypeOf(relation.sourcePath()),
                ExternalSourceMetrics.canonicalFormat(relation.sourceType())
            )
        );
    }

    /**
     * Records the names of the datasets a query resolved, and of their data sources, for the query log. Called once the datasets are
     * resolved, and so before analysis, so that a query that fails later in planning still has them.
     */
    static void recordDatasetNames(LogicalPlan plan, ProjectMetadata projectMetadata, EsqlExecutionInfo executionInfo) {
        plan.forEachDown(UnresolvedExternalRelation.class, relation -> {
            String name = relation.datasetName();
            // null for a relation that was not resolved from a dataset
            if (name != null) {
                recordDatasetName(name, projectMetadata, executionInfo);
            }
        });
    }

    private static void recordDatasetName(String name, ProjectMetadata projectMetadata, EsqlExecutionInfo executionInfo) {
        executionInfo.addDataset(name, DatasetMetadata.get(projectMetadata).get(name).dataSource().getName());
    }

    static void collectPinnedReads(ExternalRelation relation, boolean dropRowCount, Map<String, PinnedColumns> into) {
        boolean anchorPinnedFirstFileWins = ExternalSourceResolver.isAnchorPinnedFirstFileWins(
            relation.sourcePath(),
            relation.metadata().config(),
            relation.declaredReadSpec()
        );
        for (var entry : relation.schemaMap().entrySet()) {
            Set<String> pinned = ExternalSourceResolver.pinnedColumnsOf(
                entry.getValue(),
                anchorPinnedFirstFileWins,
                relation.declaredReadSpec()
            );
            if (pinned.isEmpty()) {
                continue;
            }
            into.merge(entry.getKey().toString(), new PinnedColumns(pinned, dropRowCount), PinnedColumns::mergedWith);
        }
    }

    /**
     * Pushes data-node-captured per-file source stats (carried by {@link DriverCompletionInfo#capturedSourceMetadata})
     * into the coordinator's {@code ExternalSourceCacheService}, so the next query's planning-time
     * lookup finds the {@code _stats.*} keys embedded in the matching {@code SchemaCacheEntry}'s
     * {@code safeMetadata} — same shape Parquet's footer-derived stats already use.
     * <p>
     * For any file read at a {@code union_by_name} pinned (widened) type, first strips that read's pinned-column stat
     * families off its contributions ({@link SourceStatisticsSerializer#removeColumnStatFamilies}): the per-file cache
     * identity is read-schema-blind, so a solo narrow read and the pinned wider read share one entry, and committing the
     * wider read's {@code value_count}/extrema would pollute the value the narrow read serves. This is the commit-side
     * sibling of the serve-side {@code overlayPinnedColumnsOnStats}.
     */
    private void reconcileCapturedSourceStats(DriverCompletionInfo info, Map<String, PinnedColumns> pinnedReads) {
        if (info == null) {
            return;
        }
        Map<String, List<Map<String, Object>>> captured = info.capturedSourceMetadata();
        if (captured == null || captured.isEmpty()) {
            return;
        }
        ExternalSourceCacheService cache = externalSourceResolver.cacheService();
        if (cache == null) {
            return;
        }
        cache.reconcileSourceStatsFromContributions(stripPinnedContributions(captured, pinnedReads));
    }

    /**
     * Returns {@code captured} with each pinned file's per-contribution pinned-column stat families removed. Files not
     * read at a pinned type pass through untouched; when nothing is pinned the input map is returned unchanged.
     */
    static Map<String, List<Map<String, Object>>> stripPinnedContributions(
        Map<String, List<Map<String, Object>>> captured,
        Map<String, PinnedColumns> pinnedReads
    ) {
        if (pinnedReads.isEmpty()) {
            return captured;
        }
        Map<String, List<Map<String, Object>>> out = new HashMap<>(captured.size());
        for (Map.Entry<String, List<Map<String, Object>>> entry : captured.entrySet()) {
            PinnedColumns pinned = pinnedReads.get(entry.getKey());
            if (pinned == null) {
                out.put(entry.getKey(), entry.getValue());
                continue;
            }
            List<Map<String, Object>> stripped = new ArrayList<>(entry.getValue().size());
            for (Map<String, Object> contribution : entry.getValue()) {
                stripped.add(SourceStatisticsSerializer.removeColumnStatFamilies(contribution, pinned.columns(), pinned.dropRowCount()));
            }
            out.put(entry.getKey(), stripped);
        }
        return out;
    }

    private void logAnonymizedPlans(PlanSnapshot snap, Exception err) {
        if (LOGGER.isErrorEnabled() == false) {
            return;
        }
        // If parse never completed, there's nothing useful to anonymize. The exception message
        // already carries the parse-error position.
        if (snap.parsed() == null) {
            return;
        }
        try {
            var anonymized = PlanAnonymizer.forSubmission(clusterUuid)
                .anonymize(snap.parsed(), snap.analyzed(), snap.optimized(), snap.physical(), snap.settings());
            LOGGER.error(
                """
                    ES|QL query failed in session [{}]
                    failure:
                    {}
                    settings:
                    {}
                    parsed:
                    {}
                    analyzed:
                    {}
                    optimized:
                    {}
                    physical:
                    {}
                    schema:
                    {}""".stripIndent(),
                sessionId,
                err.getMessage(),
                anonymized.settings(),
                anonymized.parsed(),
                anonymized.analyzed(),
                anonymized.optimized(),
                anonymized.physical(),
                anonymized.schema(),
                err
            );
        } catch (Exception e) {
            LOGGER.warn("Plan anonymization failed for session [{}]", sessionId, e);
        }
    }

    /**
     * Returns a subplan if one has to be executed, or null otherwise.
     * @param subPlan     first subplan that needs to be executed
     * @param newMainPlan callback to build the new main plan based on the subplan results
     * @param cleanup     callback to release any resources hold by the subplan results
     * @param maxResultSize limit enforced while the subplan runs, or {@code null} if its result does not become a local relation
     */
    private record SubPlanAndCallback(
        LogicalPlan subPlan,
        java.util.function.Function<Result, LogicalPlan> newMainPlan,
        Runnable cleanup,
        boolean isSubqueryJoinSubPlan,
        boolean isApproximationCalibration,
        String kind,
        Source origin,
        @Nullable ByteSizeValue maxResultSize
    ) {};

    /**
     * Names the kind of subplan a join needs, for the phase lines of {@link PlanJsonLog}.
     * The subquery join subclass tells whether it came from {@code IN}, {@code NOT IN}, or an {@code IN} under {@code OR}.
     */
    private static String subPlanKind(LogicalPlan join) {
        return switch (join) {
            case SemiJoin ignored -> "semi_join";
            case AntiJoin ignored -> "anti_join";
            case MarkJoin ignored -> "mark_join";
            case HashJoin ignored -> "hash_join";
            case InlineJoin ignored -> "inline_join";
            default -> throw new IllegalStateException("unexpected subplan join [" + join.nodeName() + "]");
        };
    }

    private SubPlanAndCallback firstSubPlan(
        LogicalPlan mainPlan,
        Configuration configuration,
        Holder<ApproximationDriver> approximation,
        Set<LocalRelation> subPlansResults
    ) {
        SubPlanAndCallback subPlanAndCallback = null;

        // Find the first (bottom-up) SemiJoin/HashJoin/InlineJoin that needs subplan execution.
        // Processing bottom-up ensures inner subplans (e.g. INLINE STATS inside IN subquery)
        // are resolved before outer ones that depend on them.
        LogicalPlan firstJoin = findFirstSubPlanJoin(mainPlan, subPlansResults);

        if (firstJoin instanceof AbstractInSubqueryJoin) {
            AbstractInSubqueryJoin.LogicalPlanTuple semiJoinTuple = AbstractInSubqueryJoin.firstSubPlan(mainPlan, subPlansResults);
            if (semiJoinTuple != null) {
                AtomicReference<Page> localRelationPage = new AtomicReference<>();
                subPlanAndCallback = new SubPlanAndCallback(semiJoinTuple.subPlan(), result -> {
                    LocalRelation resultWrapper = resultToPlan(semiJoinTuple.subPlan().source(), result);
                    // AbstractInSubqueryJoin.inlineData may release this page eagerly (filter / empty paths) or swap
                    // it for a smaller, breaker-tracked dedup page (hash-join path) so the cleanup
                    // below releases the right one at end of main plan execution.
                    localRelationPage.set(resultWrapper.supplier().get());
                    subPlansResults.add(resultWrapper);
                    return AbstractInSubqueryJoin.newMainPlan(
                        mainPlan,
                        semiJoinTuple,
                        resultWrapper,
                        resolveInSubqueryHashJoinThreshold(configuration),
                        this::maxIndexedInSubqueryValues,
                        blockFactory,
                        localRelationPage
                    );
                },
                    () -> releaseLocalRelationBlocks(localRelationPage),
                    true,
                    false,
                    subPlanKind(firstJoin),
                    firstJoin.source(),
                    plannerSettings.intermediateLocalRelationMaxSize()
                );
            }
        } else if (firstJoin instanceof HashJoin hashJoin) {
            HashJoin.LogicalPlanTuple subPlans = HashJoin.firstSubPlan(mainPlan, subPlansResults);
            if (subPlans != null) {
                AtomicReference<Page> localRelationPage = new AtomicReference<>();
                subPlanAndCallback = new SubPlanAndCallback(subPlans.subPlan(), result -> {
                    // A join that may run on the data nodes sends its build side's data along with it.
                    LocalRelation resultWrapper = hashJoin.executesOn() == ExecutesOn.ExecuteLocation.COORDINATOR
                        ? resultToPlan(subPlans.subPlan().source(), result)
                        : resultToPlan(subPlans.subPlan().source(), result, sendableBlockFactory(blockFactory), true);
                    localRelationPage.set(resultWrapper.supplier().get());
                    subPlansResults.add(resultWrapper);
                    return HashJoin.newMainPlan(mainPlan, subPlans, resultWrapper);
                },
                    () -> releaseLocalRelationBlocks(localRelationPage),
                    true,
                    false,
                    subPlanKind(firstJoin),
                    firstJoin.source(),
                    plannerSettings.intermediateLocalRelationMaxSize()
                );
            }
        } else if (firstJoin instanceof InlineJoin) {
            InlineJoin.LogicalPlanTuple subPlans = InlineJoin.firstSubPlan(mainPlan, subPlansResults);
            if (subPlans != null) {
                AtomicReference<Page> localRelationPage = new AtomicReference<>();
                subPlanAndCallback = new SubPlanAndCallback(subPlans.stubReplacedSubPlan(), result -> {
                    LocalRelation resultWrapper = resultToPlan(subPlans.stubReplacedSubPlan().source(), result);
                    localRelationPage.set(resultWrapper.supplier().get());
                    subPlansResults.add(resultWrapper);
                    return InlineJoin.newMainPlan(mainPlan, subPlans, resultWrapper);
                },
                    () -> releaseLocalRelationBlocks(localRelationPage),
                    false,
                    false,
                    subPlanKind(firstJoin),
                    firstJoin.source(),
                    plannerSettings.intermediateLocalRelationMaxSize()
                );
            }
        }

        LogicalPlan plan = subPlanAndCallback != null ? subPlanAndCallback.subPlan() : mainPlan;
        if (ApproximationPlan.is(plan)) {
            if (approximation.get() == null) {
                approximation.set(ApproximationDriver.create(plan, QuerySettings.APPROXIMATION.get(configuration.resolvedSettings())));
            }
            LogicalPlan subPlan = approximation.get().firstSubPlan();
            if (subPlan != null) {
                subPlanAndCallback = new SubPlanAndCallback(
                    subPlan,
                    result -> approximation.get().newMainPlan(mainPlan, result),
                    () -> {},
                    false,
                    true,
                    "approximation",
                    subPlan.source(),
                    null
                );
            }
        }

        return subPlanAndCallback;
    }

    /**
     * Finds the first (bottom-up) SemiJoin, HashJoin or InlineJoin in the plan that has an unresolved subplan.
     * Returns the join node itself, or null if none found.
     */
    private static LogicalPlan findFirstSubPlanJoin(LogicalPlan plan, Set<LocalRelation> subPlansResults) {
        Holder<LogicalPlan> result = new Holder<>();
        // Evaluate the right hand side of a SemiJoin/HashJoin/InlineJoin, unless it is a LocalRelation and registered in subPlansResults
        // already
        plan.forEachUp(p -> {
            if (result.get() != null) {
                return;
            }
            // Whether checking the subquery join, HashJoin or InlineJoin first does not matter, the plan is processed bottom up, looking
            // for
            // joins whose right child haven't been evaluated yet
            if (p instanceof AbstractInSubqueryJoin sj) {
                if (sj.right() instanceof LocalRelation lr && subPlansResults.contains(lr)) {
                    return; // already processed
                }
                result.set(sj);
            } else if (p instanceof HashJoin ej) {
                if (ej.right() instanceof LocalRelation lr && subPlansResults.contains(lr)) {
                    return; // already processed
                }
                result.set(ej);
            } else if (p instanceof InlineJoin ij) {
                if (ij.right().anyMatch(r -> r instanceof StubRelation)) {
                    result.set(ij);
                } else if (ij.right() instanceof LocalRelation lr && (subPlansResults.isEmpty() || subPlansResults.contains(lr) == false)) {
                    result.set(ij);
                } else if (ij.right() instanceof LocalRelation == false && ij.right().anyMatch(r -> r instanceof LocalRelation)) {
                    result.set(ij);
                }
            }
        });
        return result.get();
    }

    private void executeSubPlan(
        DriverCompletionInfo.Accumulator completionInfoAccumulator,
        Map<String, PinnedColumns> pinnedReads,
        int subPlanIndex,
        SubPlanAndCallback subPlan,
        Configuration configuration,
        FoldContext foldContext,
        Holder<ApproximationDriver> approximation,
        EsqlExecutionInfo executionInfo,
        PlanRunner runner,
        EsqlQueryRequest request,
        Set<LocalRelation> subPlansResults,
        PhysicalPlanOptimizer physicalPlanOptimizer,
        PlanTimeProfile planTimeProfile,
        ActionListener<Result> listener
    ) {
        LOGGER.debug("Executing subplan:\n{}", subPlan.subPlan);
        // Same numbering as the subplan rows of EXPLAIN, so log and EXPLAIN phases can be matched up
        String phase = "subplan-" + subPlanIndex;
        PlanJsonLog.phase(phase, subPlan.kind(), subPlan.origin());
        PlanJsonLog.debug(PlanJsonLog.Stage.LOGICAL, phase, subPlan.subPlan);
        // Create a physical plan out of the logical sub-plan
        var physicalSubPlan = logicalPlanToPhysicalPlan(subPlan.subPlan, phase, request, physicalPlanOptimizer, planTimeProfile);
        // An IN subquery may not have a pipeline breaker inside it, and mapper does not receive the SemiJoin node because only the right
        // hand side plans are sent to mapper. Ensure there is an ExchangeExec on top of it, so that the intermediate results can be sent
        // back to the coordinator
        if (subPlan.isSubqueryJoinSubPlan()) {
            physicalSubPlan = Mapper.ensureExchangeForSubPlan(physicalSubPlan);
        }

        if (explainContext != null) {
            recordExplainSubPlan(subPlan.subPlan, physicalSubPlan);
        }

        executionInfo.startSubPlans(subPlan.isSubqueryJoinSubPlan());

        runner.run(
            PlanRunner.Role.INTERMEDIATE,
            physicalSubPlan,
            configuration,
            foldContext,
            planTimeProfile,
            subPlan.maxResultSize(),
            listener.delegateFailureAndWrap((next, result) -> {
                // Approximation subplans (to get the sample probability) may approximate internally to estimate
                // the result count. This does not affect whether the final result is approximate or not.
                DriverCompletionInfo subPlanCompletionInfo = subPlan.isApproximationCalibration()
                    ? result.completionInfo().withoutApproximationApplied()
                    : result.completionInfo();
                // Label the drivers and plans with the phase, because the query ran in several and PROFILE would otherwise list them
                // together, told apart only by their order.
                completionInfoAccumulator.accumulate(subPlanCompletionInfo.withPhase(phase, subPlan.kind()));
                try {
                    var releasingNext = ActionListener.runAfter(next, subPlan.cleanup);
                    LogicalPlan newMainPlan = subPlan.newMainPlan.apply(result);
                    LOGGER.debug("New main plan after subplan execution:\n{}", newMainPlan);

                    // Pins for this subplan are only consumed at the final reconcile. Collect after
                    // execution so they are not live through this subplan's discovery.
                    collectPinnedReads(subPlan.subPlan, pinnedReads);

                    // look for the next inlinejoin plan
                    var newSubPlan = firstSubPlan(newMainPlan, configuration, approximation, subPlansResults);
                    LOGGER.debug("Next subplan: {}", newSubPlan != null ? newSubPlan.subPlan() : "null");

                    if (newSubPlan == null) {
                        executionInfo.finishSubPlans();
                        PlanJsonLog.phase(MAIN_PHASE, "main", null);
                        PlanJsonLog.debug(PlanJsonLog.Stage.LOGICAL, MAIN_PHASE, newMainPlan);
                        var newPhysicalPlan = logicalPlanToPhysicalPlan(
                            newMainPlan,
                            MAIN_PHASE,
                            request,
                            physicalPlanOptimizer,
                            planTimeProfile
                        );
                        if (explainContext != null) {
                            // Capture the post-substitution physical plan — the one that actually runs. For
                            // InlineJoin and similar the plan is only meaningful after all subplans have resolved
                            // StubRelations into real LocalRelation data, so this is the earliest correct point.
                            recordExplainCoordinatorPlan(newPhysicalPlan);
                        }
                        runner.run(
                            PlanRunner.Role.OUTPUT,
                            newPhysicalPlan,
                            configuration,
                            foldContext,
                            planTimeProfile,
                            null,
                            releasingNext.delegateFailureAndWrap((finalListener, finalResult) -> {
                                completionInfoAccumulator.accumulate(finalResult.completionInfo().withPhase(MAIN_PHASE, "main"));
                                DriverCompletionInfo merged = completionInfoAccumulator.finish();
                                collectPinnedReads(newMainPlan, pinnedReads);
                                reconcileCapturedSourceStats(merged, pinnedReads);
                                EsqlCCSUtils.finalizeSubPlanOnlyRemoteClusters(executionInfo);
                                finalListener.onResponse(
                                    new Result(finalResult.schema(), finalResult.pages(), null, configuration, merged, executionInfo, null)
                                );
                            })
                        );
                    } else {
                        executeSubPlan(
                            completionInfoAccumulator,
                            pinnedReads,
                            subPlanIndex + 1,
                            newSubPlan,
                            configuration,
                            foldContext,
                            approximation,
                            executionInfo,
                            runner,
                            request,
                            subPlansResults,
                            physicalPlanOptimizer,
                            planTimeProfile,
                            releasingNext
                        );
                    }
                } catch (Exception e) {
                    // safely release the blocks in case an exception occurs either before, but also after the "final" runner.run() forks
                    // off
                    // the current thread, but with the blocks still referenced
                    subPlan.cleanup.run();
                    throw e;
                } finally {
                    Releasables.closeExpectNoException(Releasables.wrap(Iterators.map(result.pages().iterator(), p -> p::releaseBlocks)));
                }
            })
        );
    }

    private LocalRelation resultToPlan(Source planSource, Result result) {
        return resultToPlan(planSource, result, blockFactory, false);
    }

    /**
     * Turns a sub-plan's result into a {@link LocalRelation}, building its blocks with {@code factory}. The result pages are always
     * checked against {@link PlannerSettings#INTERMEDIATE_LOCAL_RELATION_MAX_SIZE}. With {@code checkCopiedSize} the copied blocks are
     * checked too: copying expands ordinal and constant blocks, and a relation sent to every data node must stay within the limit.
     */
    private LocalRelation resultToPlan(Source planSource, Result result, BlockFactory factory, boolean checkCopiedSize) {
        List<Attribute> schema = result.schema();
        ByteSizeValue maxSize = plannerSettings.intermediateLocalRelationMaxSize();
        LongFunction<String> tooLarge = actual -> "sub-plan execution results too large ["
            + ByteSizeValue.ofBytes(actual)
            + "] > "
            + maxSize;
        Block[] blocks;
        if (checkCopiedSize) {
            blocks = fromPagesBelowSize(schema, result.pages(), factory, maxSize, tooLarge);
        } else {
            checkPagesBelowSize(result.pages(), maxSize, tooLarge);
            blocks = fromPages(schema, result.pages(), factory);
        }
        Page page = blocks.length == 0 ? new Page(0) : new Page(blocks);
        if (LOGGER.isDebugEnabled()) {
            LOGGER.debug(
                "Sub-plan results for [{}]: [{}] rows, [{}] of the [{}] allowed by [{}]",
                planSource,
                page.getPositionCount(),
                ByteSizeValue.ofBytes(page.ramBytesUsedByBlocks()),
                plannerSettings.intermediateLocalRelationMaxSize(),
                PlannerSettings.INTERMEDIATE_LOCAL_RELATION_MAX_SIZE.getKey()
            );
        }
        // Plans sent to this node's data-node handler are not serialized, so concurrently planned branches can share
        // this page, and building a hash join table from it changes its ref counts.
        page.allowPassingToDifferentDriver();
        return new LocalRelation(planSource, schema, LocalSupplier.of(page));
    }

    /**
     * Resolves the IN subquery hash join threshold: query pragma overrides the cluster setting. A negative result lets the cost decide.
     */
    private int resolveInSubqueryHashJoinThreshold(Configuration configuration) {
        int pragmaValue = QueryPragmas.IN_SUBQUERY_HASH_JOIN_THRESHOLD.get(configuration.pragmas().getSettings());
        return pragmaValue >= 0 ? pragmaValue : plannerSettings.inSubqueryHashJoinThreshold();
    }

    private int maxIndexedInSubqueryValues(EsRelation relation) {
        ClusterSettings clusterSettings = clusterService.getClusterSettings();
        // Unit tests with minimal ClusterSettings may omit built-in search settings.
        boolean allowExpensiveQueries = clusterSettings.get(SearchService.ALLOW_EXPENSIVE_QUERIES.getKey()) != null
            ? clusterSettings.get(SearchService.ALLOW_EXPENSIVE_QUERIES)
            : SearchService.ALLOW_EXPENSIVE_QUERIES.get(clusterService.getSettings());
        return maxIndexedValues(relation, projectMetadata, allowExpensiveQueries);
    }

    /**
     * The smallest {@code index.max_terms_count} of the indices {@code relation} reads, as shards reject a longer {@code terms} query.
     * {@code 0} when unknown: an index on a remote cluster, or one the metadata does not hold. When expensive queries are not allowed the
     * limit is capped at the default, as a field that keeps only doc values cannot then be queried by a {@code terms} query and the
     * planner cannot see which fields those are.
     */
    static int maxIndexedValues(EsRelation relation, @Nullable ProjectMetadata projectMetadata, boolean allowExpensiveQueries) {
        if (projectMetadata == null) {
            return 0;
        }
        for (String cluster : relation.concreteIndices().keySet()) {
            if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(cluster) == false) {
                return 0;
            }
        }
        int max = Integer.MAX_VALUE;
        for (List<String> indices : relation.concreteIndices().values()) {
            for (String index : indices) {
                IndexMetadata metadata = projectMetadata.index(index);
                if (metadata == null) {
                    return 0;
                }
                max = Math.min(max, IndexSettings.MAX_TERMS_COUNT_SETTING.get(metadata.getSettings()));
            }
        }
        if (max == Integer.MAX_VALUE) {
            return 0;
        }
        return allowExpensiveQueries ? max : Math.min(max, AbstractInSubqueryJoin.DEFAULT_FILTER_PATH_MAX_VALUES);
    }

    private static void releaseLocalRelationBlocks(AtomicReference<Page> localRelationPage) {
        Page relationPage = localRelationPage.getAndSet(null);
        if (relationPage != null) {
            Releasables.closeExpectNoException(relationPage);
        }
    }

    /**
     * Populates {@code planTelemetry} from the view-resolved plan, capturing commands, functions,
     * and settings from the original statement plus any nodes introduced by view expansion. The settings view
     * definitions apply to their own bodies are recorded apart from the caller's.
     */
    private void gatherPlanTelemetry(
        LogicalPlan plan,
        List<QuerySetting> settings,
        ResolvedSettings resolved,
        Map<String, ViewQuerySettings> viewSettings
    ) {
        EsqlFunctionRegistry registry = planTelemetry.functionRegistry().snapshotRegistry();
        // Collect Aggregate nodes that are the inner aggregate of an INLINE STATS command; those
        // should not be counted as standalone STATS commands.
        Set<LogicalPlan> inlineStatsAggregates = new HashSet<>();
        plan.forEachDown(InlineStats.class, inlineStats -> inlineStatsAggregates.add(inlineStats.aggregate()));
        plan.forEachDown(node -> {
            if (node instanceof TelemetryAware ta && ta.telemetryLabel() != null && inlineStatsAggregates.contains(node) == false) {
                // Not all TelemetryAware nodes have a label — e.g. lookup index UnresolvedRelation
                // nodes introduced by LOOKUP JOIN have a null command name; those are skipped.
                // Aggregate nodes that are the inner aggregate of INLINE STATS are also skipped —
                // the INLINE STATS node itself is counted instead.
                planTelemetry.command(ta);
            }
            node.forEachExpression(Function.class, f -> {
                if (f instanceof UnresolvedFunction uf) {
                    planTelemetry.function(uf.name());
                } else if (registry.functionExists(f.getClass())) {
                    // Concrete Function instances arise from inline cast expressions (e.g. x::long)
                    // or programmatically-built plans (e.g. Prometheus plan builders).
                    // Not all Function subclasses are user-callable (e.g. Add, GreaterThan are
                    // Function subclasses but are never in the registry); those are skipped.
                    planTelemetry.function(f.getClass());
                }
            });
        });
        if (settings != null) {
            settings.forEach(s -> planTelemetry.setting(s.name()));
        }
        planTelemetry.resolvedSettings(resolved);
        planTelemetry.viewSettings(viewSettings.values());
    }

    /**
     * Requests the download of the IP location databases referenced by any {@code IP_LOCATION} command in the plan.
     * This is a fire-and-forget side-effect (the actual download is asynchronous) and is intentionally performed here, on the
     * coordinator before analysis, rather than inside the analyzer rule that resolves the command's output columns.
     */
    private void requestIpLocationDownloads(LogicalPlan plan) {
        if (ipLocationService == null || projectMetadata == null) {
            return;
        }
        if (plan.anyMatch(UnresolvedIpLocation.class::isInstance)) {
            ipLocationService.requestDownloads(projectMetadata.id().id(), IpLocationConsumer.ESQL);
        }
    }

    /**
     * Pre-fetches the IP database metadata for every {@code IP_LOCATION} command in the plan and bundles it into an
     * {@link IpLocationResolution} for the analyzer.
     * The lookup is a synchronous, side-effect-free metadata read keyed by database file name; an unrecognized database
     * yields no entry, which the analyzer rule reports as an unresolved command.
     */
    private IpLocationResolution resolveIpLocations(LogicalPlan plan) {
        if (ipLocationService == null) {
            return IpLocationResolution.SERVICE_UNAVAILABLE;
        }
        Map<String, IpDataLookupInfo> databaseInfo = new HashMap<>();
        plan.forEachDown(UnresolvedIpLocation.class, ip -> {
            IpDataLookupInfo info = ipLocationService.getIpDataLookupInfo(ip.databaseFile());
            if (info != null) {
                databaseInfo.put(ip.databaseFile(), info);
            }
        });
        return IpLocationResolution.fromPrefetched(databaseInfo);
    }

    private void gatherSettingsMetrics(
        EsqlQueryRequest request,
        EsqlStatement statement,
        ResolvedSettings resolved,
        Map<String, ViewQuerySettings> viewSettings
    ) {
        if (metrics == null) {
            return;
        }
        // The Metrics class only registers counters for settings applicable to the current environment
        // (e.g., snapshot-only settings are not registered in non-snapshot builds); incSetting() silently
        // ignores settings that don't have a registered counter.
        suppliedSettingNames(request, statement).forEach(metrics::incSetting);
        metrics.incResolvedSettings(resolved);
        metrics.incViewSettings(viewSettings.values());
    }

    /**
     * Names of every setting the user supplied, from either surface — the request body ({@code settings.{}} or a
     * legacy top-level field) and in-query {@code SET} — deduped by name so a setting given via both is counted once.
     */
    static Set<String> suppliedSettingNames(EsqlQueryRequest request, EsqlStatement statement) {
        Set<String> supplied = new HashSet<>();
        for (var def : request.requestSettings().keySet()) {
            supplied.add(def.name());
        }
        if (statement.settings() != null) {
            for (QuerySetting setting : statement.settings()) {
                supplied.add(setting.name());
            }
        }
        return supplied;
    }

    private void gatherViewMetrics(ViewResolver.ViewResolutionResult viewResolution) {
        if (metrics == null || viewResolution.viewQueries().isEmpty()) {
            return;
        }
        metrics.inc(FeatureMetric.VIEW);
    }

    /**
     * Increments the {@code IN_SUBQUERY} counter once per query when view + subquery resolution rewrote any
     * {@link org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.InSubquery} into a
     * {@code SemiJoin}/{@code AntiJoin}/{@code MarkJoin}.
     * <p>
     * The decision comes from {@link ViewResolver.ViewResolutionResult#hasInSubquery()} rather than the pre-resolution plan,
     * because an IN subquery may live only inside a view definition: it is not visible in the original plan and is rewritten away
     * during resolution. Mirrors {@link #gatherViewMetrics}: direct increment, once per query, on successful resolution. The
     * {@code WHERE} counter is handled by the analyzer/verifier plan walk via {@code FeatureMetric#WHERE} matching
     * SemiJoin/AntiJoin/MarkJoin.
     */
    private void gatherInSubqueryMetrics(ViewResolver.ViewResolutionResult viewResolution) {
        if (metrics == null || viewResolution.hasInSubquery() == false) {
            return;
        }
        metrics.inc(FeatureMetric.IN_SUBQUERY);
    }

    private void gatherLetMetrics(EsqlStatement statement) {
        if (metrics == null || statement.letBindings() == null || statement.letBindings().isEmpty()) {
            return;
        }
        metrics.inc(FeatureMetric.LET);
    }

    /**
     * Associates errors that occurred during field-caps with the cluster info in the execution info.
     * - Skips clusters that are no longer running, as they have already been marked as successful, skipped, or failed.
     * - If allow_partial_results or skip_unavailable is enabled, stores the failures in the cluster info but allows execution to continue.
     * - Otherwise, aborts execution with the failures.
     */
    static void handleFieldCapsFailures(
        boolean allowPartialResults,
        EsqlExecutionInfo executionInfo,
        Collection<IndexResolution> indexResolutions
    ) throws Exception {
        FailureCollector failureCollector = new FailureCollector();
        for (IndexResolution indexResolution : indexResolutions) {
            handleFieldCapsFailures(allowPartialResults, executionInfo, indexResolution.failures(), failureCollector);
        }
        Exception failure = failureCollector.getFailure();
        if (failure != null) {
            throw failure;
        }
    }

    static void handleFieldCapsFailures(
        boolean allowPartialResults,
        EsqlExecutionInfo executionInfo,
        Map<String, List<FieldCapabilitiesFailure>> failures,
        FailureCollector failureCollector
    ) {
        for (var e : failures.entrySet()) {
            String clusterAlias = e.getKey();
            EsqlExecutionInfo.Cluster cluster = executionInfo.getCluster(clusterAlias);
            if (cluster.getStatus() != EsqlExecutionInfo.Cluster.Status.RUNNING) {
                assert cluster.getStatus() != EsqlExecutionInfo.Cluster.Status.SUCCESSFUL : "can't mark a cluster success with failures";
            } else if (allowPartialResults == false && executionInfo.shouldSkipOnFailure(clusterAlias) == false) {
                for (FieldCapabilitiesFailure failure : e.getValue()) {
                    failureCollector.unwrapAndCollect(failure.getException());
                }
            } else if (cluster.getFailures().isEmpty()) {
                var shardFailures = e.getValue().stream().map(f -> {
                    ShardId shardId = null;
                    if (ExceptionsHelper.unwrapCause(f.getException()) instanceof ElasticsearchException es) {
                        shardId = es.getShardId();
                    }
                    return new ShardSearchFailure(
                        f.getException(),
                        shardId != null ? new SearchShardTarget(null, shardId, clusterAlias) : null
                    );
                }).toList();
                executionInfo.swapCluster(
                    clusterAlias,
                    (k, curr) -> new EsqlExecutionInfo.Cluster.Builder(cluster).addFailures(shardFailures).build()
                );
            }
        }
    }

    private void analyzedPlan(
        LogicalPlan parsed,
        UnmappedResolution unmappedResolution,
        Configuration configuration,
        EsqlExecutionInfo executionInfo,
        QueryBuilder requestFilter,
        TimestampBounds timestampBounds,
        IndexViewOrigins indexViewOrigins,
        Map<String, ViewQuerySettings> viewSettings,
        ActionListener<Versioned<LogicalPlan>> logicalPlanListener
    ) {
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH);
        assert planningCpu.isMeteringCurrentThread() : "analyzedPlan reached on an unmetered thread";
        executionInfo.queryProfile().setUnmappedResolution(unmappedResolution);

        TimeSpanMarker datasetResolutionProfile = executionInfo.queryProfile().datasetResolution();
        datasetResolutionProfile.start();
        // Rewrite FROM <dataset> targets into UnresolvedExternalRelation, which external resolution binds during
        // analysis. The resolver first read-authorizes the names through the security filter — they are stripped
        // from the plan here and would otherwise never reach authorization. Completes synchronously when no FROM
        // pattern can match a registered dataset.
        datasetResolver.replaceDatasets(
            parsed,
            projectMetadata,
            QuerySettings.WILDCARDS_MATCH_DATASETS.get(configuration.resolvedSettings()),
            viewSettings,
            indexViewOrigins,
            configuration.pragmas(),
            flags,
            planningCpu.meteredCpu(
                recordClosedRefusal(logicalPlanListener, projectMetadata, executionInfo).delegateFailureAndWrap((delegate, rewritten) -> {
                    datasetResolutionProfile.stop();
                    recordDatasetNames(rewritten, projectMetadata, executionInfo);
                    // Once per query: index resolution may be retried without the filter, but the destination does not change.
                    // Nothing reads the destination before this, since the checks that do read cluster state, which security does not
                    // filter, and a ROW source needs no index privilege that would stop the caller first.
                    authorizeIntoDestinations(
                        intoDestinationAuthorizer,
                        scopeIndexPatternsInViews(rewritten, unmappedResolution, viewSettings),
                        projectMetadata,
                        configuration.explainOnly() == false,
                        planningCpu.meteredCpu(
                            delegate.delegateFailureAndWrap(
                                (authorizedListener, authorized) -> analyzedPlanAfterDatasetResolution(
                                    authorized,
                                    unmappedResolution,
                                    viewSettings,
                                    configuration,
                                    executionInfo,
                                    requestFilter,
                                    timestampBounds,
                                    indexViewOrigins,
                                    authorizedListener
                                )
                            )
                        )
                    );
                })
            )
        );
    }

    /**
     * A query refused because the dataset it names is closed fails in dataset resolution, before the analyzed plan could flag it as
     * an external-source query. Flag it here, or its failure would be recorded nowhere, not even under the {@code closed} category,
     * and record the dataset for the query log.
     */
    static <T> ActionListener<T> recordClosedRefusal(
        ActionListener<T> listener,
        ProjectMetadata projectMetadata,
        EsqlExecutionInfo executionInfo
    ) {
        // delegateResponse only intercepts failures. ActionListener.wrap would also catch an exception thrown by the response
        // handler, which here is the whole analysis pipeline, and complete the listener a second time with it.
        return listener.delegateResponse((l, e) -> {
            if (DatasetClosedException.isClosedRefusal(e)) {
                executionInfo.markExternalSource();
            }
            if (e instanceof DatasetClosedException closed) {
                recordDatasetName(closed.dataset(), projectMetadata, executionInfo);
            }
            l.onFailure(e);
        });
    }

    private void analyzedPlanAfterDatasetResolution(
        LogicalPlan rewritten,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings,
        Configuration configuration,
        EsqlExecutionInfo executionInfo,
        QueryBuilder requestFilter,
        TimestampBounds timestampBounds,
        IndexViewOrigins indexViewOrigins,
        ActionListener<Versioned<LogicalPlan>> logicalPlanListener
    ) {
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.SEARCH);
        assert planningCpu.isMeteringCurrentThread() : "analyzedPlanAfterDatasetResolution reached on an unmetered thread";
        // Classified here, where views and datasets are resolved but PROMQL is not yet translated into the same plan as TS.
        planTelemetry.sourceCommand(QuerySourceCommand.of(rewritten));
        // The time range that the query itself restricts each index pattern to prunes index resolution like the request filter
        // does, and next to it: both must match, and the query is often narrower than the time picker.
        Map<IndexPattern, QueryBuilder> queryTimeFilters = queryTimeFilters(
            rewritten,
            unmappedResolution,
            viewSettings,
            configuration,
            functionRegistry
        );
        LogicalPlan parsed = scopeEqlIndexPatterns(rewritten, requestFilter, queryTimeFilters.keySet());
        TimeSpanMarker preAnalysisProfile = executionInfo.queryProfile().preAnalysis();
        preAnalysisProfile.start();
        PreAnalyzer.PreAnalysis parsedPreAnalysis = preAnalyzer.preAnalyze(parsed);
        // column_metadata reports the field semantics of every column.
        PreAnalyzer.PreAnalysis preAnalysis = QuerySettings.COLUMN_METADATA.get(configuration.resolvedSettings())
            ? parsedPreAnalysis.withFieldSemantics()
            : parsedPreAnalysis;
        preAnalysisProfile.stop();
        // Initialize the PreAnalysisResult with the local cluster's minimum transport version, so our planning will be correct also
        // in case of ROW queries. ROW queries can still require inter-node communication (for ENRICH and LOOKUP JOIN execution) with
        // an older node in the same cluster; so assuming that all nodes are on the same version as this node will be wrong and may
        // cause bugs.
        PreAnalysisResult result = resolveFieldNames(parsed, preAnalysis, unmappedResolution, viewSettings, requestFilter, configuration)
            .withMinimumTransportVersion(localClusterMinimumVersion)
            .withIndexViewOrigins(indexViewOrigins);
        // PromQL / TBUCKET / TSTEP keep LEGACY rounding (timestampBounds). Listing uses RANGE_QUERY so folder hints are never
        // tighter than the row-filter rewrite (a time_zone range the translator drops does not narrow listing).
        TimestampBounds listingBounds = QueryDslTimestampBoundsExtractor.extractTimestampBounds(
            requestFilter,
            configuration::absoluteStartedTimeInMillis,
            BoundSemantics.RANGE_QUERY
        );
        String description = requestFilter == null && queryTimeFilters.isEmpty()
            ? "the only attempt without filter"
            : "first attempt with filter";
        // Decided here, from the original request filter, for the same reason as timestampBounds above: index resolution may be
        // retried without the filter, but the post-analysis steps that consume view boundaries
        // ({@link ViewRequestFilterRewriter#rewrite} and {@link PlannerUtils#integrateEsFilterIntoFragment}) always run against
        // {@code request.filter()}. Deriving this from the retry-scoped filter instead would collapse the boundaries the rewriter
        // still needs, leaving the raw DSL to be pushed into the view's source scan.
        // A non-DEFAULT unmapped_fields — the caller's, or a SET inside a view definition — preserves boundaries too,
        // mirroring the decision in execute(): ViewCompaction (an analyzer rule reading AnalyzerContext.preserveViewBoundaries()) must not
        // collapse the lone-view wrappers that ResolveUnmapped null-fills outer references on. esql-planning#2273.
        boolean preserveViewBoundaries = ViewRequestFilterRewriter.appliesToViewOutputs(requestFilter)
            || ViewBoundaryPreservation.analysisRequiresViewBranches(unmappedResolution, viewSettings);

        resolveIndicesAndAnalyze(
            parsed,
            unmappedResolution,
            viewSettings,
            configuration,
            executionInfo,
            description,
            requestFilter,
            queryTimeFilters,
            timestampBounds,
            listingBounds,
            preserveViewBoundaries,
            preAnalysis,
            result,
            logicalPlanListener
        );
    }

    /**
     * The {@code @timestamp} filters that the query implies per index pattern, see {@link QueryTimeRangeExtractor}.
     * Empty when unmapped fields are loaded from {@code _source}: an index with an unmapped {@code @timestamp} never
     * matches the filter, but its rows can still match the query.
     */
    private static Map<IndexPattern, QueryBuilder> queryTimeFilters(
        LogicalPlan parsed,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings,
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry
    ) {
        if (unmappedResolution.loadsUnmappedFields()) {
            return Map.of();
        }
        for (ViewQuerySettings settings : viewSettings.values()) {
            if (settings.unmappedFields().loadsUnmappedFields()) {
                return Map.of();
            }
        }
        return QueryTimeRangeExtractor.extract(parsed, configuration, functionRegistry);
    }

    /**
     * Field names to request from field-caps. Normally these are pruned to what the query actually references, but a request filter
     * that will be applied to a <em>view's output</em> can reference fields the query never mentions: for
     * {@code FROM my_view | KEEP id} with a filter on {@code region}, pruning leaves {@code region} out of the view branch's output,
     * and {@link ViewRequestFilterRewriter} then binds it to {@code NULL} (reproducing Query DSL's missing-field leniency) so the
     * filter silently matches nothing. The raw-index path does not have this problem because there the filter is evaluated by Lucene,
     * which needs no ES|QL field resolution.
     * <p>
     * The filter's own field references are therefore added to the pruned set, keeping pruning effective for everything else. Only
     * when those references cannot be enumerated (see {@link QueryDslFieldNameExtractor}) does this fall back to every field.
     */
    private static PreAnalysisResult resolveFieldNames(
        LogicalPlan parsed,
        PreAnalyzer.PreAnalysis preAnalysis,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings,
        @Nullable QueryBuilder requestFilter,
        Configuration configuration
    ) {
        // Parent prefixes let the verifier see flattened parents of a loaded subfield, and resolution the flattened fields that
        // hold a name as a key. A view that SETs a loading mode needs them even when the caller does not.
        boolean includePrefixFields = configuration.flattenedKeys()
            || unmappedResolution.loadsUnmappedFields()
            || viewSettings.values().stream().anyMatch(settings -> settings.unmappedFields().loadsUnmappedFields());
        PreAnalysisResult result = FieldNameUtils.resolveFieldNames(parsed, preAnalysis.enriches().isEmpty() == false, includePrefixFields);
        boolean filterAppliesToViewOutput = ViewRequestFilterRewriter.appliesToViewOutputs(requestFilter)
            && parsed.anyMatch(p -> p instanceof BranchPlan vua && vua.viewBranchKeys().isEmpty() == false);
        if (filterAppliesToViewOutput == false || IndexResolver.ALL_FIELDS.equals(result.fieldNames())) {
            return result;
        }
        return addFilterFieldNames(result, requestFilter, configuration);
    }

    static PreAnalysisResult addFilterFieldNames(PreAnalysisResult result, QueryBuilder requestFilter, Configuration configuration) {
        var referenced = QueryDslFieldNameExtractor.extract(requestFilter, configuration);
        if (referenced.requiresAllFields()) {
            return new PreAnalysisResult(IndexResolver.ALL_FIELDS, Set.of(), result.nestedScope(), result.wildcardJoinIndices());
        }
        Set<String> fieldNames = new HashSet<>(result.fieldNames());
        fieldNames.addAll(referenced.fieldNames());
        Set<String> parentPaths = FieldNameUtils.onlyParentPaths(result.parentPaths(), new HashSet<>(referenced.fieldNames()));
        return new PreAnalysisResult(fieldNames, parentPaths, result.nestedScope(), result.wildcardJoinIndices());
    }

    /**
     * Whether the caller's own query contains {@code PROMQL}, outside every view body. A view with {@code PROMQL} in its body
     * resolves with {@code NULLIFY} in its own settings, which keeps its body a view branch, so it is skipped here.
     */
    private static boolean callerScopeHasPromql(LogicalPlan plan) {
        Holder<Boolean> found = new Holder<>(false);
        ViewUtils.forEachOutsideViews(plan, p -> {
            if (p instanceof PromqlCommand) {
                found.set(true);
            }
        });
        return found.get();
    }

    private void resolveIndicesAndAnalyze(
        LogicalPlan parsed,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings,
        Configuration configuration,
        EsqlExecutionInfo executionInfo,
        String description,
        QueryBuilder requestFilter,
        Map<IndexPattern, QueryBuilder> queryTimeFilters,
        TimestampBounds timestampBounds,
        TimestampBounds listingBounds,
        boolean preserveViewBoundaries,
        PreAnalyzer.PreAnalysis preAnalysis,
        PreAnalysisResult result,
        ActionListener<Versioned<LogicalPlan>> logicalPlanListener
    ) {
        executionInfo.queryProfile().indicesResolutionMarker().start();
        // TODO this is a quick hack to alleviate the pressure off of https://github.com/elastic/elasticsearch/issues/145920. A better
        // solution would be to just not track the unmapped indices at all, but that requires a more structural change.
        boolean trackedUnmappedFieldIndices = unmappedResolution.loadsUnmappedFields();
        boolean exemplars = QuerySettings.EXEMPLARS.get(configuration.resolvedSettings()).enabled();
        // Exemplar columns missing from the exemplar data streams' mappings are nullified rather than failing the query.
        // PROMQL treats a missing label or metric as absent, so the caller's own PROMQL nullifies too. A PROMQL inside a
        // view does not count here: the view's own settings nullify its body (ViewQuerySettings#from), and must not
        // change how the caller's query resolves.
        boolean nullify = exemplars || callerScopeHasPromql(parsed);
        SubscribableListener.<PreAnalysisResult>newForked(
            l -> preAnalyzeMainIndices(
                preAnalysis,
                configuration,
                executionInfo,
                trackedUnmappedFieldIndices,
                configuration.flattenedKeys()
                    ? new IndexResolver.NamedFields(FieldNameUtils.namedFields(parsed), result.parentPaths())
                    : null,
                result,
                requestFilter,
                queryTimeFilters,
                viewInternalIndexPatterns(parsed),
                l
            )
        ).andThenApply(r -> {
            if (r.indexResolution.isEmpty() == false // Rule out ROW case with no FROM clauses
                && executionInfo.isCrossClusterSearch()
                && executionInfo.getRunningClusterAliases().findAny().isEmpty()) {
                LOGGER.debug("No more clusters to search, ending analysis stage");
                throw new NoClustersToSearchException();
            }
            // Check if a subquery need to be pruned. If some but not all the subqueries has invalid index resolution,
            // try to prune it by setting IndexResolution to EMPTY_SUBQUERY. Analyzer.PruneEmptyUnionAllBranch will
            // take care of removing the subquery during analysis.
            // If all subqueries have invalid index resolution, we should fail in Analyzer's verifier.
            if (r.indexResolution.isEmpty() == false // it is not a row
                && r.indexResolution.size() > 1 // there is a subquery
                && executionInfo.isCrossClusterSearch()) {
                Collection<IndexResolution> indexResolutions = r.indexResolution.values();
                boolean hasInvalid = indexResolutions.stream().anyMatch(ir -> ir.isValid() == false);
                boolean hasValid = indexResolutions.stream().anyMatch(IndexResolution::isValid);
                // Only if there is partial invalid index resolutions in subqueries
                if (hasInvalid && hasValid) {
                    // iterate the index resolution and replace it with EMPTY_SUBQUERY if the index resolution is invalid
                    r.indexResolution.forEach((indexPattern, indexResolution) -> {
                        if (indexResolution.isValid() == false) {
                            LOGGER.debug("Index pattern [{}] does not match valid indices, pruning the subquery", indexPattern);
                            r.withIndices(indexPattern, IndexResolution.EMPTY_SUBQUERY);
                        }
                    });
                    // check if there is a cluster that does not have any valid index resolution, if so mark it as skipped
                    executionInfo.getRunningClusterAliases().forEach(clusterAlias -> {
                        boolean clusterHasValidIndex = r.indexResolution.values()
                            .stream()
                            .anyMatch(ir -> ir.isValid() && ir.get().originalIndices().get(clusterAlias) != null);
                        if (clusterHasValidIndex == false) {
                            String errorMsg = "no valid indices found in any subquery {}";
                            LOGGER.debug(errorMsg, EsqlCCSUtils.inClusterName(clusterAlias));
                            EsqlCCSUtils.markClusterWithFinalStateAndNoShards(
                                executionInfo,
                                clusterAlias,
                                EsqlExecutionInfo.Cluster.Status.SKIPPED,
                                new VerificationException(errorMsg, EsqlCCSUtils.inClusterName(clusterAlias))
                            );
                        }
                    });
                }
            }
            return r;
        }).<PreAnalysisResult>andThen((l, r) -> {
            if (exemplars) {
                preAnalyzeExemplarIndices(preAnalysis, executionInfo, r, requestFilter, l);
            } else {
                l.onResponse(r);
            }
        })
            .<PreAnalysisResult>andThen(
                (l, r) -> preAnalyzeLookupIndices(
                    preAnalysis.lookupIndices().iterator(),
                    parsed,
                    preAnalysis.needsFieldSemantics(),
                    r,
                    executionInfo,
                    l
                )
            )
            .andThenApply(r -> {
                executionInfo.queryProfile().indicesResolutionMarker().stop();
                return r;
            })
            .<PreAnalysisResult>andThen(
                (l, r) -> preAnalyzeExternalSources(
                    externalSourceResolver,
                    parsed,
                    preAnalysis,
                    r,
                    // A nested no-op when the resolver meters its own continuations; keeps stub resolvers covered.
                    planningCpu.meteredCpu(l.map(preAnalysisResult -> {
                        ExternalSourceResolution resolution = preAnalysisResult.externalSourceResolution();
                        externalSourceWarnings = resolution == null ? List.of() : resolution.warnings();
                        return preAnalysisResult;
                    })),
                    configuration,
                    functionRegistry,
                    listingBounds
                )
            )
            .<PreAnalysisResult>andThen((l, r) -> {
                // Do not update PreAnalysisResult.minimumTransportVersion, that's already been determined during main index resolution.
                executionInfo.queryProfile().enrichResolutionMarker().start();
                enrichPolicyResolver.resolvePolicies(
                    preAnalysis.enriches(),
                    computeEnrichScopes(preAnalysis.enriches(), r.indexResolution(), executionInfo),
                    executionInfo,
                    r.minimumTransportVersion(),
                    planningCpu.meteredCpu(l.delegateFailureAndWrap((ll, enrichResolution) -> {
                        executionInfo.queryProfile().enrichResolutionMarker().stop();
                        ll.onResponse(r.withEnrichResolution(enrichResolution));
                    }))
                );
            })
            .<PreAnalysisResult>andThen((l, r) -> {
                executionInfo.queryProfile().inferenceResolutionMarker().start();
                inferenceService.resolveInferenceIds(
                    preAnalysis.inferenceIds(),
                    planningCpu.meteredCpu(l.delegateFailureAndWrap((ll, inferenceResolution) -> {
                        executionInfo.queryProfile().inferenceResolutionMarker().stop();
                        ll.onResponse(r.withInferenceResolution(inferenceResolution));
                    }))
                );
            })
            .<Versioned<LogicalPlan>>andThen((l, r) -> {
                analyzeWithRetry(
                    parsed,
                    nullify ? UnmappedResolution.NULLIFY : unmappedResolution,
                    viewSettings,
                    configuration,
                    executionInfo,
                    description,
                    requestFilter,
                    queryTimeFilters,
                    timestampBounds,
                    listingBounds,
                    preserveViewBoundaries,
                    preAnalysis,
                    r,
                    l
                );
            })
            .addListener(logicalPlanListener);
    }

    /**
     * Perform a field caps request for each lookup index. Does not update the minimum transport version.
     */
    private void preAnalyzeLookupIndices(
        Iterator<PreAnalyzer.LookupIndexPattern> lookupIndices,
        LogicalPlan plan,
        boolean needsFieldSemantics,
        PreAnalysisResult preAnalysisResult,
        EsqlExecutionInfo executionInfo,
        ActionListener<PreAnalysisResult> listener
    ) {
        forAll(
            lookupIndices,
            preAnalysisResult,
            (lookupIndex, r, l) -> preAnalyzeLookupIndex(lookupIndex, plan, needsFieldSemantics, r, executionInfo, l),
            listener
        );
    }

    private void preAnalyzeLookupIndex(
        PreAnalyzer.LookupIndexPattern lookupIndexPattern,
        LogicalPlan plan,
        boolean needsFieldSemantics,
        PreAnalysisResult result,
        EsqlExecutionInfo executionInfo,
        ActionListener<PreAnalysisResult> listener
    ) {
        String localPattern = lookupIndexPattern.indexPattern().indexPattern();
        assert RemoteClusterAware.isRemoteIndexName(localPattern) == false
            : "Lookup index name should not include remote, but got: " + localPattern;
        assert ThreadPool.assertCurrentThreadPool(
            ThreadPool.Names.SEARCH,
            ThreadPool.Names.SEARCH_COORDINATION,
            ThreadPool.Names.SYSTEM_READ,
            // Typically entered from a field-caps completion on SEARCH_COORDINATION, but on analyzer retry
            // (analyzeWithRetry -> resolveIndicesAndAnalyze) with a synchronous main-index forAll (e.g. no FROM
            // indices) the resolver's continuation reaches this on the external blob-store pool.
            EsqlPlugin.externalBlobStorePool()
        );
        assert planningCpu.isMeteringCurrentThread() : "preAnalyzeLookupIndex reached on an unmetered thread";

        String qualifiedPattern;
        Set<String> lookupIndexScope;

        if (lookupIndexPattern.mode() == ExecutesOn.ExecuteLocation.COORDINATOR) {
            // "_coordinator" is our reserved alias for the local coordinator node.
            // If a remote cluster is registered under the same name, reject the query to avoid ambiguity.
            if (remoteClusterService.getRegisteredRemoteClusterNames().contains("_coordinator")) {
                listener.onFailure(
                    new VerificationException(
                        "coordinator LOOKUP JOIN is not supported with a remote cluster [_coordinator]. Please rename it."
                    )
                );
                return;
            }
            lookupIndexScope = Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
            qualifiedPattern = RemoteClusterAware.splitIndexName(localPattern).indexExpression();
        } else {
            lookupIndexScope = EsqlCCSUtils.onlyRunning(
                executionInfo,
                computeLookupJoinIndexScope(plan, localPattern, result.indexResolution())
            );
            qualifiedPattern = EsqlCCSUtils.createQualifiedLookupIndexExpressionFromAvailableClusters(lookupIndexScope, localPattern);
        }

        if (lookupIndexScope.isEmpty()) {
            // The source index returned no contributing clusters (all shards were pruned by the
            // request-level filter). Skip the lookup field-caps call — sending an empty index
            // expression would let security expand it to all authorised indices (including
            // non-lookup ones), causing a spurious error. Return an invalid resolution instead
            // so that analyzedPlan() throws a VerificationException that analyzeWithRetry can
            // catch and retry without the filter.
            listener.onResponse(result.addLookupIndexResolution(localPattern, IndexResolution.notFound(localPattern)));
            return;
        }

        executionInfo.queryProfile().incFieldCapsCalls();
        // No need to update the minimum transport version in the PreAnalysisResult,
        // it should already have been determined during the main index resolution.
        indexResolver.resolveLookupIndices(
            qualifiedPattern,
            result.wildcardJoinIndices().contains(localPattern) ? IndexResolver.ALL_FIELDS : result.fieldNames,
            needsFieldSemantics,
            // We use the minimum version determined in the main index resolution, because for remote LOOKUP JOIN, we're only considering
            // remote lookup indices in the field caps request - but the coordinating cluster must be considered, too!
            // The main index resolution should already have taken the version of the coordinating cluster into account and this should
            // be reflected in result.minimumTransportVersion().
            result.minimumTransportVersion(),
            planningCpu.meteredCpu(
                listener.map(
                    indexResolution -> receiveLookupIndexResolution(result, lookupIndexScope, localPattern, executionInfo, indexResolution)
                )
            )
        );
    }

    /**
     * Derives the scope (set of clusters) where the lookup join index needs to be found.
     * For example for a query like `FROM (FROM cluster-1:index-1 | LOOKUP JOIN dictionary-1),(FROM cluster-2:index-2)`
     * `dictionary-1` must be found only on `cluster-1` as joining is not performed on `cluster-2`.
     * <p>
     * Only the data-bearing left subtree of each matching LOOKUP JOIN is considered, see {@link #collectSourceClusterScope}.
     */
    static Set<String> computeLookupJoinIndexScope(
        LogicalPlan plan,
        String lookupPattern,
        Map<IndexPattern, IndexResolution> indexResolution
    ) {
        Set<String> scope = new LinkedHashSet<>();
        plan.forEachUp(LookupJoin.class, lj -> {
            if (lj.right() instanceof UnresolvedRelation ur && ur.indexPattern().indexPattern().equals(lookupPattern)) {
                collectSourceClusterScope(lj.left(), scope, indexResolution);
            }
        });
        return scope;
    }

    /**
     * Derives the scope (set of clusters) that feed rows into a specific {@link Enrich} node, so its policy only needs to be
     * resolved against the clusters that actually reach it - e.g. for
     * `FROM (FROM logs-*), (FROM cluster-a:logs-* | ENRICH _remote:policy ON v)`, the ENRICH is scoped to {@code cluster-a}
     * only; the sibling local branch never feeds it.
     * <p>
     * Only the data-bearing subtree rooted at {@code enrich.child()} is considered, see {@link #collectSourceClusterScope}.
     */
    static Set<String> computeEnrichScope(Enrich enrich, Map<IndexPattern, IndexResolution> indexResolution) {
        Set<String> scope = new LinkedHashSet<>();
        collectSourceClusterScope(enrich.child(), scope, indexResolution);
        return scope;
    }

    /**
     * Computes the per-node scope for every {@link Enrich} in the plan, keyed by {@link Enrich#source()} - which is stable
     * across the rewrites the plan undergoes between pre-analysis and analysis (see {@link Enrich#replaceChild}), unlike the
     * {@link Enrich} instance itself. Two (rare) occurrences sharing the exact same source location - e.g. an ENRICH inside a
     * view referenced from two differently-scoped subquery branches - have their scopes unioned rather than colliding; this
     * can only make resolution stricter than the true per-branch scope, never looser.
     * <p>
     * Each scope is filtered through {@link EsqlCCSUtils#onlyRunning}, mirroring {@link #preAnalyzeLookupIndex}: a cluster
     * that failed to connect during main index resolution (skipped, e.g. behind {@code skip_unavailable=true}) can still show
     * up in a wildcard pattern's {@code originalIndices()}, but the policy should not be required there.
     */
    // package-private static so EsqlSessionTests can drive it directly, e.g. to exercise the same-Source union above
    static Map<Source, Set<String>> computeEnrichScopes(
        List<Enrich> enriches,
        Map<IndexPattern, IndexResolution> indexResolution,
        EsqlExecutionInfo executionInfo
    ) {
        Map<Source, Set<String>> enrichScopes = new HashMap<>();
        for (Enrich enrich : enriches) {
            Set<String> scope = new HashSet<>(EsqlCCSUtils.onlyRunning(executionInfo, computeEnrichScope(enrich, indexResolution)));
            // onlyRunning can return an immutable Set (e.g. Set.of(...) when no cluster is tracked yet), so copy it into a
            // mutable one before it's potentially unioned in place by a later same-Source occurrence, below.
            enrichScopes.merge(enrich.source(), scope, (existing, additional) -> {
                existing.addAll(additional);
                return existing;
            });
        }
        return enrichScopes;
    }

    /**
     * Collects the clusters that feed rows into a plan node (a LOOKUP JOIN's left subtree, or an ENRICH's child) by walking
     * only the data-bearing spine of that subtree.
     * <p>
     * For any {@link IndependentSubqueryJoin}, the right child is a separate query that the coordinator runs and replaces with its
     * result, so only the left child contributes source clusters to this join. That covers the SEMI/ANTI/MARK joins that
     * {@code InSubqueryResolver} produces for {@code field IN (subquery)} and the {@code SubqueryJoin} of
     * {@code LEFT OUTER JOIN (subquery)} and {@code INNER JOIN (subquery)}.
     * So {@code ... | WHERE x IN (FROM remote:idx) | LOOKUP JOIN ...} scopes the lookup to the outer source only, not to {@code remote}.
     * A {@code FROM a, b} union ({@code Fork}/{@code UnionAll}) instead reads from every branch, so all of its children are followed.
     * The behavior is validated by {@code CrossClusterInSubqueryIT.testMissingLookupIndexAfterWhereInSubquery}
     * <p>
     * Each index source contributes the clusters its pattern resolved to; a {@link Row} - a coordinator-only source carrying no index
     * relation - contributes the local cluster. The behavior is validated by
     * {@code CrossClusterInSubqueryIT.testMissingLookupIndexInsideWhereInSubquery} and
     * {@code CrossClusterSubqueryIT.testSubqueryWithRowAndLookupIndicesMissingOnClustersReferencedBySubquery}.
     */
    private static void collectSourceClusterScope(LogicalPlan plan, Set<String> scope, Map<IndexPattern, IndexResolution> indexResolution) {
        switch (plan) {
            case UnresolvedRelation source -> {
                IndexResolution resolution = indexResolution.get(source.indexPattern());
                if (resolution != null && resolution.isValid()) {
                    scope.addAll(resolution.get().originalIndices().keySet());
                }
            }
            case Row row -> scope.add(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
            // The EQL engine returns its matches to the coordinator, so its rows are local even when its pattern targets a remote.
            case UnresolvedEqlRelation eql -> scope.add(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
            case IndependentSubqueryJoin subqueryJoin -> collectSourceClusterScope(subqueryJoin.left(), scope, indexResolution);
            default -> {
                for (LogicalPlan child : plan.children()) {
                    collectSourceClusterScope(child, scope, indexResolution);
                }
            }
        }
    }

    /**
     * Resolve external sources (Iceberg tables/Parquet files) if present in the query.
     * This runs in parallel with other resolution steps to avoid blocking.
     * Extracts partition filter hints from the WHERE clause for partition-aware glob rewriting.
     * Date-function folding for listing is applied to a copy of Filter conditions only; the
     * session plan stays unresolved for analysis.
     */
    // package-private static so EsqlSessionTests can drive the wiring with a capturing
    // ExternalSourceResolver and assert that the computed specsRequiringStats set is forwarded.
    static void preAnalyzeExternalSources(
        ExternalSourceResolver externalSourceResolver,
        LogicalPlan plan,
        PreAnalyzer.PreAnalysis preAnalysis,
        PreAnalysisResult result,
        ActionListener<PreAnalysisResult> listener,
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry,
        @Nullable QueryDslTimestampBoundsExtractor.TimestampBounds listingBounds
    ) {
        if (preAnalysis.externalSourcePaths().isEmpty()) {
            listener.onResponse(result);
            return;
        }

        List<ExternalSourceSpec> specs = extractExternalSourceSpecs(plan);
        Map<String, DatasetMapping> declaredMappings = extractDeclaredMappings(plan);

        LogicalPlan listingPlan = FoldDateFunctionFiltersForListing.fold(plan, configuration, functionRegistry);
        ListingInputs listingInputs = listingInputsPerSpec(specs, listingPlan, listingBounds);
        Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints = listingInputs.filterHints();
        Map<ExternalSourceSpec, FolderRangePredicate> folderRanges = listingInputs.folderRanges();

        // Always non-null (empty when no ungrouped aggregate is present). A non-null set switches the
        // resolver to selective eager stats: only the listed specs read every file's footer at
        // planning time; the rest defer (see ExternalStatsRequirementExtractor).
        Set<ExternalSourceSpec> specsRequiringStats = ExternalStatsRequirementExtractor.specsRequiringEagerStats(plan);

        // Always non-null (empty when every relation is read for its rows). A spec in this set is one whose rows
        // the query all discards, so its resolution owes a schema and nothing else and may stop listing as soon
        // as it has one. What "having one" means is the dataset's business, not the query's: see
        // ExternalSourceResolver#listingExtentsFor.
        Set<ExternalSourceSpec> specsReadingNoRows = SchemaDiscoveryPathExtractor.specsReadingNoRows(plan);

        externalSourceResolver.resolve(
            specs,
            filterHints.isEmpty() ? null : filterHints,
            declaredMappings.isEmpty() ? null : declaredMappings,
            specsRequiringStats,
            specsReadingNoRows,
            folderRanges.isEmpty() ? null : folderRanges,
            listener.map(result::withExternalSourceResolution)
        );
    }

    /**
     * Map from table path to the dataset's user-declared schema, for the {@code UnresolvedExternalRelation} nodes
     * that carry one ({@code FROM <dataset>} where the dataset declared a mapping). Paths without a declared
     * schema are absent — the resolver infers them as before.
     *
     * <p>Still keyed by path while resolution is keyed by spec, so two datasets over one resource with differing
     * mappings cannot be told apart here and are refused. That is a limitation of this method and not a property of
     * the resolution it feeds: those two datasets are two specs and would resolve separately if they got that far.
     */
    // package-private for testing
    static Map<String, DatasetMapping> extractDeclaredMappings(LogicalPlan plan) {
        Map<String, DatasetMapping> declaredMappings = new HashMap<>();
        Set<String> unmappedPaths = new HashSet<>();
        plan.forEachUp(UnresolvedExternalRelation.class, p -> {
            if (p.tablePath() instanceof Literal literal && literal.value() != null) {
                String path = BytesRefs.toString(literal.value());
                if (p.mapping() != null) {
                    DatasetMapping previous = declaredMappings.putIfAbsent(path, p.mapping());
                    if (previous != null && previous.equals(p.mapping()) == false) {
                        throw new IllegalArgumentException(
                            "resource [" + path + "] is read through datasets with different declared mappings in one query"
                        );
                    }
                } else {
                    unmappedPaths.add(path);
                }
            }
        });
        for (String path : unmappedPaths) {
            if (declaredMappings.containsKey(path)) {
                throw new IllegalArgumentException("resource [" + path + "] is read both with and without a declared mapping in one query");
            }
        }
        return declaredMappings;
    }

    /** Per-spec listing hints and folder ranges, the two inputs that depend on a spec's own {@code partition_spec}. */
    private record ListingInputs(
        Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        Map<ExternalSourceSpec, FolderRangePredicate> folderRanges
    ) {}

    /**
     * Projects the query's partition-filter hints through each spec's own {@code partition_spec}, and takes the
     * folder range before that projection drops {@code @timestamp}.
     * <p>
     * Computed for each spec, because keying by resource would narrow one spec's listing by the other's. The
     * extractor's hints stay per path, intersected across occurrences, so one value is right for every spec over it.
     */
    private static ListingInputs listingInputsPerSpec(
        List<ExternalSourceSpec> specs,
        LogicalPlan listingPlan,
        @Nullable QueryDslTimestampBoundsExtractor.TimestampBounds listingBounds
    ) {
        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> hintsByPath = PartitionFilterHintExtractor.extract(listingPlan);
        Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints = new HashMap<>();
        Map<ExternalSourceSpec, FolderRangePredicate> folderRanges = new HashMap<>();
        for (ExternalSourceSpec spec : specs) {
            PartitionSpec partitionSpec = PartitionSpec.fromConfig(spec.config());
            // Applied even with no hints for this path: a spec binding @timestamp earns the request's bounds with no
            // WHERE in the query at all.
            List<PartitionFilterHintExtractor.PartitionFilterHint> hints = partitionSpec.withTimestampBounds(
                hintsByPath.get(spec.path()),
                listingBounds == null ? null : listingBounds.start(),
                listingBounds == null ? null : listingBounds.end()
            );
            if (hints == null) {
                continue;
            }
            // Taken before projectListingHints drops @timestamp: unbounded listings are reused as the scan set, so
            // without this a one-sided filter does not prune.
            FolderRangePredicate folderRange = partitionSpec.folderRangePredicate(hints);
            if (folderRange != null) {
                folderRanges.put(spec, folderRange);
            }
            filterHints.put(spec, partitionSpec.projectListingHints(hints));
        }
        return new ListingInputs(filterHints, folderRanges);
    }

    /**
     * One spec per distinct read, in plan order. Equal specs collapse, which is what makes a resource reached twice
     * through one plan resolve once.
     */
    // package-private for testing
    static List<ExternalSourceSpec> extractExternalSourceSpecs(LogicalPlan plan) {
        Set<ExternalSourceSpec> specs = new LinkedHashSet<>();
        plan.forEachUp(UnresolvedExternalRelation.class, p -> specs.add(ExternalSourceSpec.of(p)));
        return List.copyOf(specs);
    }

    private void skipClusterOrError(String clusterAlias, EsqlExecutionInfo executionInfo, String message) {
        skipClusterOrError(clusterAlias, executionInfo, new VerificationException(message));
    }

    private void skipClusterOrError(String clusterAlias, EsqlExecutionInfo executionInfo, ElasticsearchException error) {
        // If we can, skip the cluster and mark it as such
        if (executionInfo.shouldSkipOnFailure(clusterAlias)) {
            EsqlCCSUtils.markClusterWithFinalStateAndNoShards(executionInfo, clusterAlias, EsqlExecutionInfo.Cluster.Status.SKIPPED, error);
        } else {
            throw error;
        }
    }

    /**
     * Receive and process lookup index resolutions from resolveAsMergedMapping.
     * This processes the lookup index data for a single index, updates and returns the {@link PreAnalysisResult} result
     */
    private PreAnalysisResult receiveLookupIndexResolution(
        PreAnalysisResult result,
        Set<String> lookupIndexScope,
        String index,
        EsqlExecutionInfo executionInfo,
        IndexResolution lookupIndexResolution
    ) {
        EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, lookupIndexResolution.failures());
        if (lookupIndexResolution.isValid() == false) {
            // If the index resolution is invalid, don't bother with the rest of the analysis
            return result.addLookupIndexResolution(index, lookupIndexResolution);
        }
        if (executionInfo.getClusters().isEmpty() || executionInfo.isCrossClusterSearch() == false) {
            // Local only case, still do some checks, since we moved analysis checks here
            if (lookupIndexResolution.get().indexProperties().isEmpty()) {
                // This is not OK, but we proceed with it as we do with invalid resolution, and it will fail on the verification
                // because lookup field will be missing.
                return result.addLookupIndexResolution(index, lookupIndexResolution);
            }
        } else if (lookupIndexResolution.get().indexProperties().isEmpty() && lookupIndexResolution.resolvedIndices().isEmpty() == false) {
            // This is a weird situation - we have empty index list but non-empty resolution. This is likely because IndexResolver
            // got an empty map and pretends to have an empty resolution. This means this query will fail, since lookup fields will not
            // match, but here we can pretend it's ok to pass it on to the verifier and generate a correct error message.
            // Note this only happens if the map is completely empty, which means it's going to error out anyway, since we should have
            // at least the key field there.
            return result.addLookupIndexResolution(index, lookupIndexResolution);
        }

        // Collect resolved clusters from the index resolution, verify that each cluster has a single resolution for the lookup index
        Map<String, String> clustersWithResolvedIndices = new HashMap<>(lookupIndexResolution.resolvedIndices().size());
        for (var entry : lookupIndexResolution.get().indexProperties().entrySet()) {
            var indexName = entry.getKey();
            var indexMode = entry.getValue().indexMode();
            String clusterAlias = RemoteClusterAware.splitIndexName(indexName).getClusterGroupingKey();
            // Check that all indices are in lookup mode
            if (indexMode != IndexMode.LOOKUP) {
                skipClusterOrError(
                    clusterAlias,
                    executionInfo,
                    "Lookup Join requires a single lookup mode index; ["
                        + index
                        + "] resolves to ["
                        + indexName
                        + "] in ["
                        + indexMode
                        + "] mode "
                        + EsqlCCSUtils.inClusterName(clusterAlias)
                );
            }
            // Each cluster should have only one resolution for the lookup index
            if (clustersWithResolvedIndices.containsKey(clusterAlias)) {
                skipClusterOrError(
                    clusterAlias,
                    executionInfo,
                    "Lookup Join requires a single lookup mode index; ["
                        + index
                        + "] resolves to multiple indices "
                        + EsqlCCSUtils.inClusterName(clusterAlias)
                );
            } else {
                clustersWithResolvedIndices.put(clusterAlias, indexName);
            }
        }

        // These are clusters that are still in the running, we need to have the index on all of them
        // Verify that all active clusters have the lookup index resolved
        for (var clusterAlias : lookupIndexScope) {
            if (clustersWithResolvedIndices.containsKey(clusterAlias) == false) {
                // Missing cluster resolution
                skipClusterOrError(clusterAlias, executionInfo, findFailure(lookupIndexResolution.failures(), index, clusterAlias));
            }
        }

        return result.addLookupIndexResolution(
            index,
            checkSingleIndex(index, executionInfo, lookupIndexResolution, clustersWithResolvedIndices.values())
        );
    }

    private ElasticsearchException findFailure(Map<String, List<FieldCapabilitiesFailure>> failures, String index, String clusterAlias) {
        if (failures.containsKey(clusterAlias)) {
            var exc = failures.get(clusterAlias).stream().findFirst().map(FieldCapabilitiesFailure::getException);
            if (exc.isPresent()) {
                return new VerificationException(
                    "lookup failed " + EsqlCCSUtils.inClusterName(clusterAlias) + " for index [" + index + "]",
                    ExceptionsHelper.unwrapCause(exc.get())
                );
            }
        }
        return new VerificationException("lookup index [" + index + "] is not available " + EsqlCCSUtils.inClusterName(clusterAlias));
    }

    /**
     * Check whether the lookup index resolves to a single concrete index on all clusters or not.
     * If it's a single index, we are compatible with old pre-9.2 LOOKUP JOIN code and just need to send the same resolution as we did.
     * If there are multiple index names (e.g. due to aliases) then pre-9.2 clusters won't be able to handle it so we need to skip them.
     *
     * @return An updated `IndexResolution` object if the index resolves to a single concrete index,
     * or the original `lookupIndexResolution` if no changes are needed.
     */
    private IndexResolution checkSingleIndex(
        String index,
        EsqlExecutionInfo executionInfo,
        IndexResolution lookupIndexResolution,
        Collection<String> indexNames
    ) {
        // If all indices resolve to the same name, we can use that for BWC
        // Older clusters only can handle one name in LOOKUP JOIN
        var localIndexNames = indexNames.stream().map(n -> RemoteClusterAware.splitIndexName(n).indexExpression()).collect(toSet());
        if (localIndexNames.size() == 1) {
            String indexName = localIndexNames.iterator().next();
            EsIndex newIndex = new EsIndex(
                index,
                lookupIndexResolution.get().mapping(),
                Map.of(indexName, new IndexProperties(IndexMode.LOOKUP, 0)),
                lookupIndexResolution.get().originalIndices(),
                lookupIndexResolution.get().concreteIndices(),
                lookupIndexResolution.get().fieldSemantics()
            );
            return IndexResolution.valid(newIndex, newIndex.concreteQualifiedIndices(), lookupIndexResolution.failures());
        }
        // validate remotes to be able to handle multiple indices in LOOKUP JOIN
        validateRemoteVersions(executionInfo);
        return lookupIndexResolution;
    }

    /**
     * Older clusters can only handle one name in LOCAL JOIN - verify that all the remotes involved
     * are recent enough to be able to handle multiple indices.
     * This is only checked if there are actually multiple indices, which happens when remotes have a different
     * concrete indices aliased to the same index name.
     */
    private void validateRemoteVersions(EsqlExecutionInfo executionInfo) {
        executionInfo.getRunningClusterAliases().forEach(clusterAlias -> {
            if (clusterAlias.equals(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) == false) {
                // No need to check local, obviously
                var connection = remoteClusterService.getConnection(clusterAlias);
                if (connection != null && connection.getTransportVersion().supports(LOOKUP_JOIN_CCS) == false) {
                    skipClusterOrError(
                        clusterAlias,
                        executionInfo,
                        "remote cluster ["
                            + clusterAlias
                            + "] has version ["
                            + connection.getTransportVersion()
                            + "] that does not support multiple indices in LOOKUP JOIN, skipping"
                    );
                }
            }
        });
    }

    /**
     * The index patterns that are only reachable inside a view branch, and so must not have the request filter applied when their
     * mappings are resolved.
     *
     * <p>The filter is handed to field-caps as an {@code index_filter}, which prunes indices whose shards cannot match it. That is a
     * sound optimization for a pattern the user named directly — correctness there comes from the Lucene filter on the fragment, not
     * from this pruning. It is <em>not</em> sound for a view's own sources, because the filter belongs on the view's
     * <em>output</em>: a view that computes or overwrites the filtered field produces output values that differ from the raw indexed
     * ones, so pruning on the raw values discards sources whose rows the filter should have kept. When that prunes every source the
     * query fails and {@code analyzeWithRetry} recovers by retrying unfiltered; when it prunes only some, nothing fails and the plan
     * is left referencing a pruned index, surfacing as an {@code UnresolvedException} during canonicalization.
     *
     * <p>Patterns are compared by pattern string ({@link IndexPattern#equals}), which is also how {@code PreAnalyzer} keys them. A
     * pattern used both inside a view and directly by the query therefore counts as view-internal: it loses the pruning
     * optimization, which is the safe direction.
     */
    private static Set<IndexPattern> viewInternalIndexPatterns(LogicalPlan plan) {
        Set<IndexPattern> patterns = new HashSet<>();
        plan.forEachDown(BranchPlan.class, vua -> {
            for (Map.Entry<String, LogicalPlan> branch : vua.namedSubqueries().entrySet()) {
                if (vua.isViewBranch(branch.getKey())) {
                    branch.getValue().forEachDown(UnresolvedRelation.class, ur -> patterns.add(ur.indexPattern()));
                }
            }
        });
        return patterns;
    }

    static LogicalPlan scopeEqlIndexPatterns(
        LogicalPlan plan,
        @Nullable QueryBuilder requestFilter,
        Set<IndexPattern> queryTimeFilteredPatterns
    ) {
        if (requestFilter == null && queryTimeFilteredPatterns.isEmpty()) {
            return plan;
        }
        if (plan.anyMatch(UnresolvedEqlRelation.class::isInstance) == false) {
            return plan;
        }
        return plan.transformUp(
            UnresolvedEqlRelation.class,
            r -> requestFilter != null || queryTimeFilteredPatterns.contains(r.indexPattern())
                ? r.withIndexPattern(r.indexPattern().forEqlSource())
                : r
        );
    }

    @Nullable
    static QueryBuilder fieldCapsFilter(
        IndexPattern pattern,
        Set<IndexPattern> viewInternalPatterns,
        @Nullable QueryBuilder requestFilter
    ) {
        // A pattern reachable only inside a view branch must not be pruned by the request filter, and neither must an EQL source, which
        // applies the filter in its own searches or at its view's output.
        return pattern.isEqlSource() || viewInternalPatterns.contains(pattern) ? null : requestFilter;
    }

    static LogicalPlan applyRequestFilterToEqlSources(
        LogicalPlan analyzed,
        @Nullable QueryBuilder requestFilter,
        TransportVersion minimumVersion
    ) {
        if (requestFilter == null || analyzed.anyMatch(EqlRelation.class::isInstance) == false) {
            return analyzed;
        }
        // An EQL source inside a view is left to the view-output filter, under the same gate as view fragments in
        // integrateEsFilterIntoFragment.
        LogicalPlan stamped = ViewRequestFilterRewriter.supportsRewrite(minimumVersion)
            ? ViewUtils.transformUpOutsideViews(analyzed, EqlRelation.class, r -> r.withRequestFilter(requestFilter))
            : analyzed.transformUp(EqlRelation.class, r -> r.withRequestFilter(requestFilter));
        if (stamped != analyzed) {
            stamped.forEachDown(LogicalPlan.class, LogicalPlan::setAnalyzed);
        }
        return stamped;
    }

    /**
     * Scopes the index pattern of every relation inside a view body to that view (see {@link IndexPattern#insideView}), when
     * unmapped fields are loaded anywhere in the query — by the caller's setting or by a view definition's own {@code SET}. A view
     * is a virtual index with no {@code _source} of its own, so its relations resolve under the view's own {@code unmapped_fields}
     * (its definition's {@code SET}, or {@code DEFAULT} without one), never the caller's. Resolutions are keyed by index pattern,
     * so a pattern named by scopes that resolve differently needs a distinct pattern per scope; otherwise they would share one
     * resolution.
     * <p>
     * View bodies are found by their position, as the view branches of a {@link BranchPlan}. They are kept while any relevant
     * setting is active, see {@link ViewBoundaryPreservation#KEEP_VIEW_IDENTITY}. A nested view branch (present when its parent
     * view's own settings required nested identity) is its own scope, governed by its own definition.
     */
    private static LogicalPlan scopeIndexPatternsInViews(
        LogicalPlan plan,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings
    ) {
        if (unmappedResolution.loadsUnmappedFields() == false
            && viewSettings.values().stream().noneMatch(s -> s.unmappedFields().loadsUnmappedFields())) {
            return plan;
        }
        return scopeIndexPatterns(plan, null, viewSettings);
    }

    /**
     * The recursion of {@link #scopeIndexPatternsInViews}: {@code viewLoadsUnmapped} is {@code null} in the caller's own
     * territory and carries the owning view's loading mode inside a view branch.
     */
    private static LogicalPlan scopeIndexPatterns(
        LogicalPlan plan,
        @Nullable Boolean viewLoadsUnmapped,
        Map<String, ViewQuerySettings> viewSettings
    ) {
        if (plan instanceof UnresolvedRelation ur) {
            return viewLoadsUnmapped == null ? ur : ur.withIndexPattern(ur.indexPattern().insideView(viewLoadsUnmapped));
        }
        List<LogicalPlan> children = plan.children();
        List<LogicalPlan> newChildren = new ArrayList<>(children.size());
        boolean changed = false;
        for (int i = 0; i < children.size(); i++) {
            LogicalPlan child = children.get(i);
            Boolean childScope = viewLoadsUnmapped;
            if (plan instanceof BranchPlan branchPlan && branchPlan.isViewBranch(i)) {
                childScope = ViewQuerySettings.forView(branchPlan.branchIdentity(i).settingsViewName(), viewSettings)
                    .unmappedFields()
                    .loadsUnmappedFields();
            }
            LogicalPlan newChild = scopeIndexPatterns(child, childScope, viewSettings);
            changed |= newChild != child;
            newChildren.add(newChild);
        }
        return changed ? plan.replaceChildren(newChildren) : plan;
    }

    /**
     * Perform a field caps request for each index pattern and determine the minimum transport version of all clusters with matching
     * indices.
     */
    private void preAnalyzeMainIndices(
        PreAnalyzer.PreAnalysis preAnalysis,
        Configuration configuration,
        EsqlExecutionInfo executionInfo,
        boolean trackUnmappedFieldIndices,
        @Nullable IndexResolver.NamedFields namedFields,
        PreAnalysisResult result,
        QueryBuilder requestFilter,
        Map<IndexPattern, QueryBuilder> queryTimeFilters,
        Set<IndexPattern> viewInternalPatterns,
        ActionListener<PreAnalysisResult> listener
    ) {
        assert ThreadPool.assertCurrentThreadPool(
            ThreadPool.Names.SEARCH,
            ThreadPool.Names.SEARCH_COORDINATION,
            ThreadPool.Names.SYSTEM_READ,
            // On analyzer retry (analyzeWithRetry -> resolveIndicesAndAnalyze) this may be re-entered on the external
            // blob-store pool, the thread the external source resolver continued on.
            EsqlPlugin.externalBlobStorePool()
        );
        assert planningCpu.isMeteringCurrentThread() : "preAnalyzeMainIndices reached on an unmetered thread";
        if (crossProjectModeDecider.crossProjectEnabled() == false) {
            EsqlCCSUtils.initCrossClusterState(
                indicesExpressionGrouper,
                verifier.licenseState(),
                preAnalysis.indexes().keySet(),
                executionInfo
            );
            // The main index pattern dictates on which nodes the query can be executed,
            // so we use the minimum transport version from this field caps request.
            forAll(
                preAnalysis.indexes().entrySet().iterator(),
                result,
                (e, r, l) -> preAnalyzeMainIndices(
                    e.getKey(),
                    e.getValue(),
                    preAnalysis,
                    executionInfo,
                    // A view body resolves under its own definition's unmapped_fields (DEFAULT without a SET), never the
                    // caller's: a view is a virtual index with no _source of its own to load from.
                    e.getKey().isInsideView() ? e.getKey().viewLoadsUnmappedFields() : trackUnmappedFieldIndices,
                    namedFields,
                    r,
                    indexFilter(fieldCapsFilter(e.getKey(), viewInternalPatterns, requestFilter), queryTimeFilters.get(e.getKey())),
                    l
                ),
                listener
            );
        } else {
            // Strict pass first: resolves the user-typed UnresolvedRelation patterns and initialises
            // cross-cluster state. After it completes we run the lenient pass over any
            // ViewShadowRelation patterns (CPS-only) so their results land in
            // result.optionalLinkedResolution() — empty iterator → no-op when there are no shadows.
            Consumer<TargetProjects> routingInfoCapture = getRoutingInfoCapture(executionInfo);
            forAll(
                preAnalysis.indexes().entrySet().iterator(),
                result,
                (e, r, l) -> preAnalyzeFlatMainIndices(
                    e.getKey(),
                    e.getValue(),
                    QuerySettings.PROJECT_ROUTING.get(configuration.resolvedSettings()),
                    preAnalysis,
                    executionInfo,
                    // A view body resolves under its own definition's unmapped_fields (DEFAULT without a SET), never the
                    // caller's: a view is a virtual index with no _source of its own to load from.
                    e.getKey().isInsideView() ? e.getKey().viewLoadsUnmappedFields() : trackUnmappedFieldIndices,
                    namedFields,
                    r,
                    indexFilter(fieldCapsFilter(e.getKey(), viewInternalPatterns, requestFilter), queryTimeFilters.get(e.getKey())),
                    routingInfoCapture,
                    l
                ),
                listener.delegateFailureAndWrap(
                    (l, strictResult) -> forAll(
                        preAnalysis.linkedIndices().iterator(),
                        strictResult,
                        (sp, r, ll) -> preAnalyzeLinkedIndices(
                            sp,
                            QuerySettings.PROJECT_ROUTING.get(configuration.resolvedSettings()),
                            preAnalysis,
                            executionInfo,
                            trackUnmappedFieldIndices,
                            namedFields,
                            r,
                            requestFilter,
                            ll
                        ),
                        l
                    )
                )
            );
        }
    }

    private static Consumer<TargetProjects> getRoutingInfoCapture(EsqlExecutionInfo executionInfo) {
        // Capture routing info from the first successful field-caps round only. Multiple index patterns
        // in the FROM clause each trigger a separate resolveFlatIndicesVersioned call; all share the
        // same project_routing expression so only the first result is needed.
        Holder<Boolean> routingCaptured = new Holder<>(false);
        return tp -> {
            if (routingCaptured.get() == false) {
                routingCaptured.set(true);
                executionInfo.setProjectRoutingInfo(tp.projectRoutingRequestInfo(), tp.hasLinkedProjects());
            }
        };
    }

    private void preAnalyzeMainIndices(
        IndexPattern indexPattern,
        IndexMode indexMode,
        PreAnalyzer.PreAnalysis preAnalysis,
        EsqlExecutionInfo executionInfo,
        boolean trackUnmappedFieldIndices,
        @Nullable IndexResolver.NamedFields namedFields,
        PreAnalysisResult result,
        QueryBuilder requestFilter,
        ActionListener<PreAnalysisResult> listener
    ) {
        assert requestFilter == null || preAnalysis.eqlPatterns().contains(indexPattern) == false
            : "the pattern of an EQL source must be resolved unfiltered [" + indexPattern + "]";
        if (executionInfo.clusterAliases().isEmpty()) {
            // return empty resolution if the expression is pure CCS and resolved no remote clusters (like no-such-cluster*:index)
            listener.onResponse(result.withIndices(indexPattern, IndexResolution.empty(indexPattern.indexPattern())));
        } else {
            executionInfo.queryProfile().incFieldCapsCalls();
            // Retain the merged field-caps only for a local, unfiltered, full-mapping EQL pattern, so the EQL delegate
            // reuses it instead of re-resolving. Any other case (non-EQL, filtered, remote, narrowed) falls back.
            // Known boundary: ES|QL resolves with a "-nested" filter, so a reused response omits nested fields — an EQL
            // query referencing a nested field resolves it as absent under reuse where self-resolution would reject it.
            // Nested fields are not a supported EQL target, so this is a documented limitation, not a wrong answer.
            Consumer<FieldCapabilitiesResponse> mergedCapsSink = shouldRetainEqlFieldCaps(indexPattern, preAnalysis, requestFilter, result)
                ? caps -> result.eqlFieldCaps().put(indexPattern, caps)
                : null;
            indexResolver.resolveMainIndicesVersioned(
                indexPattern.indexPattern(),
                result.fieldNames,
                createQueryFilter(indexMode, requestFilter),
                includeAllDimensions(indexMode, preAnalysis),
                result.nestedScope(),
                // TODO: In case of subqueries, the different main index resolutions don't know about each other's minimum version.
                // This is bad because `FROM (FROM remote1:*) (FROM remote2:*)` can have different minimum versions
                // while resolving each subquery's main index pattern. We'll determine the correct overall minimum transport version
                // in the end because we keep updating the PreAnalysisResult after each resolution; but the EsIndex objects may be
                // inconsistent with this version:
                // The main index pattern from a subquery that we resolve first may have a higher min version in the field caps response
                // than an index pattern that we resolve later.
                // Thus, the EsIndex for `FROM remote1:*` may contain data types that aren't supported on the overall minimum version
                // if we only find out that the overall version is actually lower when resolving `FROM remote2:*`.
                result.minimumTransportVersion(),
                preAnalysis.useAggregateMetricDoubleWhenNotSupported(),
                preAnalysis.useDenseVectorWhenNotSupported(),
                preAnalysis.hasTimeSeriesAggregation(),
                preAnalysis.needsAnalyzerGroups(),
                preAnalysis.needsFieldSemantics(),
                trackUnmappedFieldIndices,
                namedFields,
                indicesExpressionGrouper,
                mergedCapsSink,
                planningCpu.meteredCpu(listener.delegateFailureAndWrap((l, indexResolution) -> {
                    EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, indexResolution.inner().failures());
                    maybeRetryConcreteTimeSeriesResolution(indexPattern, indexMode, result, indexResolution, l, retryListener -> {
                        executionInfo.queryProfile().incFieldCapsCalls();
                        indexResolver.resolveMainIndicesVersioned(
                            indexPattern.indexPattern(),
                            result.fieldNames,
                            requestFilter,
                            false,
                            result.nestedScope(),
                            indexResolution.minimumVersion(),
                            preAnalysis.useAggregateMetricDoubleWhenNotSupported(),
                            preAnalysis.useDenseVectorWhenNotSupported(),
                            false,
                            preAnalysis.needsAnalyzerGroups(),
                            preAnalysis.needsFieldSemantics(),
                            trackUnmappedFieldIndices,
                            namedFields,
                            indicesExpressionGrouper,
                            mergedCapsSink,
                            planningCpu.meteredCpu(retryListener)
                        );
                    });
                }))
            );
        }
    }

    /**
     * Whether to retain the merged field-caps of this pattern for reuse by the EQL delegate. Only for a pattern that is
     * an EQL source, unfiltered (a filter narrows the index set), resolving the full mapping (ALL_FIELDS), and local
     * (CCS is handled by the EQL engine's own cross-cluster support). Any other case falls back to the EQL engine's
     * own field-caps resolution — never a wrong schema.
     */
    private static boolean shouldRetainEqlFieldCaps(
        IndexPattern indexPattern,
        PreAnalyzer.PreAnalysis preAnalysis,
        QueryBuilder requestFilter,
        PreAnalysisResult result
    ) {
        if (preAnalysis.eqlPatterns().contains(indexPattern) == false || requestFilter != null) {
            return false;
        }
        if (result.fieldNames().equals(IndexResolver.ALL_FIELDS) == false) {
            return false;
        }
        for (String part : Strings.splitStringByCommaToArray(indexPattern.indexPattern())) {
            if (RemoteClusterAware.isRemoteIndexName(part)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Performs the field caps request for the exemplar data streams of a query run with {@code SET exemplars=true}. Their names are
     * derived from the concrete indices resolved for its time series relations (see {@link ExemplarsRewriter#exemplarIndexPattern}), so
     * this has to run after the main index patterns are resolved. Nothing is resolved when no {@code metrics-*} exemplar target can be
     * derived.
     */
    private void preAnalyzeExemplarIndices(
        PreAnalyzer.PreAnalysis preAnalysis,
        EsqlExecutionInfo executionInfo,
        PreAnalysisResult result,
        QueryBuilder requestFilter,
        ActionListener<PreAnalysisResult> listener
    ) {
        List<IndexResolution> metricsResolutions = new ArrayList<>();
        preAnalysis.indexes().forEach((indexPattern, indexMode) -> {
            if (indexMode == IndexMode.TIME_SERIES) {
                metricsResolutions.add(result.indexResolution().get(indexPattern));
            }
        });
        String exemplarIndexPattern = ExemplarsRewriter.exemplarIndexPattern(metricsResolutions);
        if (exemplarIndexPattern == null) {
            listener.onResponse(result);
            return;
        }
        executionInfo.queryProfile().incFieldCapsCalls();
        indexResolver.resolveExemplarDataStreamsVersioned(
            exemplarIndexPattern,
            requestFilter,
            result.minimumTransportVersion(),
            listener.delegateFailureAndWrap((l, indexResolution) -> {
                EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, indexResolution.inner().failures());
                l.onResponse(
                    result.withExemplarsResolution(indexResolution.inner()).withMinimumTransportVersion(indexResolution.minimumVersion())
                );
            })
        );
    }

    /**
     * This performs field caps resolutions for linkedIndexPatterns
     * in order to resolve optional and required linked indices shadowed by local views.
     */
    private void preAnalyzeLinkedIndices(
        LinkedIndexPattern linkedIndexPattern,
        String projectRouting,
        PreAnalyzer.PreAnalysis preAnalysis,
        EsqlExecutionInfo executionInfo,
        boolean trackUnmappedFieldIndices,
        @Nullable IndexResolver.NamedFields namedFields,
        PreAnalysisResult result,
        QueryBuilder requestFilter,
        ActionListener<PreAnalysisResult> listener
    ) {
        executionInfo.queryProfile().incFieldCapsCalls();
        indexResolver.resolveFlatIndicesVersioned(
            linkedIndexPattern.kind() == LinkedIndexPattern.Kind.OPTIONAL,
            linkedIndexPattern.pattern().indexPattern(),
            projectRouting,
            result.fieldNames,
            createQueryFilter(IndexMode.STANDARD, requestFilter),
            false /* not time-series — shadows are always STANDARD */,
            result.nestedScope(),
            result.minimumTransportVersion(),
            preAnalysis.useAggregateMetricDoubleWhenNotSupported(),
            preAnalysis.useDenseVectorWhenNotSupported(),
            preAnalysis.hasTimeSeriesAggregation(),
            preAnalysis.needsAnalyzerGroups(),
            preAnalysis.needsFieldSemantics(),
            trackUnmappedFieldIndices,
            namedFields,
            null,
            result.indexViewOrigins(),
            planningCpu.meteredCpu(listener.delegateFailureAndWrap((l, indexResolution) -> {
                EsqlCCSUtils.initCrossClusterState(indexResolution.inner(), executionInfo);
                EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, indexResolution.inner().failures());
                EsqlCCSUtils.validateCcsLicense(verifier.licenseState(), executionInfo);
                // TODO count distinct linked projects
                l.onResponse(result.withWithLinkedIndices(linkedIndexPattern, indexResolution.inner()));
            }))
        );
    }

    private void preAnalyzeFlatMainIndices(
        IndexPattern indexPattern,
        IndexMode indexMode,
        String projectRouting,
        PreAnalyzer.PreAnalysis preAnalysis,
        EsqlExecutionInfo executionInfo,
        boolean trackUnmappedFieldIndices,
        @Nullable IndexResolver.NamedFields namedFields,
        PreAnalysisResult result,
        QueryBuilder requestFilter,
        @Nullable Consumer<TargetProjects> routingInfoCapture,
        ActionListener<PreAnalysisResult> listener
    ) {
        assert requestFilter == null || preAnalysis.eqlPatterns().contains(indexPattern) == false
            : "the pattern of an EQL source must be resolved unfiltered [" + indexPattern + "]";
        executionInfo.queryProfile().incFieldCapsCalls();
        indexResolver.resolveFlatIndicesVersioned(
            false /* lenient */,
            indexPattern.indexPattern(),
            projectRouting,
            result.fieldNames,
            createQueryFilter(indexMode, requestFilter),
            includeAllDimensions(indexMode, preAnalysis),
            result.nestedScope(),
            // TODO: Same problem with subqueries as preAnalyzeMainIndices, see above.
            result.minimumTransportVersion(),
            preAnalysis.useAggregateMetricDoubleWhenNotSupported(),
            preAnalysis.useDenseVectorWhenNotSupported(),
            preAnalysis.hasTimeSeriesAggregation(),
            preAnalysis.needsAnalyzerGroups(),
            preAnalysis.needsFieldSemantics(),
            trackUnmappedFieldIndices,
            namedFields,
            routingInfoCapture,
            result.indexViewOrigins(),
            planningCpu.meteredCpu(ActionListener.wrap(indexResolution -> {
                EsqlCCSUtils.initCrossClusterState(indexResolution.inner(), executionInfo);
                EsqlCCSUtils.updateExecutionInfoWithUnavailableClusters(executionInfo, indexResolution.inner().failures());
                EsqlCCSUtils.validateCcsLicense(verifier.licenseState(), executionInfo);
                planTelemetry.linkedProjectsCount(executionInfo.clusterInfo.size());
                maybeRetryConcreteTimeSeriesResolution(indexPattern, indexMode, result, indexResolution, listener, retryListener -> {
                    executionInfo.queryProfile().incFieldCapsCalls();
                    indexResolver.resolveFlatIndicesVersioned(
                        false /* lenient */,
                        indexPattern.indexPattern(),
                        projectRouting,
                        result.fieldNames,
                        requestFilter,
                        false,
                        result.nestedScope(),
                        indexResolution.minimumVersion(),
                        preAnalysis.useAggregateMetricDoubleWhenNotSupported(),
                        preAnalysis.useDenseVectorWhenNotSupported(),
                        false,
                        preAnalysis.needsAnalyzerGroups(),
                        preAnalysis.needsFieldSemantics(),
                        trackUnmappedFieldIndices,
                        namedFields,
                        null,
                        result.indexViewOrigins(),
                        planningCpu.meteredCpu(retryListener)
                    );
                });
            }, e -> {
                if (e instanceof ConnectTransportException cte && cte.getMessage().startsWith("Unable to connect to")) {
                    executionInfo.initCluster(
                        cte.getMessage().substring(cte.getMessage().lastIndexOf("[") + 1, cte.getMessage().lastIndexOf(']')),
                        EsqlExecutionInfo.ORIGIN_CLUSTER_NAME_REPRESENTATION,
                        indexPattern.indexPattern()
                    );
                }
                listener.onFailure(e);
            }))
        );
    }

    /**
     * Whether to ask field caps for every time-series dimension of the index on top of the fields the query names. See
     * {@link PreAnalyzer.PreAnalysis#requiresAllDimensionFields()} for who needs this and what it costs.
     */
    private static boolean includeAllDimensions(IndexMode indexMode, PreAnalyzer.PreAnalysis preAnalysis) {
        return indexMode.isTsdb() && preAnalysis.requiresAllDimensionFields();
    }

    /**
     * The filter to resolve an index pattern with: the request filter, narrowed by the time range that the query restricts
     * the pattern to, when it has either.
     */
    private static QueryBuilder indexFilter(@Nullable QueryBuilder requestFilter, @Nullable QueryBuilder queryTimeFilter) {
        if (queryTimeFilter == null) {
            return requestFilter;
        }
        return requestFilter == null ? queryTimeFilter : new BoolQueryBuilder().filter(requestFilter).filter(queryTimeFilter);
    }

    private static QueryBuilder createQueryFilter(IndexMode indexMode, QueryBuilder requestFilter) {
        return switch (indexMode) {
            case IndexMode.TIME_SERIES -> {
                var indexModeFilter = new TermQueryBuilder(IndexModeFieldMapper.NAME, IndexMode.TIME_SERIES.getName());
                yield requestFilter != null ? new BoolQueryBuilder().filter(requestFilter).filter(indexModeFilter) : indexModeFilter;
            }
            default -> requestFilter;
        };
    }

    // visible for testing
    static boolean shouldRetryConcreteTimeSeriesResolution(IndexMode indexMode, IndexResolution resolution, IndexPattern indexPattern) {
        return indexMode.isTsdb()
            && resolution.isValid()
            && resolution.resolvedIndices().isEmpty()
            && EsqlCCSUtils.concreteIndexRequested(indexPattern.indexPattern());
    }

    // visible for testing
    static IndexResolution refineConcreteTimeSeriesResolution(
        IndexPattern indexPattern,
        IndexResolution originalResolution,
        IndexResolution retryResolution
    ) {
        return resolvedConcreteIndexWithoutTimeSeriesFilter(retryResolution)
            ? IndexResolution.invalid("[" + indexPattern.indexPattern() + "] is not a time series index. Use FROM command instead")
            : originalResolution;
    }

    private static boolean resolvedConcreteIndexWithoutTimeSeriesFilter(IndexResolution retryResolution) {
        return retryResolution.isValid() && retryResolution.resolvedIndices().isEmpty() == false;
    }

    private void maybeRetryConcreteTimeSeriesResolution(
        IndexPattern indexPattern,
        IndexMode indexMode,
        PreAnalysisResult result,
        Versioned<IndexResolution> indexResolution,
        ActionListener<PreAnalysisResult> listener,
        Consumer<ActionListener<Versioned<IndexResolution>>> resolveWithoutModeFilter
    ) {
        IndexResolution originalResolution = indexResolution.inner();
        if (shouldRetryConcreteTimeSeriesResolution(indexMode, originalResolution, indexPattern) == false) {
            listener.onResponse(
                result.withIndices(indexPattern, originalResolution).withMinimumTransportVersion(indexResolution.minimumVersion())
            );
            return;
        }
        resolveWithoutModeFilter.accept(ActionListener.wrap(retryResolution -> {
            IndexResolution finalResolution = refineConcreteTimeSeriesResolution(indexPattern, originalResolution, retryResolution.inner());
            TransportVersion finalMinimumVersion = finalResolution == originalResolution
                ? indexResolution.minimumVersion()
                : retryResolution.minimumVersion();
            listener.onResponse(result.withIndices(indexPattern, finalResolution).withMinimumTransportVersion(finalMinimumVersion));
        }, e -> {
            LOGGER.debug("Retry without TIME_SERIES filter failed for [{}]: {}", indexPattern.indexPattern(), e.getMessage());
            listener.onResponse(
                result.withIndices(indexPattern, originalResolution).withMinimumTransportVersion(indexResolution.minimumVersion())
            );
        }));
    }

    private void analyzeWithRetry(
        LogicalPlan parsed,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings,
        Configuration configuration,
        EsqlExecutionInfo executionInfo,
        String description,
        QueryBuilder requestFilter,
        Map<IndexPattern, QueryBuilder> queryTimeFilters,
        TimestampBounds timestampBounds,
        TimestampBounds listingBounds,
        boolean preserveViewBoundaries,
        PreAnalyzer.PreAnalysis preAnalysis,
        PreAnalysisResult result,
        ActionListener<Versioned<LogicalPlan>> listener
    ) {
        LOGGER.debug("Analyzing the plan ({})", description);
        boolean usedFilter = requestFilter != null || queryTimeFilters.isEmpty() == false;
        if (leftPatternWithoutIndices(queryTimeFilters, result)) {
            // The analysis of a pattern without indices does not fail on its own when unmapped fields are nullified, as they are
            // for PromQL. It would succeed with the columns of no index at all.
            LOGGER.debug("The time range of the query matches no index of a pattern ({})", description);
            // Only the time range goes. The request filter stays, so that the query resolves the indices that it did before
            // queries had a time range to go by.
            retryWithFilter(
                requestFilter,
                parsed,
                unmappedResolution,
                viewSettings,
                configuration,
                executionInfo,
                timestampBounds,
                listingBounds,
                preserveViewBoundaries,
                preAnalysis,
                result,
                listener
            );
            return;
        }
        try {
            if (result.indexResolution.values().stream().anyMatch(IndexResolution::isValid) || usedFilter) {
                // We won't run this check with no filter and no valid indices since this may lead to false positive - missing index report
                // when the resolution result is not valid for a different reason.
                EsqlCCSUtils.updateExecutionInfoWithClustersWithNoMatchingIndices(
                    executionInfo,
                    result.indexResolution.values(),
                    result.linkedResolution.values(),
                    result.indexViewOrigins(),
                    usedFilter
                );
            }
            TimeSpanMarker analysisProfile = executionInfo.queryProfile().analysis();
            analysisProfile.start();
            LogicalPlan plan = analyzedPlan(
                parsed,
                unmappedResolution,
                viewSettings,
                configuration,
                result,
                executionInfo,
                timestampBounds,
                preserveViewBoundaries
            );
            analysisProfile.stop();
            LOGGER.debug("Analyzed plan ({}):\n{}", description, plan);
            PlanJsonLog.debug(PlanJsonLog.Stage.ANALYZED, plan);
            // Analysis succeeded on the first attempt. For unmapped_fields=nullify/load we intentionally do NOT re-resolve without the
            // request filter to recover a field that is mapped only in a filter-pruned index: once the filter prunes an index we keep it
            // gone. Resurrecting it would drop real data from surviving indices and turn working queries into errors. The retry
            // below stays exception-triggered, so it only fires as a last resort to make an otherwise-failing query valid.
            listener.onResponse(new Versioned<>(plan, result.minimumTransportVersion()));
        } catch (VerificationException ve) {
            LOGGER.debug("Analyzing the plan ({}) failed with {}", description, ve.getDetailedMessage());
            if (usedFilter == false) {
                // if the initial request didn't have a filter, then just pass the exception back to the user
                verifier.recordFillNullRejection(ve);
                listener.onFailure(ve);
            } else {
                // Retrying the index resolution with less index filtering. The time range of the query goes first: the request
                // filter alone may keep out an index that brings a conflict to the mapping. That attempt has no time range, so
                // its own failure retries without index filtering.
                retryWithFilter(
                    queryTimeFilters.isEmpty() ? null : requestFilter,
                    parsed,
                    unmappedResolution,
                    viewSettings,
                    configuration,
                    executionInfo,
                    timestampBounds,
                    listingBounds,
                    preserveViewBoundaries,
                    preAnalysis,
                    result,
                    listener
                );
            }
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    /**
     * Whether the time range of the query left one of its index patterns without any index. The indices are then resolved
     * again without the range, so that the query sees the mapping it would have seen without it.
     */
    private static boolean leftPatternWithoutIndices(Map<IndexPattern, QueryBuilder> queryTimeFilters, PreAnalysisResult result) {
        for (IndexPattern pattern : queryTimeFilters.keySet()) {
            IndexResolution resolution = result.indexResolution.get(pattern);
            if (resolution != null && resolution.isValid() && resolution.resolvedIndices().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves the indices again with the given request filter only, {@code null} for no index filtering at all, and analyzes
     * the plan with what they resolve to. The time range of the query is not used again.
     */
    private void retryWithFilter(
        @Nullable QueryBuilder requestFilter,
        LogicalPlan parsed,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings,
        Configuration configuration,
        EsqlExecutionInfo executionInfo,
        TimestampBounds timestampBounds,
        TimestampBounds listingBounds,
        boolean preserveViewBoundaries,
        PreAnalyzer.PreAnalysis preAnalysis,
        PreAnalysisResult result,
        ActionListener<Versioned<LogicalPlan>> listener
    ) {
        executionInfo.clearClusters();
        resolveIndicesAndAnalyze(
            parsed,
            unmappedResolution,
            viewSettings,
            configuration,
            executionInfo,
            requestFilter == null ? "second attempt, without filter" : "second attempt, without the time range of the query",
            requestFilter,
            Map.of(),
            timestampBounds,
            listingBounds,
            preserveViewBoundaries,
            preAnalysis,
            result,
            listener
        );
    }

    private PhysicalPlan logicalPlanToPhysicalPlan(
        LogicalPlan optimizedPlan,
        @Nullable String phase,
        EsqlQueryRequest request,
        PhysicalPlanOptimizer physicalPlanOptimizer,
        PlanTimeProfile planTimeProfile
    ) {
        // Capture the optimized plan before mapping so a failure in physical planning still
        // surfaces it in the failure log.
        planSnapshot = planSnapshot.withOptimized(optimizedPlan);
        PhysicalPlan physicalPlan = optimizedPhysicalPlan(optimizedPlan, phase, physicalPlanOptimizer, planTimeProfile);
        physicalPlan = PlannerUtils.integrateEsFilterIntoFragment(
            physicalPlan,
            request.filter(),
            physicalPlanOptimizer.context().minimumVersion()
        );
        physicalPlan = EstimatesRowSize.estimateRowSize(0, physicalPlan);
        // Overwrite on each call so a failure during subplan execution surfaces the most recent
        // physical plan we built.
        planSnapshot = planSnapshot.withPhysical(physicalPlan);
        return physicalPlan;
    }

    private LogicalPlan analyzedPlan(
        LogicalPlan parsed,
        UnmappedResolution unmappedResolution,
        Map<String, ViewQuerySettings> viewSettings,
        Configuration configuration,
        PreAnalysisResult r,
        EsqlExecutionInfo executionInfo,
        TimestampBounds timestampBounds,
        boolean preserveViewBoundaries
    ) throws Exception {
        List<IndexResolution> indexResolutions = new ArrayList<>(r.indexResolution().values());
        if (r.exemplarsResolution() != null) {
            indexResolutions.add(r.exemplarsResolution());
        }
        handleFieldCapsFailures(configuration.allowPartialResults(), executionInfo, indexResolutions);
        AnalyzerContext analyzerContext = new AnalyzerContext(
            configuration,
            functionRegistry,
            promqlFunctionRegistry,
            analysisRegistry,
            unmappedResolution,
            projectMetadata,
            r,
            timestampBounds,
            resolveIpLocations(parsed),
            preserveViewBoundaries,
            viewSettings,
            flags
        );
        Analyzer analyzer = new Analyzer(analyzerContext, verifier);
        LogicalPlan plan = analyzer.analyze(parsed);
        ExemplarsSettings exemplarsSettings = QuerySettings.EXEMPLARS.get(configuration.resolvedSettings());
        if (exemplarsSettings.enabled()) {
            // The analyzed metrics query is not executed. It is replaced with a query over the resolved exemplar data streams for the
            // metrics it aggregates; that query is analyzed in turn to resolve its fields.
            plan = analyzer.analyze(
                ExemplarsRewriter.exemplarsQuery(plan, r.indexResolution().values(), r.exemplarsResolution(), exemplarsSettings)
            );
        }
        plan.setAnalyzed();
        if (plan instanceof Into into) {
            // authorizeIntoDestinations has resolved the destination, and authorized the caller to write to it, before this runs.
            String target = into.destination();
            rejectDestinationThatIsRead(into, target);
            if (configuration.explainOnly() == false) {
                boolean batchIndexingSupported = ShardBatchIndexer.isBatchIndexingSupported(batchIndexingEnabled, clusterService);
                IntoPageWriter.Factory.requireBatchDestination(batchIndexingSupported, projectMetadata, target);
            }
        }
        if (QuerySettings.COLUMN_METADATA.get(configuration.resolvedSettings())) {
            List<IndexResolution> semanticSources = new ArrayList<>(indexResolutions);
            semanticSources.addAll(r.lookupIndices().values());
            columnDescriptions.putAll(ColumnDescription.collect(plan, semanticSources, configuration.newFoldContext()));
        }
        return plan;
    }

    /**
     * Completes with {@code parsed}, its {@code INTO} destinations resolved to the concrete names they write to, once the caller is
     * allowed to write to each of them. Fails with the denial a bulk would give otherwise. Nothing about a destination is reported
     * before this, so a caller who may not write cannot tell whether it exists.
     * <p>
     * A destination that does not exist is an error, since {@code INTO} does not create indices. Only a caller who was authorized is
     * told so. An {@code EXPLAIN} never writes, so it does not need the destination to exist, and is only authorized.
     * <p>
     * Date math is resolved here, once, and the resolved name replaces the typed one in the plan. The authorization, the planning
     * checks and the writer, on whichever node it runs, then all see one name, instead of each resolving the expression again and
     * possibly to another name across a day boundary. A resolved name resolves to itself.
     */
    // visible for testing
    static void authorizeIntoDestinations(
        IntoDestinationAuthorizer authorizer,
        LogicalPlan parsed,
        ProjectMetadata project,
        boolean requireExisting,
        ActionListener<LogicalPlan> listener
    ) {
        if (parsed.noneMatch(Into.class::isInstance)) {
            listener.onResponse(parsed);
            return;
        }
        // The parser and the verifier allow at most one INTO, as the last command
        LogicalPlan resolved = parsed.transformDown(
            Into.class,
            into -> into.withDestination(IndexNameExpressionResolver.resolveDateMathExpression(into.destination()))
        );
        Into into = resolved.collect(Into.class).getFirst();
        String target = into.destination();
        boolean exists = isWritableDestination(project.getIndicesLookup().get(target));
        authorizer.authorize(target, into.options().collisions().opType(), listener.map(ignored -> {
            // TODO: the design allows a destination that a composable template matches, which the first bulk creates. Let it through
            // here once that is supported, and have the authorizer ask for the privileges that create it.
            if (requireExisting && exists == false) {
                throw new ElasticsearchStatusException("INTO destination [{}] does not exist", RestStatus.NOT_FOUND, target);
            }
            return resolved;
        }));
    }

    /**
     * Whether the name is something that a bulk can write to. The indices lookup also holds views and datasets, which it cannot, and
     * which a caller who may write to such a name is not entitled to know exist, so they count as missing, as an absent name does.
     */
    private static boolean isWritableDestination(@Nullable IndexAbstraction abstraction) {
        if (abstraction == null) {
            return false;
        }
        return switch (abstraction.getType()) {
            case CONCRETE_INDEX, ALIAS, DATA_STREAM -> true;
            case VIEW, DATASET -> false;
        };
    }

    /**
     * A later batch of shards opens its search contexts after an earlier batch may have written, so a query that reads its own
     * destination can read, and write again, the rows it wrote, depending on refreshes and on the order of the shards.
     */
    private void rejectDestinationThatIsRead(Into into, String target) {
        IndexAbstraction destination = projectMetadata.getIndicesLookup().get(target);
        if (destination == null || destination.getWriteIndex() == null) {
            return;
        }
        String writeIndex = destination.getWriteIndex().getName();
        for (EsRelation source : into.child().collect(EsRelation.class)) {
            if (source.concreteQualifiedIndices().contains(writeIndex)) {
                String message = "INTO destination [{}] is also read by the query, through [{}]";
                throw new VerificationException(List.of(Failure.fail(into, message, into.destination(), source.indexPattern())));
            }
        }
    }

    /**
     * A remote cluster that is unavailable and can be skipped leaves no index to resolve, so planning can finish without analysis,
     * and the verification of {@code INTO} never runs. This groups the index patterns as they were written by the cluster they
     * target, as the resolution does, so that a remote that the query excludes, like {@code -remote:*}, is not a remote source.
     * With cross-project search the verification stays the only check.
     */
    @Nullable
    private VerificationException remoteSourceOfInto(LogicalPlan parsed) {
        if (crossProjectModeDecider.crossProjectEnabled()) {
            return null;
        }
        for (Into into : parsed.collect(Into.class)) {
            for (UnresolvedRelation relation : into.child().collect(UnresolvedRelation.class)) {
                String[] patterns = Strings.splitStringByCommaToArray(relation.indexPattern().indexPattern());
                var clusters = indicesExpressionGrouper.groupIndices(IndicesOptions.DEFAULT, patterns, false).keySet();
                if (clusters.stream().anyMatch(cluster -> RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(cluster) == false)) {
                    return new VerificationException(List.of(Failure.fail(into, Into.UNSUPPORTED_SOURCE)));
                }
            }
        }
        return null;
    }

    private LogicalPlan optimizedPlan(LogicalPlan logicalPlan, LogicalPlanOptimizer logicalPlanOptimizer, PlanTimeProfile planTimeProfile) {
        if (logicalPlan.preOptimized() == false) {
            throw new IllegalStateException("Expected pre-optimized plan");
        }
        long start = planTimeProfile == null ? 0L : System.nanoTime();
        var plan = logicalPlanOptimizer.optimize(logicalPlan);
        if (planTimeProfile != null) {
            planTimeProfile.addLogicalOptimizationPlanTime(System.nanoTime() - start);
        }
        LOGGER.debug("Optimized logicalPlan plan:\n{}", plan);
        PlanJsonLog.debug(PlanJsonLog.Stage.OPTIMIZED_LOGICAL, plan);
        return plan;
    }

    private void preOptimizedPlan(
        LogicalPlan logicalPlan,
        LogicalPlanPreOptimizer logicalPlanPreOptimizer,
        PlanTimeProfile planTimeProfile,
        ActionListener<LogicalPlan> listener
    ) {
        long start = planTimeProfile == null ? 0L : System.nanoTime();
        logicalPlanPreOptimizer.preOptimize(
            logicalPlan,
            planningCpu.meteredCpu(listener.delegateResponse((l, e) -> { l.onFailure(e); }).map(plan -> {
                if (planTimeProfile != null) {
                    planTimeProfile.addLogicalOptimizationPlanTime(System.nanoTime() - start);
                }
                return plan;
            }))
        );
    }

    private PhysicalPlan physicalPlan(Versioned<LogicalPlan> optimizedPlan, @Nullable String phase) {
        LogicalPlan logicalPlan = optimizedPlan.inner();
        if (logicalPlan.optimized() == false) {
            throw new IllegalStateException("Expected optimized plan");
        }
        PhysicalPlan plan = mapper.map(optimizedPlan);
        LOGGER.debug("Physical plan:\n{}", plan);
        PlanJsonLog.debug(PlanJsonLog.Stage.PHYSICAL, phase, plan);
        return plan;
    }

    private PhysicalPlan optimizedPhysicalPlan(
        LogicalPlan optimizedPlan,
        @Nullable String phase,
        PhysicalPlanOptimizer physicalPlanOptimizer,
        PlanTimeProfile planTimeProfile
    ) {
        long start = planTimeProfile == null ? 0L : System.nanoTime();
        var plan = physicalPlanOptimizer.optimize(
            physicalPlan(new Versioned<>(optimizedPlan, physicalPlanOptimizer.context().minimumVersion()), phase)
        );
        if (planTimeProfile != null) {
            planTimeProfile.addPhysicalOptimizationPlanTime(System.nanoTime() - start);
        }
        LOGGER.debug("Optimized physical plan:\n{}", plan);
        PlanJsonLog.debug(PlanJsonLog.Stage.OPTIMIZED_PHYSICAL, phase, plan);
        return plan;
    }

    private static <T> void forAll(
        Iterator<T> iterator,
        PreAnalysisResult result,
        TriConsumer<T, PreAnalysisResult, ActionListener<PreAnalysisResult>> consumer,
        ActionListener<PreAnalysisResult> listener
    ) {
        if (iterator.hasNext()) {
            consumer.apply(iterator.next(), result, listener.delegateFailureAndWrap((l, r) -> forAll(iterator, r, consumer, l)));
        } else {
            listener.onResponse(result);
        }
    }

    public record PreAnalysisResult(
        Set<String> fieldNames,
        // the names in fieldNames that field caps is asked for only to find the flattened fields above the names the query uses
        Set<String> parentPaths,
        // whether the query reads nested fields (NESTED_EXPAND), so the resolution of its main source asks field caps for them
        boolean nestedScope,
        Set<String> wildcardJoinIndices,
        Map<IndexPattern, IndexResolution> indexResolution,
        // the exemplar data streams of the time series relations, resolved for SET exemplars=true; null when there are none
        @Nullable IndexResolution exemplarsResolution,
        Map<String, IndexResolution> lookupIndices,
        // CPS specific linkedIndexPatterns. Such patterns references indices (if present) shadowing views resolved on origin
        Map<LinkedIndexPattern, IndexResolution> linkedResolution,
        EnrichResolution enrichResolution,
        InferenceResolution inferenceResolution,
        ExternalSourceResolution externalSourceResolution,
        TransportVersion minimumTransportVersion,
        IndexViewOrigins indexViewOrigins,
        // Merged field-caps retained (by pattern) for EQL source commands only, so the EQL delegate reuses this
        // resolution instead of issuing its own _field_caps. Mutable, shared by reference across the with* copies
        // (like indexResolution); empty for every non-EQL query.
        Map<IndexPattern, FieldCapabilitiesResponse> eqlFieldCaps
    ) {

        public PreAnalysisResult(Set<String> fieldNames, Set<String> wildcardJoinIndices) {
            this(fieldNames, Set.of(), false, wildcardJoinIndices);
        }

        public PreAnalysisResult(Set<String> fieldNames, Set<String> parentPaths, boolean nestedScope, Set<String> wildcardJoinIndices) {
            this(
                fieldNames,
                parentPaths,
                nestedScope,
                wildcardJoinIndices,
                new HashMap<>(),
                null,
                new HashMap<>(),
                new HashMap<>(),
                null,
                InferenceResolution.EMPTY,
                ExternalSourceResolution.EMPTY,
                TransportVersion.current(),
                IndexViewOrigins.EMPTY,
                new HashMap<>()
            );
        }

        PreAnalysisResult withIndices(IndexPattern indexPattern, IndexResolution indices) {
            indexResolution.put(indexPattern, indices);
            return this;
        }

        PreAnalysisResult addLookupIndexResolution(String index, IndexResolution indexResolution) {
            lookupIndices.put(index, indexResolution);
            return this;
        }

        PreAnalysisResult withWithLinkedIndices(LinkedIndexPattern indexPattern, IndexResolution indices) {
            linkedResolution.put(indexPattern, indices);
            return this;
        }

        PreAnalysisResult withExemplarsResolution(IndexResolution exemplarsResolution) {
            return new PreAnalysisResult(
                fieldNames,
                parentPaths,
                nestedScope,
                wildcardJoinIndices,
                indexResolution,
                exemplarsResolution,
                lookupIndices,
                linkedResolution,
                enrichResolution,
                inferenceResolution,
                externalSourceResolution,
                minimumTransportVersion,
                indexViewOrigins,
                eqlFieldCaps
            );
        }

        PreAnalysisResult withEnrichResolution(EnrichResolution enrichResolution) {
            return new PreAnalysisResult(
                fieldNames,
                parentPaths,
                nestedScope,
                wildcardJoinIndices,
                indexResolution,
                exemplarsResolution,
                lookupIndices,
                linkedResolution,
                enrichResolution,
                inferenceResolution,
                externalSourceResolution,
                minimumTransportVersion,
                indexViewOrigins,
                eqlFieldCaps
            );
        }

        PreAnalysisResult withInferenceResolution(InferenceResolution inferenceResolution) {
            return new PreAnalysisResult(
                fieldNames,
                parentPaths,
                nestedScope,
                wildcardJoinIndices,
                indexResolution,
                exemplarsResolution,
                lookupIndices,
                linkedResolution,
                enrichResolution,
                inferenceResolution,
                externalSourceResolution,
                minimumTransportVersion,
                indexViewOrigins,
                eqlFieldCaps
            );
        }

        PreAnalysisResult withExternalSourceResolution(ExternalSourceResolution externalSourceResolution) {
            return new PreAnalysisResult(
                fieldNames,
                parentPaths,
                nestedScope,
                wildcardJoinIndices,
                indexResolution,
                exemplarsResolution,
                lookupIndices,
                linkedResolution,
                enrichResolution,
                inferenceResolution,
                externalSourceResolution,
                minimumTransportVersion,
                indexViewOrigins,
                eqlFieldCaps
            );
        }

        PreAnalysisResult withMinimumTransportVersion(TransportVersion minimumTransportVersion) {
            if (this.minimumTransportVersion != null) {
                if (this.minimumTransportVersion.equals(minimumTransportVersion)) {
                    return this;
                }
                minimumTransportVersion = TransportVersion.min(this.minimumTransportVersion, minimumTransportVersion);
            }
            return new PreAnalysisResult(
                fieldNames,
                parentPaths,
                nestedScope,
                wildcardJoinIndices,
                indexResolution,
                exemplarsResolution,
                lookupIndices,
                linkedResolution,
                enrichResolution,
                inferenceResolution,
                externalSourceResolution,
                minimumTransportVersion,
                indexViewOrigins,
                eqlFieldCaps
            );
        }

        PreAnalysisResult withIndexViewOrigins(IndexViewOrigins indexViewOrigins) {
            return new PreAnalysisResult(
                fieldNames,
                parentPaths,
                nestedScope,
                wildcardJoinIndices,
                indexResolution,
                exemplarsResolution,
                lookupIndices,
                linkedResolution,
                enrichResolution,
                inferenceResolution,
                externalSourceResolution,
                minimumTransportVersion,
                indexViewOrigins,
                eqlFieldCaps
            );
        }
    }
}
