/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.util.CachedSupplier;
import org.elasticsearch.common.util.iterable.Iterables;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.iplocation.api.DatabaseProperty;
import org.elasticsearch.iplocation.api.IpDataLookupInfo;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.Column;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerRules.ParameterizedAnalyzerRule;
import org.elasticsearch.xpack.esql.analysis.rules.BindNestedAny;
import org.elasticsearch.xpack.esql.analysis.rules.CollectionColumnBoundary;
import org.elasticsearch.xpack.esql.analysis.rules.DetermineUnmappedFieldsToKeep;
import org.elasticsearch.xpack.esql.analysis.rules.NestedRowChecks;
import org.elasticsearch.xpack.esql.analysis.rules.ReplaceAnyParams;
import org.elasticsearch.xpack.esql.analysis.rules.ResolveFunctions;
import org.elasticsearch.xpack.esql.analysis.rules.ResolveHighlight;
import org.elasticsearch.xpack.esql.analysis.rules.ResolveHighlightFieldMappings;
import org.elasticsearch.xpack.esql.analysis.rules.ResolveHighlightIndexKey;
import org.elasticsearch.xpack.esql.analysis.rules.ResolvePromqlFunctions;
import org.elasticsearch.xpack.esql.analysis.rules.ResolveUnmapped;
import org.elasticsearch.xpack.esql.analysis.rules.ResolvedProjects;
import org.elasticsearch.xpack.esql.analysis.rules.ViewUtils;
import org.elasticsearch.xpack.esql.approximation.ApproximationColumns;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.capabilities.ConfigurationAware;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.capabilities.Resolvables;
import org.elasticsearch.xpack.esql.core.capabilities.Unresolvable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.AnalyzedTextExpression;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.EmptyAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.RelationClass;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedPattern;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedStar;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.expression.VirtualAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.BinaryOperator;
import org.elasticsearch.xpack.esql.core.expression.predicate.operator.comparison.BinaryComparison;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.CompactMultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedRoleField;
import org.elasticsearch.xpack.esql.core.type.MissingEsField;
import org.elasticsearch.xpack.esql.core.type.MultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.eql.EqlPageConverter;
import org.elasticsearch.xpack.esql.expression.NamedExpressions;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.UnresolvedNamePattern;
import org.elasticsearch.xpack.esql.expression.function.AggregateMetricDoubleNativeSupport;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.TimestampBoundsAware;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Absent;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AbsentOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Avg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AvgOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.MaxOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.MinOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Present;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PresentOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SumOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SummationMode;
import org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.UnaryAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.grouping.GroupingFunction;
import org.elasticsearch.xpack.esql.expression.function.grouping.TBucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.TStep;
import org.elasticsearch.xpack.esql.expression.function.grouping.TimeSeriesWithout;
import org.elasticsearch.xpack.esql.expression.function.inference.CompletionFunction;
import org.elasticsearch.xpack.esql.expression.function.inference.InferenceFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.UnaryScalarFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Greatest;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Least;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.AbstractConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.FoldablesConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.FromAggregateMetricDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToAggregateMetricDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDateNanos;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDenseVector;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGauge;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToText;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToUnsignedLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCount;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.expression.function.vector.VectorFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.DateTimeArithmeticOperation;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.EsqlArithmeticOperation;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.inference.ResolvedInference;
import org.elasticsearch.xpack.esql.into.IntoDestinations;
import org.elasticsearch.xpack.esql.into.IntoMappingCheck;
import org.elasticsearch.xpack.esql.into.IntoOptions.Collisions;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ApplyWindowFilter;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteSurrogateExpressions;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TranslateTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TranslateTimeSeriesWithout;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.promql.AddPromqlResultOrder;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.promql.TranslatePromqlToEsqlPlan;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.promql.TranslateTimeSeriesCollapse;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.DatasetShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.IpLocation;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Lookup;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.MergeBranchAlignment;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NamedSubquery;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedIpLocation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.fuse.Fuse;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinType;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.MarkJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;
import org.elasticsearch.xpack.esql.plan.logical.promql.AbsentFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.CountValuesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.MetadataManipulationFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;
import org.elasticsearch.xpack.esql.rule.ParameterizedRuleExecutor;
import org.elasticsearch.xpack.esql.rule.Rule;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.telemetry.FeatureMetric;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.elasticsearch.xpack.esql.view.ViewCompaction;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.time.Duration;
import java.time.temporal.TemporalAmount;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.elasticsearch.xpack.core.enrich.EnrichPolicy.GEO_MATCH_TYPE;
import static org.elasticsearch.xpack.esql.capabilities.TranslationAware.translatable;
import static org.elasticsearch.xpack.esql.core.expression.Expressions.keepExistingUnsupportedAttributes;
import static org.elasticsearch.xpack.esql.core.type.DataType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_PERIOD;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;
import static org.elasticsearch.xpack.esql.core.type.DataType.TIME_DURATION;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.elasticsearch.xpack.esql.core.type.DataType.isTemporalAmount;
import static org.elasticsearch.xpack.esql.telemetry.FeatureMetric.LIMIT;
import static org.elasticsearch.xpack.esql.telemetry.FeatureMetric.STATS;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.maybeParseTemporalAmount;

/**
 * This class is part of the planner. Resolves references (such as variable and index names) and performs implicit casting.
 */
public class Analyzer extends ParameterizedRuleExecutor<LogicalPlan, AnalyzerContext> {
    // marker list of attributes for plans that do not have any concrete fields to return, but have other computed columns to return
    // ie from test | stats c = count(*)
    public static final String NO_FIELDS_NAME = "<no-fields>";
    public static final List<Attribute> NO_FIELDS = List.of(
        new ReferenceAttribute(Source.EMPTY, null, NO_FIELDS_NAME, NULL, Nullability.TRUE, null, true)
    );

    /**
     * Whether {@code attr} is the {@link #NO_FIELDS} placeholder. Matched by name, not identity: deserialization, as on the data
     * node, makes a new instance with a new name id.
     */
    public static boolean isNoFieldsPlaceholder(Attribute attr) {
        return attr instanceof ReferenceAttribute && attr.synthetic() && NO_FIELDS_NAME.equals(attr.name());
    }

    @Override
    protected List<Batch<LogicalPlan>> batches() {
        return List.of(
            new Batch<>(
                "Initialize",
                Limiter.ONCE,
                new ResolveConfigurationAware(),
                new ResolveTable(),
                new ResolveViewShadow(),
                new ResolveDatasetShadow(),
                new StripDatasetShadowRelations(),
                // Freezes _class/_name into literal Evals while every Subquery/NamedSubquery wrapper is still exactly as
                // the parser and ViewResolver left it — BEFORE compaction below may lift or merge branches. Compaction
                // then needs no metadata-driven flags: a branch topped by a frozen Eval is no longer a bare relation, so
                // the merges that would lose identity are blocked by plan structure alone.
                new ResolveSubqueryRelationColumns(),
                new ViewCompactionPostIndexResolution(),
                new UnwrapNamedSubqueries(),
                new ResolveExternalRelations(),
                new ResolveEqlRelation(),
                new PruneEmptyUnionAllBranch(),
                new ResolveEnrich(),
                new ResolveIpLocation(),
                new ResolveLookupTables(),
                new ResolveFunctions(),
                new ResolvePromqlFunctions(),
                new ResolveTimestampBoundsAware(),
                new ResolveInference(),
                new DateMillisToNanosInEsRelation(),
                new ResolveTwoLeggedPunksInEsRelation(),
                // Must happen before Translating PromQL plan to ESQL plan
                new ResolveAndVerifyPromqlRefs(),
                // Populates the TS_COLLAPSE wrapping a PromqlCommand with dimensions and bounds drawn from the
                // PromqlCommand. The wrapped PromqlCommand is left in place; AddPromqlResultOrder may wrap the
                // collapse, then TranslatePromqlToEsqlPlan translates the command to ESQL nodes.
                new TranslateTimeSeriesCollapse(),
                // Instant result-ordering functions wrap collapse (or a bare command) with OrderBy before translation.
                new AddPromqlResultOrder(),
                // translate PromQL plan to ESQL. It should run before TranslateTimeSeriesAggregate and implicit casting
                new TranslatePromqlToEsqlPlan()
            ),
            new Batch<>(
                "Resolution",
                new ResolveRefs(),
                // Must run in a fixpoint batch, right after ResolveRefs: it inspects the child's output, which is only
                // trustworthy once ResolveRefs has resolved the child (e.g. expanded wildcard projections such as KEEP *),
                // and it must strip the wrapper before the union-type rules below inspect the UnionAll's parent.
                new InjectOuterMetadataForSubqueries(),
                // Before the rules that resolve conversions, so a cast of an unsupported field resolves in the same pass.
                new NullifyUnsupportedFieldsOfConversions(),
                // Must be after ResolveRefs: derivation reads the resolved child output and the resolved upstream WHERE predicates.
                new ResolveHighlight(),
                new ImplicitCasting(),
                // After ImplicitCasting, so the values of an IN are already cast when the condition is type checked.
                new ReplaceAnyParams(),
                new ResolveUnionTypes(),  // Must be after ResolveRefs, so union types can be found
                new ResolveUnionTypesInUnionAll(),
                new ResolveUnmapped(),
                new InsertDefaultInnerTimeSeriesAggregate(),
                new ImplicitCastAggregateMetricDoubles(),
                new InsertFromAggregateMetricDouble()
            ),
            new Batch<>(
                "Finish Analysis",
                Limiter.ONCE,
                new BindNestedAny(),
                // Once the casting rules of the resolution have had their chance, a condition with an "Any" parameter that still
                // doesn't type check is given the type error it would have for any value of the parameter.
                ReplaceAnyParams.lastResort(),
                new CollectionColumnBoundary(),
                new RejectCollisionsPolicyIntoDataStream(),
                new DropMetadataColumnsFromInto(),
                new ResolveDescribe(),
                new DetermineUnmappedFieldsToKeep(),
                new ResolveImplicitTimeSeriesIdentityGrouping(),
                new ResolvedProjects(),
                new InferKnnSimilarity(),
                new AddImplicitLimit(),
                new AddImplicitTimestampSort(),
                new VerifyTsidOnlyReturned(),
                new VerifyTimeSeries(),
                // Replace TimeSeriesWithout grouping nodes with TimeSeriesMetadataAttribute carrying the excluded dimensions.
                // Must run before TranslateTimeSeriesAggregate which expects the lowered attribute form.
                new TranslateTimeSeriesWithout(),
                // translate metric aggregates early before they are converted to nested expressions
                new TranslateTimeSeriesAggregate(),
                new ApplyWindowFilter(),
                // Must run after TranslateTimeSeriesAggregate, which can give a union's branches a new column (_timeseries).
                new AddLateUnionAllColumns(),
                // Must run before ResolveHighlightIndexKey, which reads the mappings it sets.
                new ResolveHighlightFieldMappings(),
                // Must run before UnionTypesCleanup, which drops the synthetic key from the output.
                new ResolveHighlightIndexKey(),
                new UnionTypesCleanup()
            )
        );
    }

    public static final TransportVersion ESQL_LOOKUP_JOIN_FULL_TEXT_FUNCTION = TransportVersion.fromName(
        "esql_lookup_join_full_text_function"
    );

    private final Verifier verifier;

    public Analyzer(AnalyzerContext context, Verifier verifier) {
        super(context);
        this.verifier = verifier;
    }

    public LogicalPlan analyze(LogicalPlan plan) {
        BitSet partialMetrics = new BitSet(FeatureMetric.values().length);
        LogicalPlan analyzed = execute(plan);
        LogicalPlan verified = verify(analyzed, gatherPreAnalysisMetrics(plan, partialMetrics));
        // verify throws on failure, so we only reach here once the plan is valid: flush the warnings deferred during analysis, and
        // record FILLNULL usage detail from the pre-analysis plan, where a target pattern is still told apart from an explicit name.
        verifier.recordFillNullUsage(plan);
        context().deferredHeaderWarnings().forEach(HeaderWarning::addWarning);
        String viewBoundaryWarning = viewBoundaryNullFillWarning(context().viewBoundaryNullFills());
        if (viewBoundaryWarning != null) {
            HeaderWarning.addWarning(viewBoundaryWarning);
        }
        return replaceDescribe(verified);
    }

    /**
     * Replaces every {@code DESCRIBE} with the table that describes its input. The input stays in the plan
     * until then, so verification checks it as it would without {@code DESCRIBE}. Rules after
     * {@link ResolveDescribe} can add columns to the input, such as the {@code _timeseries} of a time series
     * aggregation without grouping; these are described from the final input. The implicit limit of a query
     * that ends with {@code DESCRIBE} becomes the number of rows of its table, see {@link AddImplicitLimit}.
     */
    private LogicalPlan replaceDescribe(LogicalPlan plan) {
        Describe bounding = boundingDescribe(plan);
        assert bounding == null || plan instanceof Limit : "a query that ends with DESCRIBE has an implicit limit";
        Holder<Integer> rows = new Holder<>();
        LogicalPlan replaced = replaceDescribe(plan, bounding, rows);
        if (rows.get() == null) {
            return replaced;
        }
        Limit limit = (Limit) replaced;
        return limit.withLimit(new Literal(limit.source(), rows.get(), DataType.INTEGER));
    }

    /**
     * Replaces the {@code DESCRIBE}s of {@code plan}, and sets {@code rows} to the number of rows of the table of {@code bounding}.
     * A query on the rows of a {@code DESCRIBE} is not approximated, which is decided on the input as written; the
     * {@code DESCRIBE}s in the input are replaced before its columns are described.
     */
    private LogicalPlan replaceDescribe(LogicalPlan plan, @Nullable Describe bounding, Holder<Integer> rows) {
        return plan.transformDown(Describe.class, describe -> {
            if (describe.descriptions() == null) {
                return describe;
            }
            boolean approximated = Describe.isDescribe(describe.child()) == false;
            LogicalPlan input = replaceDescribe(describe.child(), bounding, rows);
            Map<NameId, ColumnDescription> descriptions = new HashMap<>(describeColumns(input, context()));
            descriptions.putAll(describe.descriptions());
            LocalRelation table = describe.withDescriptions(descriptions).table(approximated ? approximationColumns(input) : List.of());
            if (bounding != null && describe.output().equals(bounding.output())) {
                rows.set(table.supplier().get().getPositionCount());
            }
            return table;
        });
    }

    /**
     * The description of each column of {@code plan}, from the index and lookup resolutions of {@code context}.
     */
    private static Map<NameId, ColumnDescription> describeColumns(LogicalPlan plan, AnalyzerContext context) {
        List<IndexResolution> resolutions = new ArrayList<>(context.indexResolution().values());
        resolutions.addAll(context.lookupResolution().values());
        return ColumnDescription.collect(plan, resolutions, context.configuration().newFoldContext());
    }

    /**
     * The columns that approximation adds to the output of {@code query}, if it is on: the columns that the optimizer's
     * substitutions add and that approximation reports on.
     */
    private List<Attribute> approximationColumns(LogicalPlan query) {
        Configuration configuration = context().configuration();
        if (ApproximationSettings.isOn(QuerySettings.APPROXIMATION.get(configuration.resolvedSettings())) == false) {
            return List.of();
        }
        var optimizerContext = new LogicalOptimizerContext(
            configuration,
            configuration.newFoldContext(),
            context().minimumVersion(),
            context().flags()
        );
        AttributeSet columns = query.outputSet();
        return LogicalPlanOptimizer.substitute(query, optimizerContext)
            .output()
            .stream()
            .filter(a -> columns.contains(a) == false && ApproximationColumns.approximation(a) != null)
            .toList();
    }

    /**
     * At most this many field names are listed in the {@link #viewBoundaryNullFillWarning}, counted across its entries; the rest
     * are only counted. Together with {@link #MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES} this bounds the {@code Warning} header, which
     * some clients reject when it grows too large, however many views an index pattern matches.
     */
    static final int MAX_LISTED_VIEW_BOUNDARY_FIELDS = 10;

    /**
     * At most this many view names are printed in the {@link #viewBoundaryNullFillWarning}, counted across its entries: a view and
     * the view whose definition SET the mode each count, as each can be up to 255 bytes long and three
     * times that once percent-encoded in the header. Views that no longer fit are only counted. See
     * {@link #MAX_LISTED_VIEW_BOUNDARY_FIELDS}.
     */
    static final int MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES = 5;

    /**
     * Views that null-filled the same fields under the {@code SET} of the same scope, reported as one entry of the
     * {@link #viewBoundaryNullFillWarning}. {@code fields} is a set so that views whose fields were filled in different orders,
     * e.g. by sibling subqueries that reference them in different orders, still share the entry; it lists them in the order of
     * the first such view.
     */
    private record ViewBoundaryEntry(@Nullable String settingView, Set<String> fields) {}

    /**
     * The one warning about outer references null-filled at view outputs because the loading {@code unmapped_fields} mode of the
     * referencing scope does not apply inside those views, or {@code null} if there are none. A user who knows a view's contents
     * may expect that mode to reach them.
     * <p>
     * The advice comes first and the list of fields last, so a client that truncates the header only loses part of the list.
     * Views that lack the same fields under the same {@code SET} share one entry, so an index pattern over many similar views
     * reads as one short entry; the listed names are capped by {@link #MAX_LISTED_VIEW_BOUNDARY_FIELDS} and
     * {@link #MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES}. The mode itself is not named: the advice is the same for every loading mode.
     */
    @Nullable
    static String viewBoundaryNullFillWarning(Set<AnalyzerContext.ViewBoundaryNullFill> nullFills) {
        if (nullFills.isEmpty()) {
            return null;
        }
        Map<AnalyzerContext.ViewBoundary, Set<String>> fieldsByBoundary = new LinkedHashMap<>();
        Set<String> allFields = new HashSet<>();
        for (AnalyzerContext.ViewBoundaryNullFill fill : nullFills) {
            fieldsByBoundary.computeIfAbsent(fill.boundary(), k -> new LinkedHashSet<>()).add(fill.fieldName());
            allFields.add(fill.fieldName());
        }
        Map<ViewBoundaryEntry, List<AnalyzerContext.ViewBoundary>> boundariesByEntry = new LinkedHashMap<>();
        fieldsByBoundary.forEach(
            (boundary, fields) -> boundariesByEntry.computeIfAbsent(
                new ViewBoundaryEntry(boundary.settingView(), fields),
                k -> new ArrayList<>()
            ).add(boundary)
        );

        StringBuilder list = new StringBuilder();
        int fieldBudget = MAX_LISTED_VIEW_BOUNDARY_FIELDS;
        int viewNameBudget = MAX_LISTED_VIEW_BOUNDARY_VIEW_NAMES;
        Set<String> listedFields = new HashSet<>();
        Set<String> unlistedFields = new HashSet<>();
        int unlistedViews = 0;
        for (Map.Entry<ViewBoundaryEntry, List<AnalyzerContext.ViewBoundary>> e : boundariesByEntry.entrySet()) {
            List<String> fields = List.copyOf(e.getKey().fields());
            List<AnalyzerContext.ViewBoundary> views = e.getValue();
            int settingViewNames = e.getKey().settingView() == null ? 0 : 1;
            int viewsListed = Math.min(views.size(), viewNameBudget - settingViewNames);
            if (fieldBudget == 0 || viewsListed <= 0) {
                unlistedFields.addAll(fields);
                unlistedViews += views.size();
                continue;
            }
            viewNameBudget -= settingViewNames + viewsListed;
            int fieldsListed = Math.min(fields.size(), fieldBudget);
            fieldBudget -= fieldsListed;
            listedFields.addAll(fields.subList(0, fieldsListed));
            if (list.isEmpty() == false) {
                list.append("; ");
            }
            appendBoundedList(list, fields, fieldsListed, field -> "[" + field + "]");
            list.append(views.size() == 1 ? " in view " : " in views ");
            appendBoundedList(list, views, viewsListed, view -> "[" + view.viewName() + "]");
            if (e.getKey().settingView() != null) {
                list.append(" (SET by view [").append(e.getKey().settingView()).append("])");
            }
        }
        unlistedFields.removeAll(listedFields);
        if (unlistedViews > 0) {
            list.append("; and ");
            if (unlistedFields.isEmpty() == false) {
                list.append("[")
                    .append(unlistedFields.size())
                    .append("] more field")
                    .append(unlistedFields.size() == 1 ? "" : "s")
                    .append(" in ");
            }
            list.append("[").append(unlistedViews).append("] more view").append(unlistedViews == 1 ? "" : "s");
        }

        boolean oneView = fieldsByBoundary.size() == 1;
        boolean oneField = allFields.size() == 1;
        return Strings.format(
            "SET unmapped_fields does not affect the contents of %s, so %s null in %s rows; to load %s, %s must reference %s "
                + "under SET unmapped_fields=\"load\": %s",
            oneView ? "a view" : "views",
            oneField ? "this field is" : "these fields are",
            oneView ? "its" : "their",
            oneField ? "it" : "them",
            oneView ? "the view definition" : "the view definitions",
            oneField ? "it" : "them",
            list
        );
    }

    /**
     * Appends the first {@code listed} of {@code items} as a comma-separated list, followed by {@code and [N] more} for the rest.
     */
    private static <T> void appendBoundedList(StringBuilder sb, List<T> items, int listed, Function<T, String> format) {
        for (int i = 0; i < listed; i++) {
            sb.append(i == 0 ? "" : ", ").append(format.apply(items.get(i)));
        }
        if (items.size() > listed) {
            sb.append(" and [").append(items.size() - listed).append("] more");
        }
    }

    public LogicalPlan verify(LogicalPlan plan, BitSet partialMetrics) {
        Collection<Failure> failures = verifier.verify(plan, partialMetrics, context());
        if (failures.isEmpty() == false) {
            throw new VerificationException(failures);
        }
        return plan;
    }

    /**
     * Rejects a collisions policy other than {@code abort} on a data stream. {@code replace} cannot write there, as the bulk refuses
     * any request but a create, and {@code keep} only sees an existing id in the index that the write goes to, which a rollover changes.
     */
    private static class RejectCollisionsPolicyIntoDataStream extends ParameterizedAnalyzerRule<Into, AnalyzerContext> {

        public static final String MSG = "INTO collisions [{}] is not supported on data stream [{}]";

        @Override
        protected boolean skipResolved() {
            return false;
        }

        @Override
        protected LogicalPlan rule(Into into, AnalyzerContext context) {
            Collisions collisions = into.options().collisions();
            if (collisions == Collisions.ABORT || context.projectMetadata() == null) {
                return into;
            }
            if (IntoDestinations.writesToDataStream(context.projectMetadata(), into.destination())) {
                throw new VerificationException(List.of(Failure.fail(into, MSG, collisions.optionValue(), into.destination())));
            }
            return into;
        }
    }

    /**
     * Drops the metadata columns, such as {@code _source}, {@code _index} or {@code _score}, from what {@code INTO} writes, other than
     * {@code _id}, which names the document. They are not fields of the document: the destination would reject some and
     * store others as misleading fields. A warning says which columns were dropped.
     */
    private static class DropMetadataColumnsFromInto extends ParameterizedAnalyzerRule<Into, AnalyzerContext> {

        @Override
        protected boolean skipResolved() {
            return false;
        }

        @Override
        protected LogicalPlan rule(Into into, AnalyzerContext context) {
            if (into.child().resolved() == false) {
                return into;
            }
            List<Attribute> kept = new ArrayList<>();
            List<String> dropped = new ArrayList<>();
            for (Attribute column : into.child().output()) {
                if (IntoMappingCheck.isMetadataColumn(column.name())) {
                    dropped.add(column.name());
                } else {
                    kept.add(column);
                }
            }
            if (dropped.isEmpty()) {
                return into;
            }
            String subject = dropped.size() == 1 ? "metadata column " : "metadata columns ";
            context.deferredHeaderWarnings().add("INTO dropped " + subject + dropped + " from the rows it writes");
            return into.replaceChild(new Project(into.source(), into.child(), kept));
        }
    }

    /**
     * Collects the description of each column of the resolved child of {@code DESCRIBE}. Runs once resolution is
     * done, so the child's columns, renames and computed fields are final. {@link #replaceDescribe} turns them into
     * the table after verification.
     */
    private static class ResolveDescribe extends ParameterizedAnalyzerRule<Describe, AnalyzerContext> {
        @Override
        protected LogicalPlan rule(Describe describe, AnalyzerContext context) {
            if (describe.descriptions() != null
                || describe.child().resolved() == false
                || describe.child().anyMatch(Into.class::isInstance)) {
                return describe;
            }
            return describe.withDescriptions(describeColumns(describe.child(), context));
        }

        @Override
        protected boolean skipResolved() {
            return false;
        }
    }

    private static class ResolveTable extends ParameterizedAnalyzerRule<UnresolvedRelation, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(UnresolvedRelation plan, AnalyzerContext context) {
            IndexResolution indexResolution = plan.indexMode().equals(IndexMode.LOOKUP)
                ? context.lookupResolution().get(plan.indexPattern().indexPattern())
                : context.indexResolution().get(plan.indexPattern());
            return resolveIndex(plan, indexResolution, context);
        }

        private LogicalPlan resolveIndex(UnresolvedRelation plan, IndexResolution indexResolution, AnalyzerContext context) {
            List<NamedExpression> requested = MetadataResolution.resolve(plan.metadataFields(), MetadataResolution.INDEX_NAMES);
            List<NamedExpression> metadata = resolveMetadata(requested, context);
            if (indexResolution == null || indexResolution.isValid() == false) {
                String indexResolutionMessage = indexResolution == null ? "[none specified]" : indexResolution.toString();
                if (plan.unresolvedMessage().equals(indexResolutionMessage)) {
                    // The relation's own message already reports the index; carry the known names typed, so that only the
                    // others are reported next to it.
                    return requested.equals(plan.metadataFields())
                        ? plan
                        : new UnresolvedRelation(
                            plan.source(),
                            plan.indexPattern(),
                            plan.frozen(),
                            requested,
                            plan.indexMode(),
                            indexResolutionMessage,
                            plan.telemetryLabel()
                        );
                }
                return new UnresolvedRelation(
                    plan.source(),
                    plan.indexPattern(),
                    plan.frozen(),
                    metadata,
                    plan.indexMode(),
                    indexResolutionMessage,
                    plan.telemetryLabel()
                );
            }
            // assert indexResolution.matches(plan.indexPattern().indexPattern()) : "Expected index resolution to match the index pattern";
            IndexPattern table = plan.indexPattern();
            if (indexResolution.matches(table.indexPattern()) == false) {
                // TODO: fix this (and tests), or drop check (seems SQL-inherited, where's also defective)
                new UnresolvedRelation(
                    plan.source(),
                    plan.indexPattern(),
                    plan.frozen(),
                    metadata,
                    plan.indexMode(),
                    "invalid [" + table + "] resolution to [" + indexResolution + "]",
                    plan.telemetryLabel()
                );
            }

            if (metadata.stream().anyMatch(x -> x.resolved() == false)) {
                return new UnresolvedRelation(
                    plan.source(),
                    plan.indexPattern(),
                    plan.frozen(),
                    metadata,
                    plan.indexMode(),
                    "unresolved metadata fields: " + metadata.stream().filter(x -> x.resolved() == false).toList(),
                    plan.telemetryLabel()
                );
            }

            EsIndex esIndex = indexResolution.get();

            var attributes = mappingAsAttributes(plan.source(), esIndex.mapping());
            attributes.addAll(metadata.stream().map(NamedExpression::toAttribute).toList());

            return new EsRelation(
                plan.source(),
                esIndex.name(),
                plan.indexMode(),
                esIndex.originalIndices(),
                esIndex.concreteIndices(),
                esIndex.indexProperties(),
                attributes.isEmpty() ? NO_FIELDS : attributes
            );
        }

        /**
         * {@code metadata} resolved against an index: a name or pattern that is still unresolved is matched against the names of
         * {@link MetadataAttribute#ATTRIBUTES_MAP} and the project's tags. Its exact names are expected to be resolved already with
         * {@link MetadataResolution#INDEX_NAMES}, so that an error exit carries a known name typed and reports only the names that are
         * not: {@link ResolveTable} and {@link ResolveSubqueryRelationColumns} run that pass themselves, and
         * {@link InjectOuterMetadataForSubqueries} relies on {@link ResolveSubqueryRelationColumns} having typed the wrapper in the
         * {@code Initialize} batch.
         */
        private static List<NamedExpression> resolveMetadata(List<NamedExpression> metadata, AnalyzerContext context) {
            if (metadata.stream().allMatch(Expression::resolved)) {
                return metadata;
            }
            return MetadataResolution.resolve(metadata, MetadataResolution.indexNamesAndTags(context.allowedTags()));
        }
    }

    /**
     * Specific flattening method, different from the default EsRelation that:
     * 1. takes care of data type widening (for certain types)
     * 2. drops the object and keyword hierarchy
     * <p>
     *     Public for testing.
     * </p>
     * The parent of nested objects is a column of the nested type whose field is a {@code NestedEsField}, which carries its
     * children, see {@code NestedAttribute#of}. The nested commands find the collection by that column, as they find a dataset's
     * list.
     */
    public static List<Attribute> mappingAsAttributes(Source source, Map<String, EsField> mapping) {
        var list = new ArrayList<Attribute>();
        FieldAttribute.forEachMappedField(source, null, mapping, list::add);
        list.sort(Comparator.comparing(Attribute::name));
        return list;
    }

    /**
     * The attributes a query plans with for a dataset's columns, one per top-level field, in order: the dataset counterpart
     * of {@link #mappingAsAttributes}. A list or a map is one attribute, which carries its field. Each has the type its field has.
     */
    public static List<Attribute> datasetFieldsAsAttributes(Source source, List<DatasetField> fields) {
        return datasetFieldsAsAttributes(source, fields, false);
    }

    /**
     * {@link #datasetFieldsAsAttributes(Source, List)}, where a list of structs is a {@link DataType#NESTED} column if
     * {@code nestedType}, which is whether every node of the cluster knows that type.
     */
    public static List<Attribute> datasetFieldsAsAttributes(Source source, List<DatasetField> fields, boolean nestedType) {
        List<Attribute> attributes = new ArrayList<>(fields.size());
        for (DatasetField field : fields) {
            attributes.add(DatasetNestedAttribute.column(source, field, nestedType));
        }
        return attributes;
    }

    /**
     * The attribute a query plans with for one dataset column: the single-field form of {@link #datasetFieldsAsAttributes}.
     */
    public static ReferenceAttribute datasetFieldAsAttribute(Source source, DatasetField field) {
        return DatasetNestedAttribute.column(source, field);
    }

    /**
     * Resolves {@link ViewShadowRelation} nodes against {@link AnalyzerContext#linkedResolution()}.
     * <p>
     * Each {@code ViewShadowRelation} represents a "if a remote project has an index with this
     * view's name, treat it as if the user wrote a remote index reference at this position"
     * lookup. The lenient field-caps integration (deferred to a follow-up PR) populates
     * {@code linkedResolution}, keyed by the shadow's {@link ViewShadowRelation#linkedIndexPattern()}
     * (view name + applicable exclusions). The full pattern is the lookup key — different
     * exclusion lists at the same view name produce distinct {@code ViewShadowRelation}
     * instances and may resolve differently (e.g. one comes back empty because of the
     * exclusions, the other resolves to a remote index). This rule:
     * <ul>
     *   <li>If a valid {@link IndexResolution} that matched at least one linked index is present
     *       for the shadow's {@link ViewShadowRelation#linkedIndexPattern()}, replaces the shadow with an
     *       {@link EsRelation} built from the resolved {@link EsIndex} (same shape as
     *       {@link ResolveTable}'s {@code resolveIndex} for a strict UR).</li>
     *   <li>Otherwise leaves the shadow unresolved. {@link ViewCompactionPostIndexResolution}
     *       (which runs immediately after this rule) strips any unresolved shadow.</li>
     * </ul>
     */
    private static class ResolveViewShadow extends ParameterizedAnalyzerRule<ViewShadowRelation, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(ViewShadowRelation shadow, AnalyzerContext context) {
            IndexResolution resolution = context.linkedResolution().get(shadow.linkedIndexPattern());
            if (resolution == null || resolution.matchedAnyIndex() == false) {
                // No remote index found: the resolution is missing, invalid, or valid but matched
                // nothing. Leave the shadow alone for ViewCompactionPostIndexResolution to strip.
                return shadow;
            }
            EsIndex esIndex = resolution.get();
            var attributes = mappingAsAttributes(shadow.source(), esIndex.mapping());
            return new EsRelation(
                shadow.source(),
                esIndex.name(),
                IndexMode.STANDARD,
                esIndex.originalIndices(),
                esIndex.concreteIndices(),
                esIndex.indexProperties(),
                attributes.isEmpty() ? NO_FIELDS : attributes
            );
        }
    }

    /**
     * Phase 2 of view compaction. Runs in the Initialize batch after index, view-shadow, and dataset-shadow resolution. Dataset shadows
     * must be resolved ({@link ResolveDatasetShadow}) or stripped ({@link StripDatasetShadowRelations}) before this rule runs, so the
     * nested-union flattening below never lifts an unresolved shadow into an outer level. Strips remaining unresolved view shadows,
     * flattens nested {@code BranchPlan} structures when the flat width is within {@link AnalyzerContext#maxBranchCount()}, and
     * unwraps remaining {@code NamedSubquery} wrappers. See {@link ViewCompaction} for the rationale behind splitting compaction
     * across the analyzer boundary.
     */
    private static class ViewCompactionPostIndexResolution extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            return ViewCompaction.postIndexResolution(plan, context.preserveViewBoundaries(), context.maxBranchCount());
        }
    }

    /**
     * Answers {@code _class} and {@code _name} for every view and subquery branch of a {@code FROM}, freezing them into
     * literal {@link Eval}s. It runs before {@link ViewCompactionPostIndexResolution}, while the branch wrappers are
     * still exactly as the parser and {@code ViewResolver} left them, so the answers never depend on what compaction
     * later lifts, merges, or unwraps ({@link UnwrapNamedSubqueries} strips the view and LET wrappers right after).
     */
    private static class ResolveSubqueryRelationColumns extends ParameterizedAnalyzerRule<UnresolvedMetadata, AnalyzerContext> {

        @Override
        protected boolean skipResolved() {
            return false;
        }

        @Override
        protected LogicalPlan rule(UnresolvedMetadata unresolvedMetadata, AnalyzerContext context) {
            LogicalPlan child = unresolvedMetadata.child();
            if (child instanceof ExternalRelation) {
                return unresolvedMetadata;
            }

            List<NamedExpression> requested = MetadataResolution.resolve(
                unresolvedMetadata.metadataFields(),
                MetadataResolution.INDEX_NAMES
            );
            // Every wrapper passes here once, before the Resolution batch: from here on it carries its known names typed.
            UnresolvedMetadata typed = requested.equals(unresolvedMetadata.metadataFields())
                ? unresolvedMetadata
                : new UnresolvedMetadata(unresolvedMetadata.source(), child, requested);
            List<NamedExpression> metadataFields = ResolveTable.resolveMetadata(requested, context);
            if (metadataFields.stream().anyMatch(f -> f.resolved() == false)) {
                return typed; // unknown name or pattern (e.g. METADATA _bogus): left for the Verifier
            }
            List<NamedExpression> relationColumns = metadataFields.stream()
                .filter(f -> MetadataAttribute.isRelationColumn(f.name()))
                .toList();
            Source src = unresolvedMetadata.source();

            LogicalPlan answered;
            if (child instanceof BranchPlan vua) {
                answered = answerFromIdentities(vua, relationColumns, src);
            } else {
                answered = answerLone(child, relationColumns, src);
            }
            return answered.equals(child) ? typed : new UnresolvedMetadata(src, answered, metadataFields);
        }

        /**
         * Answers each branch from its surviving wrapper first, falling back to the branch's {@link BranchIdentity}
         * when no wrapper is left. A wrapper, at this pre-compaction point, is fresh parser/resolver structure and
         * states the request point directly: a literal subquery wrapping a view answers {@code subquery} even though
         * the branch's identity kind is VIEW (the kind is the boundary truth the request-filter rewriter needs) — the
         * wrapper is consumed exactly once, here, before compaction can disturb it. The identity fallback covers the
         * one wrapper-less case: a pass-through view that {@code ViewResolver} folded down to its bare index pattern.
         */
        private static LogicalPlan answerFromIdentities(BranchPlan vua, List<NamedExpression> relationColumns, Source src) {
            List<LogicalPlan> branches = new ArrayList<>(vua.children().size());
            boolean changed = false;
            for (Map.Entry<String, LogicalPlan> entry : vua.namedSubqueries().entrySet()) {
                LogicalPlan branch = entry.getValue();
                LogicalPlan answered = switch (branch) {
                    case NamedSubquery named -> withRelationColumns(named, relationColumns, src, named.relationClass(), named.name());
                    case Subquery subquery -> withRelationColumns(subquery, relationColumns, src, RelationClass.SUBQUERY, null);
                    default -> {
                        BranchIdentity identity = vua.branchIdentity(entry.getKey());
                        yield identity.isView()
                            ? withRelationColumns(branch, relationColumns, src, RelationClass.VIEW, identity.name())
                            : branch;
                    }
                };
                changed |= answered != branch;
                branches.add(answered);
            }
            return changed ? vua.replaceChildren(branches) : vua;
        }

        /** Answers a lone (non-union) {@code FROM} target. A lone subquery's wrapper is consumed here, not left for compaction. */
        private static LogicalPlan answerLone(LogicalPlan child, List<NamedExpression> relationColumns, Source src) {
            return switch (child) {
                case NamedSubquery named -> withRelationColumns(named, relationColumns, src, named.relationClass(), named.name());
                case Subquery subquery -> withRelationColumns(subquery.child(), relationColumns, src, RelationClass.SUBQUERY, null);
                case LogicalPlan relation -> relation;
            };
        }

        private static LogicalPlan withRelationColumns(
            LogicalPlan base,
            List<NamedExpression> relationColumns,
            Source src,
            RelationClass relationClass,
            @Nullable String name
        ) {
            if (relationColumns.isEmpty()) {
                return base;
            }
            Expression relationName = MetadataAttribute.keywordOrNull(src, name);
            List<Alias> values = new ArrayList<>(relationColumns.size());
            for (NamedExpression column : relationColumns) {
                values.add(
                    new Alias(src, column.name(), MetadataAttribute.relationColumnValue(column.name(), src, relationClass, relationName))
                );
            }
            return new Eval(src, base, values);
        }
    }

    private static class UnwrapNamedSubqueries extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            return plan.transformDown(NamedSubquery.class, UnaryPlan::child);
        }
    }

    /**
     * Resolves {@link DatasetShadowRelation} nodes against {@link AnalyzerContext#linkedResolution()}.
     * The dataset analog of {@link ResolveViewShadow}.
     * <p>
     * Each {@code DatasetShadowRelation} represents a "if a linked project has an index with this
     * dataset's name, treat it as if the user wrote a remote index reference at this position" lookup.
     * {@code EsqlSession.preAnalyzeLinkedIndices} populates {@code linkedResolution}, keyed by the shadow's
     * {@link DatasetShadowRelation#linkedIndexPattern()} (dataset name + applicable exclusions). A linked
     * view of the same name has already failed the query on the detect rail before this rule runs; a linked
     * dataset of the same name is invisible and resolves nothing, leaving the shadow to be stripped below;
     * a linked index of the same name produces a valid resolution here. This rule:
     * <ul>
     *   <li>If a valid {@link IndexResolution} that matched at least one linked index is present
     *       for the shadow's {@link DatasetShadowRelation#linkedIndexPattern()}, replaces the shadow with an
     *       {@link EsRelation} built from the resolved {@link EsIndex} (same shape as
     *       {@link ResolveTable}'s {@code resolveIndex} for a strict UR).</li>
     *   <li>Otherwise leaves the shadow unresolved. {@link StripDatasetShadowRelations} (which runs
     *       immediately after this rule) strips any unresolved shadow.</li>
     * </ul>
     */
    private static class ResolveDatasetShadow extends ParameterizedAnalyzerRule<DatasetShadowRelation, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(DatasetShadowRelation shadow, AnalyzerContext context) {
            IndexResolution resolution = context.linkedResolution().get(shadow.linkedIndexPattern());
            if (resolution == null || resolution.matchedAnyIndex() == false) {
                // No linked index found: the resolution is missing, invalid, or valid but matched
                // nothing. Leave the shadow alone for StripDatasetShadowRelations to remove.
                return shadow;
            }
            EsIndex esIndex = resolution.get();
            var attributes = mappingAsAttributes(shadow.source(), esIndex.mapping());
            return new EsRelation(
                shadow.source(),
                esIndex.name(),
                IndexMode.STANDARD,
                esIndex.originalIndices(),
                esIndex.concreteIndices(),
                esIndex.indexProperties(),
                attributes.isEmpty() ? NO_FIELDS : attributes
            );
        }
    }

    /**
     * Strips any {@link DatasetShadowRelation} that {@link ResolveDatasetShadow} did not fold into a
     * sibling {@code EsRelation}. The dataset analog of {@code ViewCompaction.stripViewShadowRelations},
     * over the {@link BranchPlan} the {@code DatasetRewriter} builds. Runs right after
     * {@link ResolveDatasetShadow} in the Initialize batch.
     * <p>
     * Delegates to {@link BranchPlan#pruneEmptyBranches(java.util.function.Predicate)} so a matched shadow
     * (now an {@code EsRelation}) survives alongside the dataset's external relation as a separate branch
     * (no merging into a single combined relation) and the named-subqueries map stays in sync. A union the
     * prune reduces to one branch collapses to that lone child, so {@code FROM ds} with no remote match
     * returns to exactly the bare {@code UnresolvedExternalRelation} shape the non-CPS path produces; a
     * union the prune did not change is returned as-is — whether a single-branch union may collapse is
     * otherwise {@code ViewCompaction}'s decision (see {@code preserveViewBoundaries}).
     */
    private static class StripDatasetShadowRelations extends Rule<LogicalPlan, LogicalPlan> {

        @Override
        public LogicalPlan apply(LogicalPlan plan) {
            return plan.transformDown(BranchPlan.class, vua -> {
                LogicalPlan pruned = vua.pruneEmptyBranches(child -> child instanceof DatasetShadowRelation);
                if (pruned != vua && pruned instanceof BranchPlan prunedVua && prunedVua.children().size() == 1) {
                    return prunedVua.children().getFirst();
                }
                return pruned;
            });
        }
    }

    /**
     * Resolves UnresolvedExternalRelation nodes using pre-resolved metadata from ExternalSourceResolver.
     * This rule mirrors the ResolveTable pattern but uses ExternalSourceResolution instead of IndexResolution.
     * <p>
     * This rule creates {@link ExternalRelation} nodes from any SourceMetadata,
     * avoiding the need for source-specific logical plan nodes in core ESQL code.
     * <p>
     * The relation's columns are the source's schema followed by the resolved {@code METADATA} columns, as
     * {@link ResolveTable} builds an index's. A schema column of the same name as one of those is dropped
     * and a warning is deferred; the engine-generated value is used. The names that did not resolve are
     * carried on {@link ExternalRelation#metadataFields()}, for the verifier to report, along with an injected
     * {@code _doc}, which passes through.
     */
    private static class ResolveExternalRelations extends ParameterizedAnalyzerRule<UnresolvedExternalRelation, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(UnresolvedExternalRelation plan, AnalyzerContext context) {
            String tablePath = extractTablePath(plan.tablePath());
            if (tablePath == null) {
                // Path is not a simple literal (e.g., it's a parameter reference)
                // Return the plan as-is for now
                return plan;
            }

            // Rebuilt through ExternalSourceSpec.of, the same factory EsqlSession collected the specs with, so the
            // session and the analyzer cannot derive a key differently for one relation.
            var resolvedSource = context.externalSourceResolution().resolvedSource(ExternalSourceSpec.of(plan));
            if (resolvedSource == null) {
                // Still unresolved - return as-is to keep the error message
                return plan;
            }

            List<Attribute> metadata = new ArrayList<>();
            List<NamedExpression> unresolvedMetadata = new ArrayList<>();
            MetadataResolution.Vocabulary dataset = MetadataResolution.dataset(plan.source());
            for (NamedExpression item : MetadataResolution.resolve(plan.metadataFields(), dataset)) {
                if (item instanceof ExternalMetadataAttribute resolved) {
                    metadata.add(resolved);
                } else if (item.resolved() && dataset.answer(item.source(), item.name()).isEmpty() == false) {
                    // The resolved item expected here is an injected _doc, which a dataset does not answer. A resolved name the
                    // dataset does answer would otherwise be dropped from the output without a word.
                    throw new IllegalStateException(
                        "Unexpected resolved metadata [" + item.name() + "] on a dataset: " + item.getClass().getName()
                    );
                } else {
                    unresolvedMetadata.add(item);
                }
            }

            var sourceMetadata = resolvedSource.metadata();
            boolean nestedType = DataType.NESTED.supportedVersion().supportedOn(context.minimumVersion(), Build.current().isSnapshot());
            var attributes = datasetFieldsAsAttributes(plan.source(), sourceMetadata.schema(), nestedType);
            dropShadowedColumns(attributes, metadata, plan.datasetName(), context);
            attributes.addAll(metadata);

            return new ExternalRelation(
                plan.source(),
                tablePath,
                sourceMetadata,
                attributes,
                resolvedSource.fileList(),
                resolvedSource.schemaMap(),
                plan.datasetName(),
                List.copyOf(unresolvedMetadata),
                resolvedSource.declaredReadSpec()
            );
        }

        private static String extractTablePath(Expression tablePath) {
            if (tablePath instanceof Literal literal && literal.value() != null) {
                Object value = literal.value();
                if (value instanceof BytesRef) {
                    return BytesRefs.toString((BytesRef) value);
                }
                return value.toString();
            }
            return null;
        }

        /**
         * Drops from {@code schema} every column a {@code METADATA} column shadows (every attribute of that name, so a
         * repeated header cannot leave a survivor), and defers one warning naming them through {@code context}.
         */
        private static void dropShadowedColumns(
            List<Attribute> schema,
            List<Attribute> metadata,
            String datasetName,
            AnalyzerContext context
        ) {
            List<String> shadowed = null;
            for (Attribute m : metadata) {
                if (schema.removeIf(a -> a.name().equals(m.name()))) {
                    if (shadowed == null) {
                        shadowed = new ArrayList<>();
                    }
                    shadowed.add(m.name());
                }
            }
            if (shadowed != null) {
                context.deferredHeaderWarnings().add(shadowedExternalColumnsWarning(datasetName, shadowed));
            }
        }
    }

    /**
     * Resolves the {@link UnresolvedEqlRelation} produced by the {@code EQL <indexPattern> "<query>"} source command into a
     * fully-typed {@link EqlRelation}. Two independent facts fix the output schema:
     * <ul>
     *   <li>The result mode (event / sequence / sample) the parser derived from the EQL query string. Sequence and sample
     *       queries prepend the synthetics {@code _sequence}, {@code _sequence_stage} and {@code _join_keys}.</li>
     *   <li>The index pattern's field-caps mapping — resolved through the SAME shared path {@code FROM} uses
     *       ({@code IndexResolver} / {@link Analyzer#mappingAsAttributes}), carried in {@link AnalyzerContext#indexResolution()}
     *       keyed by the pattern — becomes one typed column per mapped field. Mapped types the converter cannot extract
     *       (anything outside {@link EqlRelation#CONVERTIBLE_TYPES}) surface as {@code unsupported}, same UX as
     *       {@code FROM}.</li>
     * </ul>
     * If the index pattern did not resolve, the node is rewritten unresolved with the resolution message (the verifier turns
     * it into the standard "Unknown index" failure).
     *
     * <p>A {@code METADATA} clause appends provenance columns (last, after the mapped fields). Only the fields the EQL
     * response envelope carries — {@code _index}, {@code _id}, {@code _source} — are supported; anything else is rejected.
     */
    private static class ResolveEqlRelation extends ParameterizedAnalyzerRule<UnresolvedEqlRelation, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(UnresolvedEqlRelation plan, AnalyzerContext context) {
            List<NamedExpression> requested = MetadataResolution.resolve(plan.metadataFields(), MetadataResolution.INDEX_NAMES);
            IndexResolution resolution = context.indexResolution().get(plan.indexPattern());
            if (resolution == null || resolution.isValid() == false) {
                // Mirror ResolveTable's invalid branch, including the equal-message short-circuit that avoids a rule loop.
                String message = resolution == null ? "[none specified]" : resolution.toString();
                return unresolvedWith(plan, requested, message);
            }

            // Validate METADATA against the fields the EQL response envelope can populate. "Unknown index" above keeps
            // precedence; metadata errors fail the query through the verifier, like FROM's unresolved-metadata path.
            String metadataError = validateEqlMetadata(requested);
            if (metadataError != null) {
                return unresolvedWith(plan, requested, metadataError);
            }

            List<Attribute> mapped = mappingAsAttributes(plan.source(), resolution.get().mapping());
            List<Attribute> synthetics = EqlRelation.syntheticColumns(plan.source(), plan.mode());
            Set<String> reserved = new HashSet<>();
            for (Attribute synthetic : synthetics) {
                reserved.add(synthetic.name());
            }
            for (NamedExpression metadata : requested) {
                reserved.add(metadata.name());
            }
            List<Attribute> output = new ArrayList<>(mapped.size() + synthetics.size() + requested.size());
            output.addAll(synthetics);
            for (Attribute attr : mapped) {
                if (reserved.contains(attr.name())) {
                    context.deferredHeaderWarnings().add(shadowedByEqlColumnWarning(plan.source(), attr.name()));
                } else {
                    output.add(gateUnconvertibleType(plan.source(), attr));
                }
            }
            // Metadata columns come last (matching FROM) and must NOT pass through gateUnconvertibleType — _source is
            // DataType.SOURCE, which is not convertible, so gating would wrongly turn it into an unsupported column.
            for (NamedExpression metadata : requested) {
                output.add(metadata.toAttribute());
            }
            // Only now, after metadata is appended, fall back to NO_FIELDS: an empty mapping with a METADATA clause
            // still yields real metadata columns (mirror FROM, which always has at least one column).
            List<Attribute> finalOutput = output.isEmpty() ? NO_FIELDS : output;
            // Attach the coordinator-resolved field-caps (if any was retained for this pattern) so the EQL delegate
            // reuses it; a null entry means none was retained and the EQL engine self-resolves.
            return new EqlRelation(
                plan.source(),
                plan.indexPattern(),
                plan.query(),
                plan.options(),
                plan.mode(),
                plan.hasExplicitLimit(),
                finalOutput,
                null,
                context.eqlFieldCaps().get(plan.indexPattern()),
                null
            );
        }

        /**
         * Rebuilds the unresolved node with {@code metadata} and a message, short-circuiting when neither changes to avoid a rule loop
         * (mirrors ResolveTable).
         */
        private static LogicalPlan unresolvedWith(UnresolvedEqlRelation plan, List<NamedExpression> metadata, String message) {
            return plan.unresolvedMessage().equals(message) && metadata.equals(plan.metadataFields())
                ? plan
                : new UnresolvedEqlRelation(
                    plan.source(),
                    plan.indexPattern(),
                    plan.query(),
                    plan.options(),
                    plan.mode(),
                    plan.hasExplicitLimit(),
                    metadata,
                    message
                );
        }

        private static String shadowedByEqlColumnWarning(Source source, String field) {
            String location = source.viewName() == null
                ? Strings.format("Line %s:%s: ", source.lineNumber(), source.columnNumber())
                : Strings.format("Line %s:%s (in view [%s]): ", source.lineNumber(), source.columnNumber(), source.viewName());
            return Strings.format(
                "%sMapped field [%s] is shadowed by the EQL command's column of the same name; "
                    + "read it with FROM, or with JSON_EXTRACT on METADATA _source if the document stores it",
                location,
                field
            );
        }

        /**
         * Returns an error message if any declared METADATA field cannot be populated by the EQL delegate, else null.
         * The EQL response envelope carries only {@code _index}, {@code _id} and {@code _source} per event; FROM-known
         * fields outside that set (e.g. {@code _score}, {@code _version}) and unknown names/wildcards are rejected.
         */
        private static String validateEqlMetadata(List<NamedExpression> metadataFields) {
            // Not a static constant: EqlPageConverter must only initialize (and load EQL classes) for EQL queries.
            Set<String> supported = EqlPageConverter.SUPPORTED_METADATA;
            String hint = "supported metadata fields are " + supported.stream().sorted().toList();
            List<String> errors = new ArrayList<>();
            for (NamedExpression metadata : metadataFields) {
                switch (metadata) {
                    case MetadataAttribute ma -> {
                        if (supported.contains(ma.name()) == false) {
                            errors.add("metadata field [" + ma.name() + "] is not supported by the EQL command; " + hint);
                        }
                    }
                    // Left unresolved because no metadata name answers it: an unknown name or a wildcard (the EQL
                    // delegate resolves no custom tags). Read pattern(), not name() — name() throws on an unresolved node.
                    case UnresolvedMetadataAttributeExpression um -> errors.add("unknown metadata field [" + um.pattern() + "]; " + hint);
                    default -> throw new IllegalStateException("Unexpected metadata type: " + metadata.getClass().getName());
                }
            }
            return errors.isEmpty() ? null : String.join("; ", errors);
        }

        /**
         * Replaces a mapped column whose type the converter cannot extract with an {@link UnsupportedAttribute} (same UX as
         * {@code FROM}). Columns field-caps already turned unsupported ({@link UnsupportedAttribute} — itself a
         * {@link FieldAttribute} subtype) pass through untouched, preserving their original type info. Union-type conflicts
         * are diagnosed through the blessed {@link FieldAttribute#flagTypeConflicts()} path (the message names the ambiguity,
         * matching {@code FROM}). The remaining gate is on {@link DataType}: anything outside {@code CONVERTIBLE_TYPES} becomes
         * unsupported.
         */
        private static Attribute gateUnconvertibleType(Source source, Attribute attr) {
            // UnsupportedAttribute extends FieldAttribute; leave field-caps' own unsupported columns untouched.
            if (attr instanceof UnsupportedAttribute) {
                return attr;
            }
            // A union-type field (ambiguous type across indices) surfaces as a FieldAttribute with dataType
            // UNSUPPORTED; use the blessed FROM mechanism so the error names the conflict, not a generic EQL limit.
            if (attr instanceof FieldAttribute fa && fa.hasTypeConflicts()) {
                return fa.flagTypeConflicts();
            }
            if (attr instanceof FieldAttribute fa && EqlRelation.CONVERTIBLE_TYPES.contains(fa.dataType()) == false) {
                String typeName = fa.dataType().typeName();
                UnsupportedEsField field = new UnsupportedEsField(fa.name(), List.of(typeName), null, Map.of());
                // EqlPageConverter renders an unsupported column as null in every row.
                return new UnsupportedAttribute(
                    source,
                    null,
                    fa.name(),
                    field,
                    "EQL command does not yet support [" + typeName + "] fields",
                    null,
                    true
                );
            }
            return attr;
        }
    }

    /**
     * Resolves the transient {@link UnresolvedIpLocation} node produced by the parser into a fully-typed {@link IpLocation} node.
     * The output columns depend on the IP database schema, which is read from the {@link IpLocationResolution} carried by the
     * {@link AnalyzerContext}. That metadata is pre-fetched on the coordinator before analysis, so this rule never touches the
     * IP location service itself. If the service was unavailable, the database is unknown, or a requested property is invalid, the
     * node is left unresolved with a specific message, which the verifier turns into a failure.
     */
    private static class ResolveIpLocation extends ParameterizedAnalyzerRule<UnresolvedIpLocation, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(UnresolvedIpLocation plan, AnalyzerContext context) {
            IpLocationResolution ipLocationResolution = context.ipLocationResolution();
            if (ipLocationResolution.serviceAvailable() == false) {
                return plan.withUnresolvedMessage("IP_LOCATION command requires the IP location service to be available");
            }
            IpDataLookupInfo info = ipLocationResolution.databaseInfo(plan.databaseFile());
            if (info == null) {
                return plan.withUnresolvedMessage(
                    Strings.format(
                        "IP location database [%s] is not recognized. Use a bundled MaxMind/ipinfo filename "
                            + "(e.g. GeoLite2-City.mmdb, GeoIP2-City.mmdb, asn.mmdb) or register the file via the Manage IP Geolocation "
                            + "Database API.",
                        plan.databaseFile()
                    )
                );
            }

            SequencedMap<String, Class<?>> filteredOutputFields;
            List<String> properties = plan.properties();
            if (properties == null) {
                filteredOutputFields = info.getDefaultFields();
            } else {
                Set<DatabaseProperty> validProperties = DatabaseProperty.buildValidSet(info.getFields().keySet());
                filteredOutputFields = new LinkedHashMap<>();
                for (String property : properties) {
                    DatabaseProperty dp;
                    try {
                        dp = DatabaseProperty.parseProperty(validProperties, property);
                    } catch (IllegalArgumentException e) {
                        return plan.withUnresolvedMessage(e.getMessage());
                    }
                    Class<?> type = info.getFields().get(dp.fieldName());
                    assert type != null : "valid property [" + dp.fieldName() + "] has no type in the database fields map";
                    filteredOutputFields.put(dp.fieldName(), type);
                }
            }

            return IpLocation.createInitialInstance(
                plan.source(),
                plan.child(),
                plan.input(),
                plan.outputPrefix(),
                plan.databaseFile(),
                plan.firstOnly(),
                filteredOutputFields
            );
        }
    }

    private static class ResolveEnrich extends ParameterizedAnalyzerRule<Enrich, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(Enrich plan, AnalyzerContext context) {
            if (plan.policyName().resolved() == false) {
                // the policy does not exist
                return plan;
            }
            final String policyName = BytesRefs.toString(plan.policyName().fold(FoldContext.small() /* TODO remove me */));
            final var resolved = context.enrichResolution().getResolvedPolicy(plan.source());
            if (resolved != null) {
                var policy = new EnrichPolicy(resolved.matchType(), null, List.of(), resolved.matchField(), resolved.enrichFields());
                var matchField = plan.matchField() == null || plan.matchField() instanceof EmptyAttribute
                    ? new UnresolvedAttribute(plan.source(), policy.getMatchField())
                    : plan.matchField();
                List<NamedExpression> enrichFields = calculateEnrichFields(
                    plan.source(),
                    policyName,
                    mappingAsAttributes(plan.source(), resolved.mapping()),
                    plan.enrichFields(),
                    policy
                );
                return new Enrich(
                    plan.source(),
                    plan.child(),
                    plan.mode(),
                    plan.policyName(),
                    matchField,
                    policy,
                    resolved.concreteIndices(),
                    enrichFields
                );
            } else {
                // A policy failure would hide that a remote ENRICH after an EQL source or a dataset is rejected wherever the
                // policy lives.
                String error = plan.mode() == Enrich.Mode.REMOTE ? Enrich.remoteEnrichAfterCoordinatorSourceError(plan.child()) : null;
                if (error == null) {
                    error = context.enrichResolution().getError(plan.source());
                }
                var policyNameExp = new UnresolvedAttribute(plan.policyName().source(), policyName, error);
                return new Enrich(plan.source(), plan.child(), plan.mode(), policyNameExp, plan.matchField(), null, Map.of(), List.of());
            }
        }

        public static List<NamedExpression> calculateEnrichFields(
            Source source,
            String policyName,
            List<Attribute> mapping,
            List<NamedExpression> enrichFields,
            EnrichPolicy policy
        ) {
            Set<String> policyEnrichFieldSet = new HashSet<>(policy.getEnrichFields());
            Map<String, Attribute> fieldMap = mapping.stream()
                .filter(e -> policyEnrichFieldSet.contains(e.name()))
                .collect(Collectors.toMap(NamedExpression::name, Function.identity()));
            List<NamedExpression> result = new ArrayList<>();
            if (enrichFields == null || enrichFields.isEmpty()) {
                // use the policy to infer the enrich fields
                for (String enrichFieldName : policy.getEnrichFields()) {
                    result.add(createEnrichFieldExpression(source, policyName, fieldMap, enrichFieldName));
                }
            } else {
                for (NamedExpression enrichField : enrichFields) {
                    String enrichFieldName = Expressions.name(enrichField instanceof Alias a ? a.child() : enrichField);
                    NamedExpression field = createEnrichFieldExpression(source, policyName, fieldMap, enrichFieldName);
                    result.add(enrichField instanceof Alias a ? new Alias(a.source(), a.name(), field) : field);
                }
            }
            return result;
        }

        private static NamedExpression createEnrichFieldExpression(
            Source source,
            String policyName,
            Map<String, Attribute> fieldMap,
            String enrichFieldName
        ) {
            Attribute mappedField = fieldMap.get(enrichFieldName);
            if (mappedField == null) {
                String msg = "Enrich field [" + enrichFieldName + "] not found in enrich policy [" + policyName + "]";
                List<String> similar = StringUtils.findSimilar(enrichFieldName, fieldMap.keySet());
                if (CollectionUtils.isEmpty(similar) == false) {
                    msg += ", did you mean " + (similar.size() == 1 ? "[" + similar.get(0) + "]" : "any of " + similar) + "?";
                }
                return new UnresolvedAttribute(source, enrichFieldName, msg);
            } else {
                return new ReferenceAttribute(source, null, enrichFieldName, mappedField.dataType(), Nullability.TRUE, null, false);
            }
        }
    }

    private static class ResolveLookupTables extends ParameterizedAnalyzerRule<Lookup, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(Lookup lookup, AnalyzerContext context) {
            // the parser passes the string wrapped in a literal
            Source source = lookup.source();
            Expression tableNameExpression = lookup.tableName();
            String tableName = BytesRefs.toString(tableNameExpression.fold(FoldContext.small() /* TODO remove me */));
            Map<String, Map<String, Column>> tables = context.configuration().tables();
            LocalRelation localRelation = null;

            if (tables.containsKey(tableName) == false) {
                String message = "Unknown table [" + tableName + "]";
                // typos check
                List<String> potentialMatches = StringUtils.findSimilar(tableName, tables.keySet());
                if (CollectionUtils.isEmpty(potentialMatches) == false) {
                    message = UnresolvedAttribute.errorMessage(tableName, potentialMatches).replace("column", "table");
                }
                tableNameExpression = new UnresolvedAttribute(tableNameExpression.source(), tableName, message);
            }
            // wrap the table in a local relationship for idiomatic field resolution
            else {
                localRelation = tableMapAsRelation(source, tables.get(tableName));
                // postpone the resolution for ResolveRefs
            }

            return new Lookup(source, lookup.child(), tableNameExpression, lookup.matchFields(), localRelation);
        }

        private LocalRelation tableMapAsRelation(Source source, Map<String, Column> mapTable) {
            Block[] blocks = new Block[mapTable.size()];

            List<Attribute> attributes = new ArrayList<>(blocks.length);
            int i = 0;
            for (Map.Entry<String, Column> entry : mapTable.entrySet()) {
                String name = entry.getKey();
                Column column = entry.getValue();
                // create a fake ES field - alternative is to use a ReferenceAttribute
                EsField field = new EsField(name, column.type(), Map.of(), false, false, EsField.TimeSeriesFieldType.UNKNOWN);
                attributes.add(new FieldAttribute(source, null, null, name, field));
                // prepare the block for the supplier
                blocks[i++] = column.values();
            }
            LocalSupplier supplier = LocalSupplier.of(blocks.length > 0 ? new Page(blocks) : new Page(0));
            return new LocalRelation(source, attributes, supplier);
        }
    }

    private static class VerifyTimeSeries extends ParameterizedAnalyzerRule<TimeSeriesAggregate, AnalyzerContext> {

        @Override
        protected boolean skipResolved() {
            return false;
        }

        @Override
        protected LogicalPlan rule(TimeSeriesAggregate plan, AnalyzerContext context) {
            if (plan.childrenResolved() == false) {
                return plan;
            }
            Failures failures = new Failures();
            plan.verify(failures);
            verifyTimeBucketBounds(plan, failures);
            if (failures.hasFailures()) {
                throw new VerificationException(failures);
            }
            return plan;
        }

        /**
         * {@link TranslateTimeSeriesAggregate} calls {@code TBucket}/{@code TStep} {@code surrogate()}
         * later in this batch, which requires timestamp bounds. Validate them here so missing bounds
         * fail with a verification error instead of tripping the surrogate invariant.
         */
        private static void verifyTimeBucketBounds(TimeSeriesAggregate plan, Failures failures) {
            Set<NameId> groupingIds = new HashSet<>();
            for (Expression grouping : plan.groupings()) {
                if (grouping instanceof NamedExpression named) {
                    groupingIds.add(named.id());
                }
            }
            plan.child().forEachExpressionUp(NamedExpression.class, e -> {
                if (groupingIds.contains(e.id())) {
                    verifyTimeBucketBounds(e, plan, failures);
                }
            });
            for (Expression grouping : plan.groupings()) {
                if (grouping instanceof NamedExpression named) {
                    verifyTimeBucketBounds(named, plan, failures);
                }
            }
        }

        private static void verifyTimeBucketBounds(NamedExpression expression, TimeSeriesAggregate plan, Failures failures) {
            for (Expression child : expression.children()) {
                if (child instanceof TBucket tbucket && plan.timestamp() != null && plan.timestamp().semanticEquals(tbucket.timestamp())) {
                    tbucket.postAnalysisVerification(failures);
                } else if (child instanceof TStep tstep && plan.timestamp() != null && plan.timestamp().semanticEquals(tstep.timestamp())) {
                    tstep.postAnalysisVerification(failures);
                }
            }
        }
    }

    private static class ResolveAndVerifyPromqlRefs extends ParameterizedAnalyzerRule<LogicalPlan, AnalyzerContext> {
        private static final Logger log = LogManager.getLogger(ResolveAndVerifyPromqlRefs.class);

        @Override
        protected LogicalPlan rule(LogicalPlan plan, AnalyzerContext context) {
            if (plan.childrenResolved() == false) {
                return plan;
            }
            final List<Attribute> childrenOutput = new ArrayList<>();
            for (LogicalPlan child : plan.children()) {
                var output = child.output();
                childrenOutput.addAll(output);
            }
            if (plan instanceof TimeSeriesCollapse tsc) {
                Failures failures = new Failures();
                tsc.verify(failures);
                if (failures.hasFailures()) {
                    throw new VerificationException(failures);
                }
                return tsc;
            }
            if (plan instanceof PromqlCommand promql) {
                return resolvePromql(promql, childrenOutput).transformDown(PromqlCommand.class, p -> {
                    Failures failures = new Failures();
                    p.verify(
                        failures,
                        context.maxBranchCountPerMerge(),
                        context.maxBranchCountPerMergeLimitSource(),
                        PromqlCommand.enableTsMetaFunctions(context.minimumVersion())
                    );
                    if (failures.hasFailures()) {
                        throw new VerificationException(failures);
                    }
                    return p;
                });
            }
            return plan;
        }

        private LogicalPlan resolvePromql(PromqlCommand promql, List<Attribute> childrenOutput) {
            LogicalPlan promqlPlan = promql.promqlPlan();
            List<Attribute> derived = derivedLabels(promqlPlan);

            // References against the stored labels (childrenOutput): a vector selector always matches on the labels as they
            // are stored, regardless of any relabeling applied downstream.
            Function<UnresolvedAttribute, Expression> storedScope = ua -> promqlLabel(
                ua.name(),
                ResolveRefs.maybeResolveAttribute(ua, childrenOutput, log),
                childrenOutput
            );

            // A label a node names apart from the dimension holding it (see namedLabel) is one attribute for the whole command.
            Map<String, Attribute> named = new HashMap<>();

            if (derived.isEmpty()) {
                return promql.withPromqlPlan(promqlPlan.transformDown(node -> resolvePromqlNode(node, storedScope, childrenOutput, named)))
                    .transformExpressionsOnly(UnresolvedAttribute.class, storedScope);
            }

            // A label_replace/label_join destination, a count_values value label, or a label of an absent result is a derived
            // label that overwrites (shadows) any stored label of the same name (a dimension or __name__). Shadowing is
            // positional: a reference sees a derived label only when the node deriving it lies within the vector the reference
            // consumes - i.e. strictly below the reference's node. So each node resolves against the stored labels shadowed by
            // the labels derived in its own child subtree(s): a selector's matchers, and any reference below a deriving node,
            // bind to the stored label, while an enclosing by(dst) binds to the derived label. When several nodes on one path
            // derive the same label the outermost (last-applied) one wins, so same-named derived labels are collapsed keeping
            // the shallowest - which also keeps an enclosing by(dst) from seeing two same-named attributes. childrenOutput is
            // a fresh per-call list, so this is local to this command. The labels of an absent result are visible to the nodes
            // above it only.
            LogicalPlan resolvedPlan = promqlPlan.transformDown(node -> {
                if (node instanceof Selector) {
                    return resolvePromqlNode(node, storedScope, childrenOutput, named);
                }
                List<Attribute> scope = shadowedResolutionScope(childrenOutput, activeDerivedLabels(node));
                return resolvePromqlNode(
                    node,
                    ua -> promqlLabel(ua.name(), ResolveRefs.maybeResolveAttribute(ua, scope, log), scope),
                    childrenOutput,
                    named
                );
            });

            // The command's own output contract sees the full derived label set: every derived label, same nearest-wins collapse.
            List<Attribute> outputScope = shadowedResolutionScope(childrenOutput, collapseByName(derived));
            return promql.withPromqlPlan(resolvedPlan)
                .transformExpressionsOnly(UnresolvedAttribute.class, ua -> ResolveRefs.maybeResolveAttribute(ua, outputScope, log));
        }

        /**
         * Resolves a PromQL node's references: a selector's metric against the stored fields as they are and its matchers
         * as labels (see {@link #promqlLabel}), which read the stored label. Any other node names its labels (see
         * {@link #namedLabel}).
         */
        private static LogicalPlan resolvePromqlNode(
            LogicalPlan node,
            Function<UnresolvedAttribute, Expression> labelScope,
            List<Attribute> childrenOutput,
            Map<String, Attribute> named
        ) {
            if (node instanceof Selector selector) {
                Expression series = selector.series();
                return node.transformExpressionsOnly(
                    UnresolvedAttribute.class,
                    ua -> ua == series ? ResolveRefs.maybeResolveAttribute(ua, childrenOutput, log) : labelScope.apply(ua)
                );
            }
            return node.transformExpressionsOnly(UnresolvedAttribute.class, ua -> namedLabel(ua, labelScope.apply(ua), named));
        }

        /**
         * A PromQL label reference that resolved to a metric binds to the dimension of that label name instead: Prometheus remote
         * write maps both labels and metrics as passthrough objects, with metrics on top, so a metric named like a label
         * ({@code status}) would otherwise shadow the label under its bare name.
         */
        private static Expression promqlLabel(String name, Expression resolved, List<Attribute> scope) {
            if (resolved instanceof FieldAttribute field && field.isMetric()) {
                for (Attribute candidate : scope) {
                    if (candidate instanceof FieldAttribute dimension
                        && dimension.isDimension()
                        && PromqlLabels.labelName(dimension).equals(name)) {
                        return dimension;
                    }
                }
            }
            return resolved;
        }

        /**
         * The attribute of a label a node names, as a grouping does. The node outputs the label under the name the query
         * gives it, so a label bound to a dimension of another name ({@code status} to {@code labels.status}, see
         * {@link #promqlLabel}) is a reference of the label's own name, and the translation reads the dimension for it by
         * that name.
         */
        private static Expression namedLabel(UnresolvedAttribute ua, Expression label, Map<String, Attribute> named) {
            if (label instanceof FieldAttribute dimension && dimension.name().equals(ua.name()) == false) {
                return named.computeIfAbsent(
                    ua.name(),
                    name -> new ReferenceAttribute(ua.source(), null, name, dimension.dataType(), dimension.nullable(), new NameId(), false)
                );
            }
            return label;
        }

        /**
         * The derived labels visible to {@code node}'s own expressions: the labels derived within the vector the node
         * consumes - in its child subtree(s) - collapsed by label name keeping the shallowest (outermost, last-applied)
         * match, so a label derived more than once on a path resolves to the one that wins in PromQL.
         */
        private static List<Attribute> activeDerivedLabels(LogicalPlan node) {
            List<Attribute> derived = new ArrayList<>();
            for (LogicalPlan child : node.children()) {
                derived.addAll(derivedLabels(child));
            }
            return collapseByName(derived);
        }

        /**
         * The labels derived in {@code plan} - relabel destinations, {@code count_values} value labels, and the labels of an
         * {@code absent} result - in pre-order (ancestors before descendants).
         */
        private static List<Attribute> derivedLabels(LogicalPlan plan) {
            List<Attribute> derived = new ArrayList<>();
            plan.forEachDown(node -> {
                if (node instanceof MetadataManipulationFunction relabel) {
                    derived.add(relabel.destination());
                } else if (node instanceof CountValuesAggregate countValues) {
                    derived.add(countValues.valueLabel());
                } else if (node instanceof AbsentFunction absent) {
                    derived.addAll(absent.output());
                }
            });
            return derived;
        }

        /**
         * The derived labels collapsed to one per label name keeping the first. The input is in pre-order (ancestors before
         * descendants), so "first" is the shallowest/outermost one - in PromQL the last-applied derivation wins when a label
         * is derived more than once on a path.
         */
        private static List<Attribute> collapseByName(List<Attribute> derived) {
            List<Attribute> collapsed = new ArrayList<>(derived.size());
            Set<String> seen = new HashSet<>();
            for (Attribute label : derived) {
                // Keyed like shadowedResolutionScope, so `labels.x` and a bare `x` name the same label.
                if (seen.add(PromqlLabels.labelName(label))) {
                    collapsed.add(label);
                }
            }
            return collapsed;
        }

        /**
         * The attribute resolution scope for a PromQL command that derives labels: each derived destination shadows any
         * stored label of the same name. Stored attributes whose canonical name collides with a destination are dropped and
         * the destinations added, so an enclosing {@code by(dst)}/{@code KEEP dst} binds unambiguously to the derived label
         * (a bare destination would otherwise collide with the stored label's bare passthrough alias).
         */
        private static List<Attribute> shadowedResolutionScope(List<Attribute> childrenOutput, List<Attribute> destinations) {
            Set<String> shadowed = new HashSet<>();
            for (Attribute destination : destinations) {
                shadowed.add(PromqlLabels.labelName(destination));
            }
            List<Attribute> scope = new ArrayList<>(childrenOutput.size() + destinations.size());
            for (Attribute attribute : childrenOutput) {
                if (shadowed.contains(PromqlLabels.labelName(attribute)) == false) {
                    scope.add(attribute);
                }
            }
            scope.addAll(destinations);
            return scope;
        }
    }

    /**
     * A conversion of a field of a type ES|QL doesn't support is {@code null}, as for any other type the conversion can't convert. An
     * {@link UnsupportedAttribute} is never resolved, so the conversion couldn't resolve over it: the field the conversion reads is
     * replaced by a {@link FieldAttribute} that is {@code null}, as {@code unmapped_fields="nullify"} makes them, with the id of the
     * unsupported one. A new attribute would make the name ambiguous, and the id keeps the reference to the field in the plan, so it
     * must still appear in the {@code BY} of a {@code STATS}, for example.
     * <p>
     * The field is not replaced anywhere else, and it stays unsupported there. A field with a custom message is not unsupported
     * because of its type, but because of an error that casting doesn't solve, like a type conflict.
     * </p>
     * <p>
     * Idempotent, as the plan can be analyzed again with the attributes that the first time left: it only replaces an unsupported
     * attribute, and the replacement is not one. The warning is deduplicated with the others of the analysis, and only sent if the
     * query is valid.
     * </p>
     */
    private static class NullifyUnsupportedFieldsOfConversions extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            if (context.minimumVersion().supports(ConvertFunction.LENIENT_CAST) == false) {
                return plan;
            }
            Set<NameId> hiddenByDedup = hiddenColumns(plan, Dedup.class);
            // FORK doesn't push conversions into its branches yet, so a conversion after it can't read the values either. Failing
            // instead of returning null keeps the support for it from changing the results of a query.
            Set<NameId> hiddenByFork = hiddenColumns(plan, Fork.class);
            return plan.transformExpressionsUp(Expression.class, e -> nullifyInput(e, hiddenByDedup, hiddenByFork, context));
        }

        /**
         * The columns that a node of the given type outputs for a field that has an unsupported type in some indices only: a
         * conversion above the node can't read the values that the field has below it. Found by name below the node, as a union of
         * subqueries doesn't keep the ids.
         */
        private static Set<NameId> hiddenColumns(LogicalPlan plan, Class<? extends LogicalPlan> type) {
            Set<NameId> hidden = new HashSet<>();
            plan.forEachDown(type, node -> {
                // The columns of an unresolved node aren't known yet: nothing above it reads them, and a later pass finds it resolved
                if (node.childrenResolved() == false) {
                    return;
                }
                Set<String> partlyUnsupported = new HashSet<>();
                node.forEachDown(EsRelation.class, relation -> {
                    for (Attribute a : relation.output()) {
                        if (a instanceof FieldAttribute fa && fa.hasTypeConflicts() && fa.isAlwaysNull()) {
                            partlyUnsupported.add(a.name());
                        }
                    }
                });
                if (partlyUnsupported.isEmpty() == false) {
                    for (Attribute a : node.output()) {
                        if (partlyUnsupported.contains(a.name())) {
                            hidden.add(a.id());
                        }
                    }
                }
            });
            return hidden;
        }

        private static Expression nullifyInput(Expression e, Set<NameId> hiddenByDedup, Set<NameId> hiddenByFork, AnalyzerContext context) {
            if (e instanceof ConvertFunction convert
                && convert.lenientOnInputType()
                && convert.field() instanceof UnsupportedAttribute unsupported
                && unsupported.hasCustomMessage() == false
                && hiddenByFork.contains(unsupported.id()) == false) {
                // Not the source text: a cast copied into the branches of a union of subqueries reads a column whose text is the FROM
                String name = unsupported.name();
                String types = String.join(", ", unsupported.originalTypes());
                context.deferredHeaderWarnings()
                    .add(
                        hiddenByDedup.contains(unsupported.id())
                            ? Strings.format(
                                "DEDUP returns null for [%s], which has type [%s] in some indices; "
                                    + "cast it before DEDUP to keep its values.",
                                name,
                                types
                            )
                            : Strings.format(
                                "[%s] of type [%s] cannot be converted to [%s] and will be null.",
                                name,
                                types,
                                e.dataType().nameUpper()
                            )
                    );
                List<Expression> children = new ArrayList<>(e.children());
                children.set(
                    0,
                    new FieldAttribute(
                        unsupported.source(),
                        null,
                        unsupported.qualifier(),
                        unsupported.name(),
                        new MissingEsField(unsupported.name()),
                        Nullability.TRUE,
                        unsupported.id(),
                        false
                    )
                );
                return e.replaceChildren(children);
            }
            return e;
        }
    }

    /**
     * Consumes {@link UnresolvedMetadata} nodes emitted by the parser and null-injects any
     * outer {@code METADATA} field that is absent from a branch's output.
     * Includes fields with wildcard patterns.
     * <p>
     * The wrapper is only consumed once its child is fully resolved: deciding whether a field is "absent" requires the
     * child's final output, and before {@code ResolveRefs} has run a child ending in e.g. {@code KEEP *} still reports
     * an unresolved star in its output. Until then the wrapper is left in place. While a requested field is missing it
     * is unresolved and keeps its parents from resolving against an output that will still gain columns; once nothing
     * is left to inject it is transparent (see {@link UnresolvedMetadata#expressionsResolved()}) and is stripped here,
     * which is why this rule does not skip resolved nodes. If it is never consumed the {@link Verifier} reports it,
     * being {@link Unresolvable}, instead of the plan reaching the physical planner.
     */
    private static class InjectOuterMetadataForSubqueries extends ParameterizedAnalyzerRule<UnresolvedMetadata, AnalyzerContext> {

        @Override
        protected boolean skipResolved() {
            return false;
        }

        @Override
        protected LogicalPlan rule(UnresolvedMetadata unresolvedMetadata, AnalyzerContext context) {
            LogicalPlan child = unresolvedMetadata.child();

            // ExternalRelation owns its METADATA binding end-to-end; strip the wrapper and let it stand.
            if (child instanceof ExternalRelation) {
                return child;
            }

            List<NamedExpression> metadataFields = ResolveTable.resolveMetadata(unresolvedMetadata.metadataFields(), context);
            // If anything remains unresolved, skip injection so the Verifier can throw an error.
            if (metadataFields.stream().anyMatch(f -> f.resolved() == false)) {
                return unresolvedMetadata;
            }

            // The child's output is not final yet (e.g. wildcard projections still unexpanded); try again on the next pass.
            // Keep the resolved fields so the wrapper can tell whether it is transparent in the meantime.
            if (child.resolved() == false) {
                return metadataFields.equals(unresolvedMetadata.metadataFields())
                    ? unresolvedMetadata
                    : new UnresolvedMetadata(unresolvedMetadata.source(), child, metadataFields);
            }

            if (metadataFields.isEmpty()) {
                // Nothing to inject; just strip the wrapper.
                return child;
            }

            Source src = unresolvedMetadata.source();
            if (child instanceof UnionAll unionAll) {
                // Multi-source: inject into each branch that is missing the field.
                List<LogicalPlan> newChildren = new ArrayList<>(unionAll.children().size());
                boolean changed = false;
                for (LogicalPlan branch : unionAll.children()) {
                    LogicalPlan injected = injectMissing(branch, metadataFields, src);
                    newChildren.add(injected);
                    if (injected != branch) {
                        changed = true;
                    }
                }
                return changed ? unionAll.replaceChildren(newChildren) : child;
            } else {
                // Single source: inject directly.
                return injectMissing(child, metadataFields, src);
            }
        }

        /** Wraps {@code plan} in {@code Eval(null AS field, ...)} for each metadata field absent from its output. */
        private static LogicalPlan injectMissing(LogicalPlan plan, List<NamedExpression> metadataFields, Source src) {
            Set<String> present = plan.output().stream().map(Attribute::name).collect(Collectors.toSet());
            List<Alias> nullFills = new ArrayList<>();
            for (NamedExpression field : metadataFields) {
                if (field.resolved() == false) {
                    continue;
                }
                if (present.contains(field.name()) == false) {
                    nullFills.add(new Alias(src, field.name(), new Literal(src, null, field.dataType())));
                }
            }
            return nullFills.isEmpty() ? plan : new Eval(src, plan, nullFills);
        }
    }

    public static class ResolveRefs extends ParameterizedAnalyzerRule<LogicalPlan, AnalyzerContext> {
        private static final Logger log = LogManager.getLogger(ResolveRefs.class);

        /**
         * {@code KEEP}/{@code DROP}/{@code RENAME} read {@code unmapped_fields} off the context. A view definition's own
         * {@code SET} has to be that value inside its branch, and the caller's value must not be, so the walk passes a
         * context carrying that view's mode into the branch. With no views this is the ordinary bottom-up resolution.
         */
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            if (context.viewSettings().isEmpty()) {
                return super.apply(plan, context);
            }
            return applyInViewScope(plan, context);
        }

        private LogicalPlan applyInViewScope(LogicalPlan plan, AnalyzerContext context) {
            List<LogicalPlan> children = plan.children();
            List<LogicalPlan> newChildren = new ArrayList<>(children.size());
            boolean changed = false;
            for (int i = 0; i < children.size(); i++) {
                AnalyzerContext childContext = context;
                if (plan instanceof BranchPlan branchPlan && branchPlan.isViewBranch(i)) {
                    childContext = context.withUnmappedResolution(
                        resolutionForView(context, branchPlan.branchIdentity(i).settingsViewName())
                    );
                }
                LogicalPlan newChild = applyInViewScope(children.get(i), childContext);
                changed |= newChild != children.get(i);
                newChildren.add(newChild);
            }
            LogicalPlan current = changed ? plan.replaceChildren(newChildren) : plan;
            if (current.analyzed() || current.resolved()) {
                return current;
            }
            return rule(current, context);
        }

        private static UnmappedResolution resolutionForView(AnalyzerContext context, String viewName) {
            return ViewQuerySettings.forView(viewName, context.viewSettings()).unmappedFields();
        }

        @Override
        protected LogicalPlan rule(LogicalPlan plan, AnalyzerContext context) {
            if (plan.childrenResolved() == false) {
                return plan;
            }
            // TODO: assess if building this list is still required ahead of the switch, or if it can be done per command only where needed
            final List<Attribute> childrenOutput = new ArrayList<>();

            // Gather all the children's output in case of non-unary plans; even for unaries, we need to copy because we may mutate this to
            // simplify resolution of e.g. RENAME.
            for (LogicalPlan child : plan.children()) {
                var output = child.output();
                childrenOutput.addAll(output);
            }

            // Nested fields are synthetic, so ordinary resolution cannot see them. Point NESTED_ANY at that schema first.
            plan = BindNestedAny.scope(plan, childrenOutput);

            boolean readChildren = ChildReads.enabled(context);
            var resolved = switch (plan) {
                case Aggregate a -> resolveAggregate(a, childrenOutput, readChildren);
                case Completion c -> resolveCompletion(c, childrenOutput, readChildren);
                case Drop d -> resolveDrop(d, context.unmappedResolution());
                case Rename r -> resolveRename(r, context.unmappedResolution());
                case Keep k -> resolveKeep(k, context.unmappedResolution());
                case MergePlan mergePlan -> resolveMergePlan(mergePlan, context);
                case Eval p -> resolveEval(p, childrenOutput, readChildren);
                case Enrich p -> resolveEnrich(p, childrenOutput);
                case MvExpand p -> resolveMvExpand(p, childrenOutput);
                case NestedExpand p -> resolveNestedExpand(p, childrenOutput, context);
                case Lookup l -> resolveLookup(l, childrenOutput);
                case LookupJoin j -> resolveLookupJoin(j, context);
                case AbstractInSubqueryJoin sj -> resolveInSubqueryJoin(sj);
                case SubqueryJoin sj -> resolveSubqueryJoin(sj);
                case FillNull f -> resolveFillNull(f, context);
                case Fuse fuse -> resolveFuse(fuse, childrenOutput);
                case Rerank r -> resolveRerank(r, childrenOutput, context, readChildren);
                case Decision d -> resolveDecision(d, childrenOutput, context, readChildren);
                case Row row -> resolveRow(row);
                case MMR mmr -> resolveMMR(mmr, childrenOutput);
                case DenseVector e -> resolveDenseVector(e, childrenOutput);
                default -> resolveExpressions(plan, childrenOutput, readChildren ? namesOfColumns(plan) : null);
            };

            return resolved;
        }

        /**
         * For a command without a resolver of its own that takes expressions: the names in it that are in the place of a column and
         * not of an expression, such as the name of a column that it adds. {@code null} for every other command, which takes the
         * names of columns only. A child of a map-like column, see {@link ChildReads}, is read where a command takes an expression.
         */
        @Nullable
        private static List<Expression> namesOfColumns(LogicalPlan plan) {
            return switch (plan) {
                case Filter filter -> List.of();
                case OrderBy orderBy -> List.of();
                case RegexExtract regexExtract -> List.of();
                case LimitBy limitBy -> List.of();
                case CompoundOutputEval<?> compoundOutputEval -> List.of();
                case UnresolvedIpLocation ipLocation -> List.of(ipLocation.outputPrefix());
                // The groupings are expressions; the value and the key are names of columns, like the two columns that it adds
                case ChangePoint changePoint -> List.of(
                    changePoint.value(),
                    changePoint.key(),
                    changePoint.targetType(),
                    changePoint.targetPvalue()
                );
                default -> null;
            };
        }

        /**
         * What {@code ua} means where a command takes an expression: the column of that name, else the child of that name of a
         * map-like column of {@code scope}, see {@link ChildReads}. Else {@code unresolved}, which is {@code ua} as the lookup of
         * the column left it.
         */
        private static Expression orChildRead(Attribute unresolved, UnresolvedAttribute ua, List<Attribute> scope, boolean readChildren) {
            if (readChildren && unresolved instanceof UnresolvedAttribute) {
                Expression read = ChildReads.read(ua, scope);
                if (read != null) {
                    return read;
                }
            }
            return unresolved;
        }

        /**
         * Resolves {@code ua} where a command takes an expression: to the column of that name in {@code scope}, else to the child
         * of that name, see {@link #orChildRead}. A place that takes the name of a column looks up the column only, with
         * {@link #maybeResolveAttribute}.
         */
        private Expression resolveName(UnresolvedAttribute ua, List<Attribute> scope, boolean readChildren) {
            return orChildRead(maybeResolveAttribute(ua, scope), ua, scope, readChildren);
        }

        /**
         * Binds {@code NESTED_EXPAND} to a mapped nested collection, or to a dataset's list column. An unknown name stays
         * unresolved, so the verifier reports it like any other unknown column. A name that exists but is not nested fails here.
         */
        private LogicalPlan resolveNestedExpand(NestedExpand expand, List<Attribute> childrenOutput, AnalyzerContext context) {
            if (expand.bound()) {
                return expand;
            }
            NamedExpression target = expand.target();
            String name = target.name();
            Attribute column = CollectionColumnBoundary.column(childrenOutput, name);
            // An index's collection is found through its column, which a node without the nested type gives as unsupported. That
            // type is newer than the command, so this also covers the nodes that cannot run it.
            if (column instanceof DatasetNestedAttribute == false
                && context.minimumVersion().supports(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE) == false
                && CollectionColumnBoundary.mapsACollection(expand.child())) {
                throw nestedExpandError(target, "NESTED_EXPAND requires all nodes to support the nested type");
            }
            // The plan can only run if every node can read and serialize the command
            if (context.minimumVersion().supports(NestedExpand.VERSION) == false) {
                throw nestedExpandError(target, "NESTED_EXPAND requires all nodes to support nested expansion");
            }
            if (column instanceof DatasetNestedAttribute dataset) {
                return expandDatasetColumn(expand, dataset);
            }
            if (column != null
                && column.dataType() == DataType.NESTED
                && NestedRowChecks.mergeBelow(expand.child()) != null
                && CollectionColumnBoundary.mapsACollection(expand.child())) {
                throw nestedExpandError(target, NestedRowChecks.afterAMerge(name));
            }
            if (column != null && NestedRowChecks.collectionOfALookupIndex(expand.child(), column)) {
                throw nestedExpandError(
                    target,
                    "NESTED_EXPAND cannot read [" + name + "] from a LOOKUP JOIN index; that index's documents are not the rows being read"
                );
            }
            IndexNestedAttribute collection = column == null ? null : NestedRowChecks.collectionOfTheRows(expand.child(), column);
            if (collection == null) {
                if (readsDataset(expand.child())) {
                    checkNotADatasetColumn(expand, childrenOutput);
                }
                failForANonCollection(expand, childrenOutput);
                return resolveExpressions(expand, childrenOutput);
            }
            String path = collection.fieldPath();
            checkNestedExpandReadsInputRows(expand.child(), target, "nested documents");
            List<Attribute> expanded = new ArrayList<>();
            List<String> paths = new ArrayList<>();
            Map<String, FieldAttribute> runtimeParents = runtimeFieldsOfTheParent(childrenOutput, collection.field(), expand.child());
            boolean copy = NestedRowChecks.isACopy(expand.child(), collection);
            for (Map.Entry<String, List<EsField>> child : collection.childFields().entrySet()) {
                assert child.getValue().size() == 1 : "a child of an index's collection is one field: " + child;
                EsField field = child.getValue().getFirst();
                // A collection inside the collection is not expanded
                if (field instanceof NestedEsField) {
                    continue;
                }
                String relative = child.getKey();
                // A key of a flattened child is there because the query names it, which may be a column other than this copy.
                // TODO: read the keys the query names through this copy once a name has a scope, see #171053
                if (copy && isUnderFlattenedField(collection.field(), relative)) {
                    continue;
                }
                String childName = name + "." + relative;
                String parentName = childName.substring(0, childName.lastIndexOf('.'));
                FieldAttribute expandedChild = FieldAttribute.ofMappedField(expand.source(), parentName, childName, field, false);
                paths.add(relative);
                FieldAttribute parentField = runtimeParents.get(path + "." + relative);
                if (parentField == null) {
                    expanded.add(expandedChild);
                    continue;
                }
                // Some indices read the name from the parent and others from the children, so it is unsupported: the expansion
                // does not stop, and using the name is an error
                String message = "NESTED_EXPAND cannot read ["
                    + childName
                    + "]: it is a runtime field in some indices and a field of nested ["
                    + path
                    + "] in others";
                List<String> types = new TreeSet<>(List.of(parentField.dataType().typeName(), expandedChild.dataType().typeName())).stream()
                    .toList();
                expanded.add(new UnsupportedAttribute(expand.source(), childName, new UnsupportedEsField(childName, types), message));
            }
            return new NestedExpand(expand.source(), expand.child(), null, path, expanded, paths);
        }

        /**
         * The columns of the runtime fields that some index names under {@code collection}, by name. A column of a LOOKUP JOIN
         * index is not one, as its documents are not the rows being read.
         */
        private static Map<String, FieldAttribute> runtimeFieldsOfTheParent(
            List<Attribute> output,
            NestedEsField collection,
            LogicalPlan input
        ) {
            Map<String, FieldAttribute> parents = new HashMap<>();
            for (Attribute attribute : output) {
                if (attribute instanceof FieldAttribute field
                    && field.synthetic() == false
                    && collection.parentRuntimeFields().contains(field.name())
                    && NestedRowChecks.fromLookupIndex(input, field.id()) == false) {
                    parents.putIfAbsent(field.name(), field);
                }
            }
            return parents;
        }

        /**
         * Whether the child {@code relative} of {@code collection} is under a child that is {@code flattened}, in any index, as a key
         * of it is.
         */
        private static boolean isUnderFlattenedField(NestedEsField collection, String relative) {
            for (int dot = relative.indexOf('.'); dot > 0; dot = relative.indexOf('.', dot + 1)) {
                EsField ancestor = collection.child(relative.substring(0, dot));
                if (ancestor != null
                    && (ancestor.getDataType() == DataType.FLATTENED
                        || (ancestor instanceof TypeConflictedField conflict && conflict.types().contains(DataType.FLATTENED)))) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Fails for a name that no collection column of the input is, saying why it cannot be expanded here: it is a collection inside
         * the collection of a column, or it is a value or an object. An unknown name is left to the verifier.
         */
        private static void failForANonCollection(NestedExpand expand, List<Attribute> childrenOutput) {
            NamedExpression target = expand.target();
            String name = target.name();
            for (int dot = name.lastIndexOf('.'); dot > 0; dot = name.lastIndexOf('.', dot - 1)) {
                Attribute column = CollectionColumnBoundary.column(childrenOutput, name.substring(0, dot));
                if (column != null
                    && NestedAttribute.of(column) instanceof IndexNestedAttribute collection
                    && collection.field().child(name.substring(dot + 1)) instanceof NestedEsField) {
                    throw nestedExpandError(target, "NESTED_EXPAND supports one nesting level");
                }
            }
            Attribute column = CollectionColumnBoundary.column(childrenOutput, name);
            if (column instanceof FieldAttribute field && field.hasTypeConflicts()) {
                throw nestedExpandError(target, ((UnsupportedAttribute) field.flagTypeConflicts()).unresolvedMessage());
            }
            if (childrenOutput.stream().anyMatch(a -> inNestedPath(a.name(), name))) {
                throw nestedExpandError(target, "NESTED_EXPAND requires a mapped nested field, not [" + name + "]");
            }
        }

        /** Fails for a column that is not a list of structs or has lost its field, and for a name that has columns below it. */
        private static void checkNotADatasetColumn(NestedExpand expand, List<Attribute> childrenOutput) {
            String name = expand.target().name();
            // An index's field is left to the check of mapped fields
            if (childrenOutput.stream().noneMatch(a -> a instanceof FieldAttribute == false && inNestedPath(a.name(), name))) {
                return;
            }
            throw notAListOfStructs(
                expand,
                lostItsField(expand.child(), name)
                    ? ", or it comes from a FORK, a JOIN subquery or several sources; use NESTED_EXPAND there instead"
                    : ""
            );
        }

        /** Whether a dataset is among the sources of the plan's columns. An IN subquery only filters, so it is not one. */
        private static boolean readsDataset(LogicalPlan plan) {
            if (plan instanceof AbstractInSubqueryJoin in) {
                return readsDataset(in.left());
            }
            return plan instanceof ExternalRelation || plan.children().stream().anyMatch(ResolveRefs::readsDataset);
        }

        /** Whether a list or map of that name went through a plan whose output does not keep its field. */
        private static boolean lostItsField(LogicalPlan plan, String name) {
            boolean listOrMap = plan.output()
                .stream()
                .anyMatch(a -> a.name().equals(name) && (a.dataType() == UNSUPPORTED || a.dataType() == DataType.NESTED));
            return plan.anyMatch(p -> {
                if (p instanceof SubqueryJoin == false && (p instanceof MergePlan == false || p.children().size() == 1)) {
                    return false;
                }
                List<Attribute> inBranches = p.children()
                    .stream()
                    .flatMap(branch -> branch.output().stream())
                    .filter(a -> a.name().equals(name))
                    .toList();
                // A column renamed since is only known by its type
                return inBranches.isEmpty() ? listOrMap : inBranches.stream().anyMatch(DatasetNestedAttribute.class::isInstance);
            });
        }

        private static VerificationException notAListOfStructs(NestedExpand expand, String hint) {
            String message = "NESTED_EXPAND cannot read [" + expand.target().name() + "]: it is not a list of structs" + hint;
            return nestedExpandError(expand.target(), message);
        }

        /** Binds {@code NESTED_EXPAND} to a dataset's list column, whose field describes the elements. */
        private static LogicalPlan expandDatasetColumn(NestedExpand expand, DatasetNestedAttribute column) {
            if (column.isExpandable() == false) {
                throw notAListOfStructs(expand, "");
            }
            // The same field in the same place, both of which a rename keeps: one source may describe two lists with one
            // field, and a top-level list may be named like the path of a list inside another column. Only an expansion of the rows
            // this one reads counts, and not one in an IN subquery or another join's right side
            if (NestedRowChecks.anyMatchAlongRows(
                expand.child(),
                p -> p instanceof DatasetNestedExpand outer
                    && outer.column().field() == column.field()
                    && outer.column().fieldPath().equals(column.fieldPath())
            )) {
                throw nestedExpandError(
                    expand.target(),
                    "NESTED_EXPAND cannot read [" + expand.target().name() + "]: NESTED_EXPAND already expanded it"
                );
            }
            if (expand.child()
                .anyMatch(
                    p -> p instanceof DatasetNestedExpand outer
                        && outer.expanded()
                            .stream()
                            .anyMatch(
                                a -> a instanceof DatasetNestedAttribute d
                                    && d.field() == column.field()
                                    && d.fieldPath().equals(column.fieldPath())
                            )
                )) {
                throw nestedExpandError(expand.target(), "NESTED_EXPAND supports one nesting level");
            }
            checkNestedExpandReadsInputRows(expand.child(), expand.target(), "list");
            // A path that two fields of the element have is one attribute that cannot be used. The expansion does not stop
            SortedMap<String, Attribute> children = column.children(expand.source());
            List<Attribute> expanded = List.copyOf(children.values());
            return new DatasetNestedExpand(expand.source(), expand.child(), column, expanded, List.copyOf(children.keySet()));
        }

        private static boolean inNestedPath(String attributeName, String path) {
            return attributeName.equals(path) || attributeName.startsWith(path + ".");
        }

        /** What is expanded belongs to a parent row. A STATS replaces those rows with groups, which have none. */
        private static void checkNestedExpandReadsInputRows(LogicalPlan input, Expression at, String what) {
            LogicalPlan aggregate = NestedRowChecks.aggregateBelow(input);
            if (aggregate != null) {
                throw nestedExpandError(
                    at,
                    "NESTED_EXPAND reads each row's " + what + ", so it cannot follow [" + aggregate.sourceText() + "]"
                );
            }
        }

        private static VerificationException nestedExpandError(Expression expression, String message) {
            return new VerificationException(List.of(Failure.fail(expression, message)));
        }

        private LogicalPlan resolveAggregate(Aggregate aggregate, List<Attribute> childrenOutput) {
            return resolveAggregate(aggregate, childrenOutput, false);
        }

        private LogicalPlan resolveAggregate(Aggregate aggregate, List<Attribute> childrenOutput, boolean readChildren) {
            // if the grouping is resolved but the aggs are not, use the former to resolve the latter
            // e.g. STATS a ... GROUP BY a = x + 1
            // first resolve groupings since the aggs might refer to them
            // trying to globally resolve unresolved attributes will lead to some being marked as unresolvable
            List<Expression> newGroupings = maybeResolveGroupings(aggregate, childrenOutput, readChildren);
            List<? extends NamedExpression> newAggregates = maybeResolveAggregates(aggregate, newGroupings, childrenOutput, readChildren);
            if (aggregate instanceof TimeSeriesAggregate) {
                Map<NameId, Alias> renames = timeSeriesWithoutRenames(newGroupings);
                if (renames.isEmpty() == false) {
                    newGroupings = renameTimeSeriesWithoutGroupings(newGroupings, renames);
                    newAggregates = renameTimeSeriesWithoutAggregates(newAggregates, renames);
                }
            }
            boolean changed = newGroupings != aggregate.groupings() || newAggregates != aggregate.aggregates();
            LogicalPlan maybeNewAggregate = changed ? aggregate.with(aggregate.child(), newGroupings, newAggregates) : aggregate;

            return maybeNewAggregate instanceof TimeSeriesAggregate ts && ts.timestamp() instanceof UnresolvedAttribute unresolvedTimestamp
                ? ts.withTimestamp(maybeResolveAttribute(unresolvedTimestamp, childrenOutput))
                : maybeNewAggregate;
        }

        /**
         * Renames an unaliased {@code BY WITHOUT(...)} grouping from its parser-given sourceText name to its final output
         * name, {@code _timeseries}, the moment the aggregate resolves. The Finish-Analysis lowering
         * ({@code TranslateTimeSeriesWithout}) replaces the grouping with a {@code _timeseries}-named metadata attribute
         * under the <em>same name id</em>; renaming here means that replacement no longer changes any output name after
         * resolution. That matters because resolution-time consumers capture output names: {@link #resolveMergePlan}
         * aligns union branches and mints the union's columns by name, so a branch aligned under the sourceText name
         * would silently change names once the optimizer's project-combining normalizes attribute instances by id,
         * failing the post-optimization merge consistency check. It also makes {@code FROM idx, (TS ... BY WITHOUT(...))}
         * surface the column as {@code _timeseries} — the same name a lone TS query (and the WITHOUT docs) show.
         * <p>
         * Two groupings are left alone. A user alias ({@code BY dims = WITHOUT(...)}) keeps its name, so downstream
         * commands can refer to it; the lowering preserves the alias over the lowered attribute. An unresolved grouping
         * (e.g. {@code WITHOUT(unmapped)} under {@code unmapped_fields="nullify"}) is not renamed yet: the parser exports
         * it into the aggregates as an attribute <em>by name</em>, and only once the grouping resolves does
         * {@link #maybeResolveAggregates} bind that export to the grouping's id. Renaming earlier would orphan the export,
         * which {@code ResolveUnmapped} would then nullify as an input field.
         */
        private static Map<NameId, Alias> timeSeriesWithoutRenames(List<Expression> groupings) {
            Map<NameId, Alias> renames = new HashMap<>();
            for (Expression grouping : groupings) {
                if (grouping instanceof Alias a
                    && a.resolved()
                    && a.child() instanceof TimeSeriesWithout
                    && a.name().equals(a.child().sourceText())) {
                    renames.put(a.id(), new Alias(a.source(), MetadataAttribute.TIMESERIES, a.child(), a.id(), a.synthetic()));
                }
            }
            return renames;
        }

        private static List<Expression> renameTimeSeriesWithoutGroupings(List<Expression> groupings, Map<NameId, Alias> renames) {
            List<Expression> renamed = new ArrayList<>(groupings.size());
            for (Expression grouping : groupings) {
                Alias rename = grouping instanceof Alias a ? renames.get(a.id()) : null;
                renamed.add(rename != null ? rename : grouping);
            }
            return renamed;
        }

        /** The grouping rides in the aggregates list either as its {@link Alias} or as a plain attribute reference. */
        private static List<NamedExpression> renameTimeSeriesWithoutAggregates(
            List<? extends NamedExpression> aggregates,
            Map<NameId, Alias> renames
        ) {
            List<NamedExpression> renamed = new ArrayList<>(aggregates.size());
            for (NamedExpression agg : aggregates) {
                Alias rename = agg instanceof Alias a && a.child() instanceof TimeSeriesWithout ? renames.get(a.id()) : null;
                if (rename != null) {
                    renamed.add(rename);
                } else {
                    renamed.add((NamedExpression) agg.transformUp(Attribute.class, attr -> {
                        Alias r = renames.get(attr.id());
                        return r != null ? r.toAttribute() : attr;
                    }));
                }
            }
            return renamed;
        }

        private List<Expression> maybeResolveGroupings(Aggregate aggregate, List<Attribute> childrenOutput, boolean readChildren) {
            List<Expression> groupings = aggregate.groupings();

            if (Resolvables.resolved(groupings) == false) {
                Holder<Boolean> changed = new Holder<>(false);
                List<Expression> newGroupings = new ArrayList<>(groupings.size());
                Function<UnresolvedAttribute, Expression> resolve = ua -> resolveName(ua, childrenOutput, readChildren);
                for (Expression g : groupings) {
                    Expression resolved = g.transformUp(UnresolvedAttribute.class, resolve);
                    if (g instanceof UnresolvedAttribute ua && resolved instanceof Attribute == false) {
                        // A grouping is a column or has a name: the read of a child is a grouping under the name it is written with
                        resolved = new Alias(ua.source(), ua.name(), resolved);
                    }
                    if (resolved != g) {
                        changed.set(true);
                    }
                    newGroupings.add(resolved);
                }

                if (changed.get()) {
                    return newGroupings;
                }
            }

            return groupings;
        }

        private List<? extends NamedExpression> maybeResolveAggregates(
            Aggregate aggregate,
            List<Expression> newGroupings,
            List<Attribute> childrenOutput,
            boolean readChildren
        ) {
            List<Expression> groupings = aggregate.groupings();
            List<? extends NamedExpression> aggregates = aggregate.aggregates();

            ArrayList<Attribute> resolvedGroupings = new ArrayList<>(newGroupings.size());
            Set<String> unresolvedGroupingNames = new HashSet<>(newGroupings.size());
            // Walk backwards: the last grouping of a name wins. A resolved grouping that a later one of the same name, not yet resolved,
            // shadows must not be what the aggregates resolve to, or they would bind to it and miss the one that wins once it resolves.
            for (int i = newGroupings.size() - 1; i >= 0; i--) {
                Attribute attr = Expressions.attribute(newGroupings.get(i));
                if (attr != null) {
                    if (attr.resolved()) {
                        if (unresolvedGroupingNames.contains(attr.name()) == false) {
                            resolvedGroupings.add(attr);
                        }
                    } else {
                        unresolvedGroupingNames.add(attr.name());
                    }
                }
            }
            Collections.reverse(resolvedGroupings);

            boolean allGroupingsResolved = groupings.size() == resolvedGroupings.size();
            if (allGroupingsResolved == false || Resolvables.resolved(aggregates) == false) {
                Holder<Boolean> changed = new Holder<>(false);
                var inputAttributes = new ArrayList<>(childrenOutput);
                // Remove input attributes with the same name as unresolved groupings: could be shadowed by not yet resolved renamed groups.
                // E.g. for
                // SET unmapped_fields="nullify"; ROW x = 1, language_code = 2
                // | STATS c = max(language_code) BY language_code = does_not_exist
                // max(language_code) should not be resolved to the input attribute language_code.
                inputAttributes.removeIf(a -> unresolvedGroupingNames.contains(a.name()));
                List<Attribute> resolvedList = NamedExpressions.mergeOutputAttributes(resolvedGroupings, inputAttributes);

                // By the id of the alias, which a grouping shares with its copy in the aggregates also while neither is resolved
                Map<NameId, Alias> aliasedGroupingsById = new HashMap<>();
                for (Expression grouping : newGroupings) {
                    if (grouping instanceof Alias alias) {
                        aliasedGroupingsById.put(alias.id(), alias);
                    }
                }
                List<NamedExpression> newAggregates = new ArrayList<>(aggregates.size());
                // If no groupings are resolved, skip the resolution of the references to groupings in the aggregates, resolve the
                // aggregations that do not reference to groupings, so that the fields/attributes referenced by the aggregations can be
                // resolved, and verifier doesn't report field/reference/column not found errors for them.
                int aggsIndexLimit = resolvedGroupings.isEmpty() ? aggregates.size() - groupings.size() : aggregates.size();
                for (int i = 0; i < aggregates.size(); i++) {
                    NamedExpression maybeResolvedAgg = aggregates.get(i);
                    // An INLINE STATS has each grouping with a name of its own in its aggregates a second time. That copy is the
                    // grouping, so its names are those of the input and not those of the groupings.
                    if (maybeResolvedAgg instanceof Alias copy && aliasedGroupingsById.get(copy.id()) instanceof Alias grouping) {
                        if (grouping.equals(copy) == false) {
                            changed.set(true);
                        }
                        newAggregates.add(grouping);
                        continue;
                    }
                    if (i < aggsIndexLimit) { // Skip resolving references to groupings in the aggs if no groupings are resolved yet.
                        maybeResolvedAgg = (NamedExpression) maybeResolvedAgg.transformUp(UnresolvedAttribute.class, ua -> {
                            Expression ne = ua;
                            // The implicit @timestamp of an aggregation is the @timestamp of the rows it aggregates. A grouping
                            // named @timestamp must not shadow it, unlike an explicit reference to @timestamp.
                            Expression maybeResolved = ua instanceof UnresolvedTimestamp
                                ? maybeResolveAttribute(ua, childrenOutput)
                                // A name that is the name of a grouping means that grouping, also while the grouping is not resolved
                                : resolveName(ua, resolvedList, readChildren && unresolvedGroupingNames.contains(ua.name()) == false);
                            // An item in aggregations can reference to groupings explicitly, if groupings are not resolved yet and
                            // maybeResolved is not resolved, return the original UnresolvedAttribute, so that it has another chance
                            // to get resolved in the next iteration.
                            // For example STATS c = count(emp_no), x = d::int + 1 BY d = (date == "2025-01-01")
                            if (allGroupingsResolved || maybeResolved.resolved()) {
                                changed.set(true);
                                ne = maybeResolved;
                            }
                            return ne;
                        });
                    }
                    newAggregates.add(maybeResolvedAgg);
                }

                if (changed.get()) {
                    return newAggregates;
                }
            }

            return aggregates;
        }

        private LogicalPlan resolveCompletion(Completion p, List<Attribute> childrenOutput, boolean readChildren) {
            Attribute targetField = p.targetField();
            Expression prompt = p.prompt();

            if (targetField instanceof UnresolvedAttribute ua) {
                targetField = new ReferenceAttribute(ua.source(), null, ua.name(), KEYWORD);
            }

            if (prompt.resolved() == false) {
                prompt = prompt.transformUp(UnresolvedAttribute.class, ua -> resolveName(ua, childrenOutput, readChildren));
            }

            return new Completion(p.source(), p.child(), p.inferenceId(), p.rowLimit(), prompt, targetField, p.taskSettings(), p.timeout());
        }

        private LogicalPlan resolveDenseVector(DenseVector p, List<Attribute> childrenOutput) {
            // Resolve the input fields once. Re-running is a no-op and the plan converges: after the first pass
            // generatedFields is populated (or the field list is empty), so later analyzer iterations return the same instance.
            if (p.generatedAttributes().isEmpty() == false || p.fields().isEmpty()) {
                return p;
            }

            List<NamedExpression> resolvedFields = new ArrayList<>();
            // Dedupe on NameId: `title, title` resolves to the same attribute; embedding it twice would double the inference
            // cost and generate shadowing duplicate output columns.
            Set<NameId> seen = new HashSet<>();
            for (NamedExpression field : p.fields()) {
                if (field instanceof UnresolvedAttribute ua) {
                    // explicitly-named field -> keep all matches; an unknown column or a non-text type fails verification
                    for (Attribute resolved : resolveAgainstList(ua, childrenOutput)) {
                        if (resolved.resolved()) {
                            if (seen.add(resolved.id())) {
                                resolvedFields.add(resolved);
                            }
                        } else {
                            // keep unresolved results so verification can report the unknown column
                            resolvedFields.add(resolved);
                        }
                    }
                } else {
                    resolvedFields.add(field);
                }
            }

            return p.withResolvedFields(resolvedFields, DenseVector.generatedAttributesFor(p.source(), resolvedFields, p.naming()));
        }

        private LogicalPlan resolveMvExpand(MvExpand p, List<Attribute> childrenOutput) {
            if (p.target() instanceof UnresolvedAttribute ua) {
                Attribute resolved = maybeResolveAttribute(ua, childrenOutput);
                if (resolved == ua) {
                    return p;
                }
                return new MvExpand(
                    p.source(),
                    p.child(),
                    resolved,
                    resolved.resolved()
                        ? new ReferenceAttribute(
                            resolved.source(),
                            resolved.qualifier(),
                            resolved.name(),
                            resolved.dataType(),
                            resolved.nullable(),
                            null,
                            false,
                            // the expanded values are the target's values, so a declared values analyzer carries over
                            AnalyzedTextExpression.valuesAnalyzerOf(resolved)
                        )
                        : resolved
                );
            }
            return p;
        }

        private LogicalPlan resolveLookup(Lookup l, List<Attribute> childrenOutput) {
            // check if the table exists before performing any resolution
            if (l.localRelation() == null) {
                return l;
            }

            // check the on field against both the child output and the inner relation
            List<Attribute> matchFields = new ArrayList<>(l.matchFields().size());
            List<Attribute> localOutput = l.localRelation().output();
            boolean modified = false;

            for (Attribute matchField : l.matchFields()) {
                Attribute matchFieldChildReference = matchField;
                if (matchField instanceof UnresolvedAttribute ua && ua.customMessage() == false) {
                    modified = true;
                    Attribute joinedAttribute = maybeResolveAttribute(ua, localOutput);
                    // can't find the field inside the local relation
                    if (joinedAttribute instanceof UnresolvedAttribute lua) {
                        // adjust message
                        matchFieldChildReference = lua.withUnresolvedMessage(
                            lua.unresolvedMessage().replace("Unknown column", "Unknown column in lookup target")
                        );
                    } else {
                        // check also the child output by resolving to it
                        Attribute attr = maybeResolveAttribute(ua, childrenOutput);
                        matchFieldChildReference = attr;
                        if (attr instanceof UnresolvedAttribute == false) {
                            /*
                             * If they do, make sure the data types line up. If either is
                             * null it's fine to match it against anything.
                             */
                            boolean dataTypesOk = joinedAttribute.dataType().equals(attr.dataType());
                            if (false == dataTypesOk) {
                                dataTypesOk = joinedAttribute.dataType() == NULL || attr.dataType() == NULL;
                            }
                            if (false == dataTypesOk) {
                                dataTypesOk = joinedAttribute.dataType().equals(KEYWORD) && attr.dataType().equals(TEXT);
                            }
                            if (false == dataTypesOk) {
                                matchFieldChildReference = new UnresolvedAttribute(
                                    attr.source(),
                                    attr.name(),
                                    attr.id(),
                                    "column type mismatch, table column was ["
                                        + joinedAttribute.dataType().typeName()
                                        + "] and original column was ["
                                        + attr.dataType().typeName()
                                        + "]"
                                );
                            }
                        }
                    }
                }

                matchFields.add(matchFieldChildReference);
            }
            if (modified) {
                return new Lookup(l.source(), l.child(), l.tableName(), matchFields, l.localRelation());
            }
            return l;
        }

        private Expression resolveJoinFiltersAndSwapIfNeeded(
            Expression joinOnCondition,
            AttributeSet leftChildOutput,
            AttributeSet rightChildOutput,
            List<Attribute> leftJoinKeysToPopulate,
            List<Attribute> rightJoinKeysToPopulate,
            AnalyzerContext context
        ) {
            if (joinOnCondition == null) {
                return joinOnCondition;
            }
            List<Expression> filters = Predicates.splitAnd(joinOnCondition);
            List<Attribute> childrenOutput = new ArrayList<>(leftChildOutput);
            childrenOutput.addAll(rightChildOutput);

            List<Expression> resolvedFilters = new ArrayList<>(filters.size());
            for (Expression filter : filters) {
                Expression filterResolved = filter.transformUp(UnresolvedAttribute.class, ua -> maybeResolveAttribute(ua, childrenOutput));
                // Check if the filterResolved contains unresolved attributes, if it does, we cannot process it further
                // and the error message about the unresolved attribute is already appropriate
                if (filterResolved.anyMatch(UnresolvedAttribute.class::isInstance)) {
                    resolvedFilters.add(filterResolved);
                    continue;
                }
                Expression result = resolveAndOrientJoinCondition(
                    filterResolved,
                    leftChildOutput,
                    rightChildOutput,
                    leftJoinKeysToPopulate,
                    rightJoinKeysToPopulate,
                    context
                );
                resolvedFilters.add(result);
            }
            return Predicates.combineAndWithSource(resolvedFilters, joinOnCondition.source());
        }

        /**
         * This function resolves and orients a single join on condition.
         * We support AND of such conditions, here we handle a single child of the AND
         * We support the following 2 cases:
         * 1) Binary comparisons between a left and a right attribute.
         * We resolve all attributes and orient them so that the attribute on the left side of the join
         * is on the left side of the binary comparison
         *  and the attribute from the lookup index is on the right side of the binary comparison
         * 2) A Lucene pushable expression containing only attributes from the lookup side of the join
         * We resolve all attributes in the expression, verify they are from the right side of the join
         * and also verify that the expression is potentially Lucene pushable
         */
        private Expression resolveAndOrientJoinCondition(
            Expression condition,
            AttributeSet leftChildOutput,
            AttributeSet rightChildOutput,
            List<Attribute> leftJoinKeysToPopulate,
            List<Attribute> rightJoinKeysToPopulate,
            AnalyzerContext context
        ) {
            if (condition instanceof EsqlBinaryComparison comp
                && comp.left() instanceof Attribute leftAttr
                && comp.right() instanceof Attribute rightAttr) {

                boolean leftIsFromLeft = leftChildOutput.contains(leftAttr);
                boolean rightIsFromRight = rightChildOutput.contains(rightAttr);

                if (leftIsFromLeft && rightIsFromRight) {
                    leftJoinKeysToPopulate.add(leftAttr);
                    rightJoinKeysToPopulate.add(rightAttr);
                    return comp; // Correct orientation
                }

                boolean leftIsFromRight = rightChildOutput.contains(leftAttr);
                boolean rightIsFromLeft = leftChildOutput.contains(rightAttr);

                if (leftIsFromRight && rightIsFromLeft) {
                    leftJoinKeysToPopulate.add(rightAttr);
                    rightJoinKeysToPopulate.add(leftAttr);
                    return comp.swapLeftAndRight(); // Swapped orientation
                }
            }
            if (context.minimumVersion().supports(ESQL_LOOKUP_JOIN_FULL_TEXT_FUNCTION) == false) {
                return new UnresolvedAttribute(
                    condition.source(),
                    "unsupported",
                    "Lookup join on condition is not supported on the remote node,"
                        + " consider upgrading the remote node. Unsupported join filter expression:"
                        + condition.sourceText()
                );
            }
            return handleRightOnlyPushableFilter(condition, rightChildOutput);
        }

        private Expression handleRightOnlyPushableFilter(Expression condition, AttributeSet rightChildOutput) {
            if (isCompletelyRightSideAndTranslatable(condition, rightChildOutput)) {
                // The condition is completely on the right side and is translation aware, so it can be (potentially) pushed down
                return condition;
            } else {
                // The condition cannot be used in the join on clause for now
                // It is not a binary comparison between left and right attributes
                // It is not using fields from the right side only and translation aware
                return new UnresolvedAttribute(
                    condition.source(),
                    "unsupported",
                    "Unsupported join filter expression:" + condition.sourceText()
                );
            }
        }

        private Join resolveLookupJoin(LookupJoin join, AnalyzerContext context) {
            JoinConfig config = join.config();
            // for now, support only (LEFT) USING clauses
            JoinType type = config.type();

            // rewrite the join into an equi-join between the field with the same name between left and right
            if (type == JoinTypes.LEFT) {
                // the lookup cannot be resolved, bail out
                if (Expressions.anyMatch(
                    join.references().stream().toList(),
                    c -> c instanceof UnresolvedAttribute ua && ua.customMessage()
                )) {
                    return join;
                }
                List<Attribute> leftKeys = new ArrayList<>();
                List<Attribute> rightKeys = new ArrayList<>();
                Expression joinOnConditions = null;
                if (join.config().joinOnConditions() != null) {
                    joinOnConditions = resolveJoinFiltersAndSwapIfNeeded(
                        join.config().joinOnConditions(),
                        join.left().outputSet(),
                        join.right().outputSet(),
                        leftKeys,
                        rightKeys,
                        context
                    );
                } else {
                    // resolve each side independently — skip sides that are already resolved
                    leftKeys = Resolvables.resolved(config.leftFields())
                        ? config.leftFields()
                        : resolveUsingColumns(config.leftFields(), join.left().output(), "left");
                    rightKeys = Resolvables.resolved(config.rightFields())
                        ? config.rightFields()
                        : resolveUsingColumns(config.rightFields(), join.right().output(), "right");
                }
                config = new JoinConfig(type, leftKeys, rightKeys, joinOnConditions);
                // The subquery of an IndependentSubqueryJoin on the left runs on its own, so a remote index it reads doesn't make this
                // join remote.
                boolean hasRemoteIndices = IndependentSubqueryJoin.anyMatchInMainScope(
                    join.left(),
                    node -> node instanceof EsRelation relation && relation.hasRemoteIndices()
                );
                var newLookupJoinMode = newLookupJoinMode(join.executesOn(), hasRemoteIndices);
                return new LookupJoin(join.source(), join.left(), join.right(), config, newLookupJoinMode);
            } else {
                // everything else is unsupported for now
                UnresolvedAttribute errorAttribute = new UnresolvedAttribute(join.source(), "unsupported", "Unsupported join type");
                // add error message
                return join.withConfig(new JoinConfig(type, singletonList(errorAttribute), emptyList(), null));
            }
        }

        private static ExecuteLocation newLookupJoinMode(ExecuteLocation mode, boolean hasRemoteIndices) {
            if (mode == ExecuteLocation.COORDINATOR) {
                return ExecuteLocation.COORDINATOR;
            } else if (mode == ExecuteLocation.REMOTE || hasRemoteIndices) {
                return ExecuteLocation.REMOTE;
            } else {
                return ExecuteLocation.ANY;
            }
        }

        /**
         * Resolves the keys of a {@code JOIN} on a subquery by name, each against its own side.
         * <p>
         * When the subquery has no {@link Project} or {@link Aggregate} of its own, its output is pinned with a {@link Project}, as
         * for an {@code IN} subquery: without one, a data node running the subquery can replace its fields with just {@code _doc}.
         * The {@link Aggregate} of an {@link InlineStats} does not count, since its input columns pass through.
         */
        private SubqueryJoin resolveSubqueryJoin(SubqueryJoin join) {
            JoinConfig config = join.config();
            // A key that was not found carries a message that names its side. Resolving it again would name the side once more, so
            // the plan would change on every pass and never reach a fixed point.
            if (Stream.concat(config.leftFields().stream(), config.rightFields().stream())
                .anyMatch(key -> key instanceof UnresolvedAttribute ua && ua.customMessage())) {
                return join;
            }
            List<Attribute> leftKeys = resolveUsingColumns(config.leftFields(), join.left().output(), "left");
            List<Attribute> rightKeys = resolveUsingColumns(config.rightFields(), join.right().output(), "right");

            LogicalPlan right = join.right();
            if (Resolvables.resolved(rightKeys) && hasOwnProjectOrAggregate(right) == false) {
                right = new Project(join.source(), right, right.output());
            }
            return new SubqueryJoin(
                join.source(),
                join.left(),
                right,
                new JoinConfig(config.type(), leftKeys, rightKeys, config.joinOnConditions())
            );
        }

        private static boolean hasOwnProjectOrAggregate(LogicalPlan plan) {
            if (plan instanceof Project || plan instanceof Aggregate) {
                return true;
            }
            List<LogicalPlan> children = plan instanceof InlineStats inlineStats
                ? List.of(inlineStats.aggregate().child())
                : IndependentSubqueryJoin.mainScopeChildren(plan);
            for (LogicalPlan child : children) {
                if (hasOwnProjectOrAggregate(child)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Resolves both sides of a SEMI/ANTI join created by {@link InSubqueryResolver}:
         * <ul>
         *   <li>Left fields: resolved against the left child's output using standard attribute resolution.</li>
         *   <li>Right fields: set to the subquery's single output column, or an error attribute if the
         *       subquery returns zero or more than one column, or references an index with empty
         *       mapping (right output is {@link #NO_FIELDS}). Stale right fields (e.g. after
         *       {@link ImplicitCasting} recreated the right subtree) are re-resolved.</li>
         *   <li>Right child: when the subquery returns exactly one resolved field and the top of the
         *       right plan is not already a {@link Project}, an explicit {@code Project[rightField]}
         *       is inserted. The data-node fragment optimizer prunes source attributes down to
         *       {@code _doc}, and only re-extracts fields that are referenced by an upstream
         *       operator inside the fragment; without an explicit Project the {@code id}-style
         *       single-field outputs would collapse to {@code _doc} and trip the post-optimization
         *       output verifier.</li>
         * </ul>
         */
        private AbstractInSubqueryJoin resolveInSubqueryJoin(AbstractInSubqueryJoin subqueryJoin) {
            // Resolve left fields. Skip when every leftField is either already resolved or is an
            // UnresolvedAttribute that already carries a custom message: resolveUsingColumns
            // appends a " in left side of join" suffix on every call, and UnresolvedAttribute
            // equality includes the message, so re-processing an already-customized message would
            // loop forever in the rule executor. Mirrors the customMessage() bail-out in
            // resolveLookupJoin.
            List<Attribute> leftFields = subqueryJoin.config().leftFields();
            boolean leftNeedsResolution = leftFields.stream()
                .anyMatch(a -> a instanceof UnresolvedAttribute ua && ua.customMessage() == false);
            List<Attribute> leftKeys = leftNeedsResolution
                ? resolveUsingColumns(leftFields, subqueryJoin.left().output(), "left")
                : leftFields;

            // resolve right fields
            List<Attribute> rightFields = resolveRightFields(subqueryJoin);

            // Wrap the right side in an explicit Project on the single right field when the
            // subquery plan does not already contain a Project or Aggregate anywhere. Both nodes
            // pin the field for InsertFieldExtraction on the data node: Project explicitly lists
            // the kept attributes; Aggregate produces the grouping/aggregate aliases that drive
            // field extraction. When neither is present (e.g. plain {@code FROM ids}, or
            // {@code FROM ids | LIMIT 5} / {@code FROM ids | WHERE id > 0}), the local fragment
            // would otherwise collapse the right output to {@code _doc} after
            // {@code ReplaceSourceAttributes} and trip the post-optimization output verifier.
            // Skip when the right field failed to resolve (multi-column subquery, empty mapping)
            // since we have no concrete attribute to project.
            LogicalPlan right = subqueryJoin.right();
            if (rightFields.stream().allMatch(Attribute::resolved)
                && right.anyMatch(p -> p instanceof Project || p instanceof Aggregate) == false) {
                right = new Project(subqueryJoin.source(), right, rightFields);
            }

            JoinConfig joinConfig = new JoinConfig(
                subqueryJoin.config().type(),
                leftKeys,
                rightFields,
                subqueryJoin.config().joinOnConditions()
            );

            if (subqueryJoin instanceof MarkJoin markJoin) {
                return new MarkJoin(markJoin.source(), markJoin.left(), right, joinConfig, markJoin.markAttribute());
            }
            return subqueryJoin instanceof AntiJoin
                ? new AntiJoin(subqueryJoin.source(), subqueryJoin.left(), right, joinConfig)
                : new SemiJoin(subqueryJoin.source(), subqueryJoin.left(), right, joinConfig);
        }

        private static List<Attribute> resolveRightFields(AbstractInSubqueryJoin semiJoin) {
            List<Attribute> rightFields = semiJoin.config().rightFields();
            if (rightFields.isEmpty() == false) {
                // Bail out if rightFields already carries an analyzer-supplied custom error message
                // (e.g. NO_FIELDS placeholder, multi-column subquery): re-creating a fresh
                // UnresolvedAttribute every iteration mints a new NameId and would never converge.
                // Mirrors the customMessage() bail-out used for left fields.
                if (rightFields.stream().anyMatch(a -> a instanceof UnresolvedAttribute ua && ua.customMessage())) {
                    return rightFields;
                }
                // Re-resolve rightFields if they became stale (e.g. after ImplicitCasting recreated the right subtree)
                if (rightFields.stream().anyMatch(a -> a.resolved() == false)) {
                    List<Attribute> rightOutput = semiJoin.right().output();
                    int expectedCount2 = semiJoin.config().leftFields().size();
                    if (rightOutput.size() == expectedCount2) {
                        List<Attribute> reresolved = new ArrayList<>(expectedCount2);
                        for (Attribute rightAttr : rightOutput) {
                            reresolved.add(resolveSingleRightField(semiJoin, rightAttr));
                        }
                        return reresolved;
                    }
                }
                return rightFields;
            }
            List<Attribute> rightOutput = semiJoin.right().output();
            int expectedCount = semiJoin.config().leftFields().size();
            if (rightOutput.size() != expectedCount) {
                String foundCols = rightOutput.stream().map(Attribute::name).collect(Collectors.joining(", "));
                String msg = expectedCount == 1
                    ? "IN subquery must return exactly one column, found [" + foundCols + "]"
                    : "Multi-column IN subquery with ["
                        + expectedCount
                        + "] left fields must return exactly ["
                        + expectedCount
                        + "] columns, found ["
                        + foundCols
                        + "]";
                return List.of(new UnresolvedAttribute(semiJoin.source(), "*", msg));
            }
            List<Attribute> resolved = new ArrayList<>(expectedCount);
            for (Attribute rightAttr : rightOutput) {
                resolved.add(resolveSingleRightField(semiJoin, rightAttr));
            }
            return resolved;
        }

        /**
         * If the lone right-side output is the {@link #NO_FIELDS} placeholder (meaning the
         * subquery references an index with empty mapping and no projected/computed columns),
         * surface a clear analyzer error instead of letting the type-compatibility check fail
         * later with an obscure {@code [NULL]}-typed message. Otherwise return the attribute
         * unchanged.
         */
        private static Attribute resolveSingleRightField(AbstractInSubqueryJoin semiJoin, Attribute rightAttr) {
            if (NO_FIELDS_NAME.equals(rightAttr.name())) {
                return new UnresolvedAttribute(semiJoin.source(), "*", "IN subquery cannot reference an index with empty mapping");
            }
            return rightAttr;
        }

        private boolean isCompletelyRightSideAndTranslatable(Expression expression, AttributeSet rightOutputSet) {
            return rightOutputSet.containsAll(expression.references()) && isTranslatable(expression);
        }

        private boolean isTranslatable(Expression expression) {
            // Here we are trying to eliminate cases where the expression is definitely not translatable.
            // We do this early and without access to search stats for the lookup index that are only on the lookup node,
            // so we only eliminate some of the not translatable cases here
            // Later we will do a more thorough check on the lookup node
            return translatable(expression, LucenePushdownPredicates.DEFAULT) != TranslationAware.Translatable.NO;
        }

        /**
         * Determines a merge's output from its branches: every column some branch produces, typed after the first branch that
         * produces it with a supported type. The branches are not aligned with it here; a branch that lacks a column contributes
         * nulls to it, and the optimizer materializes that (see {@link MergeBranchAlignment}). What this does to the branches is
         * semantic only: under {@code unmapped_fields} it may load a column a branch lacks from that branch's own {@code _source}
         * (see {@link #loadMissingFromSource}).
         * <p>
         * Columns the merge already has keep their position, so that later changes to the branches never reorder the columns
         * the query returns; see {@link MergePlan#inOrderOf}.
         */
        private LogicalPlan resolveMergePlan(MergePlan mergePlan, AnalyzerContext context) {
            UnmappedResolution unmappedResolution = context.unmappedResolution();
            boolean changed = false;
            List<LogicalPlan> newSubPlans = new ArrayList<>();
            // FORK branches share one source index, so align across them; subqueries/views (UnionAll) read independent
            // sources and are handled in ResolveUnmapped. See #142033.
            Fork fork = mergePlan instanceof Fork f ? f : null;
            boolean alignUnmappedAcrossBranches = switch (unmappedResolution) {
                case LOAD, NULLIFY, LOAD_ALL -> fork != null;
                case DEFAULT -> false;
            };
            List<Attribute> outputUnion = new ArrayList<>(MergePlan.mergeColumns(mergePlan.children(), mergePlan.output()));
            // DROP of an unmapped field in a branch is a mention: the field is materialized in that branch's source but dropped from its
            // output, so MergePlan.outputUnion misses it. Surface it as a FORK column when a sibling branch can surface it (the dropping
            // branch then contributes nulls). Skip it when no branch can surface it (e.g. dropped in every branch), else it would be null
            // everywhere and isn't a real column.
            if (alignUnmappedAcrossBranches && fork.children().stream().anyMatch(plan -> canSurfaceFromSource(plan, null, false, null))) {
                addDroppedUnmappedFieldsMissingFromMerge(outputUnion, unmappedFieldsDroppedByProjection(fork));
            }
            // FORK always copies a mention to siblings. LOAD_ALL subqueries do too. LOAD does not: a mention in one
            // independent-source branch loads that branch and Eval-nulls siblings.
            boolean alignMentionedUnmapped = alignUnmappedAcrossBranches
                || (mergePlan instanceof UnionAll && unmappedResolution.loadsAllUnmappedFields());
            Set<String> materializedUnmappedFieldNames = alignMentionedUnmapped ? materializedUnmappedFieldNames(mergePlan) : Set.of();

            List<LogicalPlan> branches = mergePlan.children();
            for (int i = 0; i < branches.size(); i++) {
                LogicalPlan logicalPlan = branches.get(i);
                Source source = logicalPlan.source();

                // find the missing columns
                List<Attribute> missing = new ArrayList<>();
                Set<String> currentNames = logicalPlan.outputSet().names();
                for (Attribute attr : outputUnion) {
                    if (currentNames.contains(attr.name()) == false) {
                        missing.add(attr);
                    }
                }

                // A column the branch can't load from its own source contributes nulls, without anything to do here.
                List<Alias> aliases = new ArrayList<>(missing.size());
                List<FieldAttribute> toLoad = new ArrayList<>();
                for (Attribute attr : missing) {
                    loadMissingFromSource(
                        mergePlan,
                        i,
                        attr,
                        alignMentionedUnmapped,
                        materializedUnmappedFieldNames,
                        aliases,
                        toLoad,
                        context
                    );
                }

                // materialize the unmapped fields in this branch's own source relation so they surface in its output; the relations of
                // a view or of the subquery of an IndependentSubqueryJoin are not the branch's own
                if (toLoad.isEmpty() == false) {
                    LogicalPlan withLoaded = logicalPlan.transformUpSkipBranch(
                        (parent, childIndex) -> ViewUtils.isViewBody(parent, childIndex)
                            || IndependentSubqueryJoin.isSubqueryBranch(parent, childIndex),
                        p -> p instanceof EsRelation esr ? withAdditionalAttributesUnlessLookup(esr, toLoad, false) : p
                    );
                    // mark changed only if the relation gained fields, else the fixed-point iteration never terminates
                    if (withLoaded != logicalPlan) {
                        logicalPlan = withLoaded;
                        changed = true;
                    }
                }

                // the columns converted from what was loaded
                if (aliases.size() > 0) {
                    logicalPlan = new Eval(source, logicalPlan, aliases);
                    changed = true;
                }

                newSubPlans.add(logicalPlan);
            }

            // The output has to be populated even when no branch changes: view resolution builds a BranchPlan with an empty
            // output and relies on this rule to fill it in.
            newSubPlans = changed ? newSubPlans : mergePlan.children();
            List<Attribute> newOutput = MergePlan.toReferenceAttributesPreservingIds(newSubPlans, outputUnion, mergePlan.output());
            if (unmappedResolution.loadsAllUnmappedFields()) {
                newOutput = keepExistingUnsupportedAttributes(newOutput, mergePlan.output());
            }
            return mergePlan.replaceSubPlansAndOutput(newSubPlans, newOutput);
        }

        /**
         * Whether the column {@code attr} of a merge, which some branch has and another lacks, can be one that the other branch has in
         * its own {@code _source}: it has a type, which is the one that every branch that has it agrees on, and it is not metadata or
         * something the analyzer made, neither of which is in {@code _source}.
         */
        private static boolean siblingColumnMayBeInSource(Attribute attr) {
            return attr instanceof UnsupportedAttribute == false
                && attr instanceof MetadataAttribute == false
                && MetadataAttribute.isSupported(attr.name()) == false
                && attr.synthetic() == false
                && attr.dataType() != NULL
                && attr.dataType() != UNSUPPORTED;
        }

        /**
         * Names of unmapped fields materialized by any branch's {@link EsRelation}: {@link PotentiallyUnmappedKeywordEsField} under
         * {@code load}, {@link MissingEsField} under {@code nullify}. Scans the relations, not branch outputs, so a referencing generating
         * command (EVAL/MV_EXPAND/...) can't hide the origin. The relations of the subquery of an {@link IndependentSubqueryJoin} are not
         * the branch's: a field materialized there was read by that subquery only.
         */
        private static Set<String> materializedUnmappedFieldNames(MergePlan mergePlan) {
            Set<String> names = new HashSet<>();
            for (LogicalPlan branch : mergePlan.children()) {
                IndependentSubqueryJoin.forEachDownInMainScope(branch, EsRelation.class, esr -> {
                    if (esr.indexMode() == IndexMode.LOOKUP) {
                        return;
                    }
                    for (Attribute attr : esr.output()) {
                        if (attr instanceof FieldAttribute fa
                            && (fa.field() instanceof PotentiallyUnmappedKeywordEsField || fa.field() instanceof MissingEsField)) {
                            names.add(fa.name());
                        }
                    }
                });
            }
            return names;
        }

        /**
         * Unmapped fields a {@link Project} in a FORK branch drops outright, in the projection input but neither surfaced nor referenced
         * (a plain {@code DROP}, not a {@code RENAME}). Detects both materialization markers: {@link PotentiallyUnmappedKeywordEsField}
         * under {@code load} and {@link MissingEsField} under {@code nullify}. Keyed by name, first occurrence wins. A field consumed by an
         * {@link Aggregate} (e.g., {@code STATS ... BY f}) is excluded: it was never a branch output column, so it must not become a
         * {@code FORK} column. So is one that the subquery of an {@link IndependentSubqueryJoin} drops, which only that subquery read.
         */
        private static Map<String, FieldAttribute> unmappedFieldsDroppedByProjection(Fork fork) {
            Map<String, FieldAttribute> byName = new LinkedHashMap<>();
            for (LogicalPlan branch : fork.children()) {
                IndependentSubqueryJoin.forEachDownInMainScope(branch, Project.class, project -> {
                    Set<String> survivingNames = project.outputSet().names();
                    Set<String> referencedNames = project.references().names();
                    for (Attribute attr : project.child().output()) {
                        if (attr instanceof FieldAttribute fa
                            // We can ignore PUNKs here since they are by definition mapped in some indices (whereas
                            // PotentiallyUnmappedKeywordEsField can be entirely unmapped).
                            && (fa.field() instanceof PotentiallyUnmappedKeywordEsField || fa.field() instanceof MissingEsField)
                            && survivingNames.contains(fa.name()) == false
                            && referencedNames.contains(fa.name()) == false) {
                            byName.putIfAbsent(fa.name(), fa);
                        }
                    }
                });
            }
            return byName;
        }

        /**
         * Mutates {@code outputUnion} in place, inserting a loader for each dropped unmapped fields missing from it right before the
         * {@code _fork} discriminator, so a {@code DROP}-mentioned field lands where a {@code WHERE}/{@code KEEP}-mentioned one would and
         * {@code _fork} stays last.
         */
        private static void addDroppedUnmappedFieldsMissingFromMerge(
            List<Attribute> outputUnion,
            Map<String, FieldAttribute> droppedUnmappedFields
        ) {
            if (droppedUnmappedFields.isEmpty()) {
                return;
            }
            Set<String> unionNames = new HashSet<>(Expressions.names(outputUnion));
            List<Attribute> loaders = new ArrayList<>();
            for (Map.Entry<String, FieldAttribute> entry : droppedUnmappedFields.entrySet()) {
                if (unionNames.contains(entry.getKey()) == false) {
                    FieldAttribute dropped = entry.getValue();
                    // Match how the field was materialized: a nullified MissingEsField under nullify, else an insisted keyword under load.
                    loaders.add(dropped.field() instanceof MissingEsField ? nullifyField(dropped) : unmappedKeyword(dropped));
                }
            }
            if (loaders.isEmpty()) {
                return;
            }
            int forkFieldIndex = Iterables.indexOf(outputUnion, a -> a.name().equals(Fork.FORK_FIELD));
            if (forkFieldIndex < 0) {
                forkFieldIndex = outputUnion.size();
            }
            outputUnion.addAll(forkFieldIndex, loaders);
        }

        /**
         * The ways of {@code LOAD} and {@code LOAD_ALL} to give branch {@code branchIndex} of a merge a column {@code attr} that it
         * lacks, by reading it from the branch's own {@code _source} where in every other merge the branch contributes nulls to it.
         * Either adds what the relation needs to {@code toLoad} (and, to convert it, an alias to {@code aliases}) and returns
         * {@code true}, or leaves the branch contributing nulls and returns {@code false}.
         * <ul>
         *   <li>A {@code LOAD_ALL} sibling column: a sibling branch of a union or a {@code FORK} has the column, with the same type in
         *   every branch that has it, and this branch does not, so the keyword read from {@code _source} is cast to that type when a
         *   cast exists, and otherwise null-filled with a warning. How the sibling got the column (a mapping, an {@code EVAL}, a
         *   {@code RENAME}, a union or {@code FORK} nested in it) makes no difference, and neither does the order of the branches. A
         *   column with no single type, such as one that the siblings disagree on, is not loaded. A field this branch already named
         *   stays a keyword and conflicts further down, same as load.</li>
         *   <li>A field materialized in a sibling branch is materialized here too (rather than null-filled), unless this branch
         *   cannot surface it: loaded from {@code _source} under {@code LOAD}/{@code LOAD_ALL}, null-typed under nullify. This keeps
         *   the branches' source relations symmetric. Matched by name so a sibling's generating command (EVAL/MV_EXPAND/...)
         *   doesn't hide it. FORK: always. UnionAll: {@code LOAD_ALL} only; {@code LOAD} Eval-nulls siblings of an in-branch
         *   mention.</li>
         * </ul>
         * Never for a view branch, whatever a sibling mapped or materialized: a view is a virtual index with no {@code _source} of
         * its own and the setting ends at its boundary. ResolveUnmapped already answers outer references at a view branch's output
         * with null and collects no view-internal mentions, so a view branch only gets the null-fill.
         */
        private boolean loadMissingFromSource(
            MergePlan mergePlan,
            int branchIndex,
            Attribute attr,
            boolean alignMentionedUnmapped,
            Set<String> materializedUnmappedFieldNames,
            List<Alias> aliases,
            List<FieldAttribute> toLoad,
            AnalyzerContext context
        ) {
            if (ViewUtils.isViewBody(mergePlan, branchIndex)) {
                return false;
            }
            UnmappedResolution unmappedResolution = context.unmappedResolution();
            LogicalPlan branch = mergePlan.children().get(branchIndex);
            if ((mergePlan instanceof UnionAll || mergePlan instanceof Fork)
                && unmappedResolution.loadsAllUnmappedFields()
                && siblingColumnMayBeInSource(attr)
                && context.fieldCapsAsksFor(attr.name())
                && branchCanSurfaceLoadedField(branch, attr.name())) {
                // A sibling has the column, and has it with one type in every branch that does (otherwise the merged column is
                // unsupported). The branch does not, so read it from its own _source and cast it to that type. What the sibling does
                // to get the column (a mapping, an EVAL, a RENAME, a nested union or FORK) makes no difference. Only a column the field
                // caps requests ask for: a branch that lacks one that was not asked for may well map it, with another type, and the
                // query does not read the column then (see AnalyzerContext#fieldCapsAsksFor).
                FieldAttribute loaded = unmappedKeyword(attr);
                AbstractConvertFunction cast = EsqlDataTypeConverter.castFromKeyword(attr.dataType(), loaded, context.configuration());
                if (cast != null) {
                    toLoad.add(loaded);
                    if (cast.isNoop() == false) {
                        aliases.add(new Alias(branch.source(), attr.name(), cast));
                    }
                } else {
                    // The branch contributes nulls to the column, as for any column it lacks; warn that it could not be loaded.
                    context.subqueryNonLoadableNullFills().add(attr.name());
                }
                return true;
            }
            if (alignMentionedUnmapped
                && materializedUnmappedFieldNames.contains(attr.name())
                && branchCanSurfaceLoadedField(branch, attr.name())) {
                toLoad.add(unmappedResolution.loadsUnmappedFields() ? unmappedKeyword(attr) : nullifyField(attr));
                return true;
            }
            return false;
        }

        /**
         * Whether a field named {@code name} materialized at this branch's source would reach the branch output. A
         * {@link ResolvingProject} is asked whether the terms it was written with admit the name, so {@code KEEP *} lets it through
         * while a pattern-less {@code KEEP} does not. Any other {@link Project} has no pattern to consult and an {@link Aggregate}
         * collapses the rows, so neither can surface it. {@link InlineStats} keeps those input rows, so the check continues at the
         * aggregate's input.
         */
        public static boolean branchCanSurfaceLoadedField(LogicalPlan plan, String name) {
            return canSurfaceFromSource(plan, name, true, null);
        }

        /**
         * Like {@link #branchCanSurfaceLoadedField(LogicalPlan, String)}, but a {@link MergePlan} reached in {@code plan} is answered by
         * {@code mergeCanSurface} rather than treated as hiding the field.
         */
        public static boolean branchCanSurfaceLoadedField(LogicalPlan plan, String name, Predicate<MergePlan> mergeCanSurface) {
            return canSurfaceFromSource(plan, name, true, mergeCanSurface);
        }

        private static boolean canSurfaceFromSource(
            LogicalPlan plan,
            String name,
            boolean consultResolvingProject,
            @Nullable Predicate<MergePlan> mergeCanSurface
        ) {
            return switch (plan) {
                case EsRelation esRelation -> esRelation.indexMode() != IndexMode.LOOKUP;
                case ResolvingProject resolvingProject when consultResolvingProject -> resolvingProject.admitsLateUnmappedField(name)
                    && canSurfaceFromSource(resolvingProject.child(), name, true, mergeCanSurface);
                case Project unused -> false;
                case InlineStats inlineStats -> canSurfaceFromSource(
                    inlineStats.aggregate().child(),
                    name,
                    consultResolvingProject,
                    mergeCanSurface
                );
                case Aggregate unused -> false;
                case Join join when join.config().type() == JoinTypes.LEFT
                    || (join instanceof SubqueryJoin && join.config().type() == JoinTypes.INNER) -> canSurfaceFromSource(
                        join.left(),
                        name,
                        consultResolvingProject,
                        mergeCanSurface
                    );
                case UnaryPlan unaryPlan -> canSurfaceFromSource(unaryPlan.child(), name, consultResolvingProject, mergeCanSurface);
                case MergePlan mergePlan when mergeCanSurface != null -> mergeCanSurface.test(mergePlan);
                case null, default -> false;
            };
        }

        /** The inputs are sent as text, so a non-string one is converted to a string. */
        private LogicalPlan resolveDecision(
            Decision decision,
            List<Attribute> childrenOutput,
            AnalyzerContext context,
            boolean readChildren
        ) {
            List<Alias> newFields = new ArrayList<>(decision.inputFields().size());
            for (Alias field : decision.inputFields()) {
                Alias resolved = (Alias) field.transformUp(
                    UnresolvedAttribute.class,
                    ua -> orChildRead(resolveAttribute(ua, childrenOutput), ua, childrenOutput, readChildren)
                );
                if (resolved.resolved() && DataType.isString(resolved.dataType()) == false) {
                    resolved = resolved.replaceChild(
                        ToString.implicit(resolved.child().source(), resolved.child(), context.configuration())
                    );
                }
                newFields.add(resolved);
            }
            return decision.withInputFields(newFields);
        }

        private LogicalPlan resolveRerank(Rerank rerank, List<Attribute> childrenOutput, AnalyzerContext context, boolean readChildren) {
            List<Alias> newFields = new ArrayList<>();
            boolean changed = false;

            // Do not need to cast as string if there are multiple rerank fields since it will be converted to YAML.
            boolean castRerankFieldsAsString = rerank.rerankFields().size() < 2;

            // First resolving fields used in expression
            for (Alias field : rerank.rerankFields()) {
                Alias resolved = (Alias) field.transformUp(
                    UnresolvedAttribute.class,
                    ua -> orChildRead(resolveAttribute(ua, childrenOutput), ua, childrenOutput, readChildren)
                );

                if (resolved.resolved()) {
                    if (castRerankFieldsAsString
                        && rerank.isValidRerankField(resolved)
                        && DataType.isString(resolved.dataType()) == false) {
                        resolved = resolved.replaceChild(
                            ToString.implicit(resolved.child().source(), resolved.child(), context.configuration())
                        );
                    }
                }

                newFields.add(resolved);
                changed |= resolved != field;
            }

            if (changed) {
                rerank = rerank.withRerankFields(newFields);
            }

            // Ensure the score attribute is present in the output.
            if (rerank.scoreAttribute() instanceof UnresolvedAttribute ua) {
                Attribute resolved = resolveAttribute(ua, childrenOutput);
                if (resolved.resolved() == false || resolved.dataType() != DOUBLE) {
                    if (ua.name().equals(MetadataAttribute.SCORE)) {
                        resolved = (Attribute) MetadataAttribute.create(Source.EMPTY, MetadataAttribute.SCORE);
                    } else {
                        resolved = new ReferenceAttribute(resolved.source(), null, resolved.name(), DOUBLE);
                    }
                }
                rerank = rerank.withScoreAttribute(resolved);
            }

            return rerank;
        }

        private List<Attribute> resolveUsingColumns(List<Attribute> cols, List<Attribute> output, String side) {
            List<Attribute> resolved = new ArrayList<>(cols.size());
            for (Attribute col : cols) {
                if (col instanceof UnresolvedAttribute ua) {
                    Attribute resolvedField = maybeResolveAttribute(ua, output);
                    if (resolvedField instanceof UnresolvedAttribute ucol) {
                        String message = ua.unresolvedMessage();
                        String match = "column [" + ucol.name() + "]";
                        resolvedField = ucol.withUnresolvedMessage(message.replace(match, match + " in " + side + " side of join"));
                    }
                    resolved.add(resolvedField);
                } else {
                    // Multi-key LOOKUP JOIN re-entry after ResolveUnmapped: prior-pass-resolved keys pass through.
                    resolved.add(col);
                }
            }
            return resolved;
        }

        private LogicalPlan resolveFillNull(FillNull fillNull, AnalyzerContext context) {
            FillNull result = fillNull;
            // A bare `ON *` names nothing and so needs no resolution. Otherwise the targets as written are resolved now and again
            // whenever the child changes, so a pattern also matches a field that unmapped_fields loads below for a later command.
            if (fillNull.targetFields().isEmpty() == false) {
                var resolver = fillNull.targetResolver();
                if (resolver == null) {
                    List<NamedExpression> written = fillNull.targetFields();
                    Map<NamedExpression, NameId> patternIds = new IdentityHashMap<>();
                    for (NamedExpression target : written) {
                        if (target instanceof UnresolvedNamePattern) {
                            patternIds.put(target, new NameId());
                        }
                    }
                    resolver = input -> resolveFillNullTargets(written, patternIds, input);
                }
                result = fillNull.withTargetResolver(resolver);
            }
            if (result.inputsResolved() && result.expressionsResolved() == false) {
                result = result.withConfiguration(context.configuration());
            }
            return result;
        }

        // Names co-listed with a `*` are resolved too, so a typo is still reported; a name or pattern that matches nothing stays unresolved
        // so the Verifier reports it.
        private static List<NamedExpression> resolveFillNullTargets(
            List<NamedExpression> targets,
            Map<NamedExpression, NameId> patternIds,
            List<Attribute> childOutput
        ) {
            LinkedHashSet<NamedExpression> resolved = new LinkedHashSet<>();
            for (NamedExpression target : targets) {
                if (target instanceof UnresolvedNamePattern up) {
                    // A pattern that matches nothing comes back under a new id each time; pin it so re-resolving an unchanged child
                    // does not change the plan.
                    for (Attribute matched : resolveAgainstList(up, childOutput)) {
                        resolved.add(
                            matched instanceof UnresolvedAttribute ua
                                ? new UnresolvedPattern(ua.source(), ua.qualifier(), ua.name(), patternIds.get(up), ua.unresolvedMessage())
                                : matched
                        );
                    }
                } else if (target instanceof UnresolvedAttribute ua) {
                    resolved.addAll(resolveAgainstList(ua, childOutput));
                } else {
                    resolved.add(target);
                }
            }
            return new ArrayList<>(resolved);
        }

        public static FieldAttribute unmappedKeyword(Attribute attribute) {
            String name = attribute.name();
            int lastDot = name.lastIndexOf('.');
            String parentName = lastDot < 0 ? null : name.substring(0, lastDot);
            String leafName = lastDot < 0 ? name : name.substring(lastDot + 1);
            return new FieldAttribute(
                attribute.source(),
                parentName,
                attribute.qualifier(),
                name,
                new PotentiallyUnmappedKeywordEsField(leafName)
            );
        }

        /**
         * Adds {@code fields} to the output of {@code esr}, which is how a field is loaded from {@code _source} (or nullified) at the
         * relation: {@code ResolveUnmapped} and {@link #resolveMergePlan}, loading a column a merge branch lacks, both do it, so both
         * use this. Not for a lookup index, which has no unmapped fields to load; and a field that the relation already has is not
         * added again. With {@code replaceNoFieldsMarker}, the no-fields marker of an empty-mapping relation does not remain in its
         * output once real fields are added; {@link #resolveMergePlan} keeps it, as it is never a merge column anyway.
         */
        public static EsRelation withAdditionalAttributesUnlessLookup(
            EsRelation esr,
            List<? extends Attribute> fields,
            boolean replaceNoFieldsMarker
        ) {
            if (esr.indexMode() == IndexMode.LOOKUP) {
                return esr;
            }
            Set<String> existingNames = new HashSet<>(Expressions.names(esr.output()));
            List<Attribute> newFields = fields.stream().filter(field -> existingNames.add(field.name())).collect(Collectors.toList());
            if (newFields.isEmpty()) {
                return esr;
            }
            return replaceNoFieldsMarker && esr.output().equals(NO_FIELDS)
                ? esr.withAttributes(newFields)
                : esr.withAdditionalAttributes(newFields);
        }

        /**
         * A {@link FieldAttribute} backed by a {@link MissingEsField} of type {@link DataType#NULL}, i.e., the
         * {@code unmapped_fields="nullify"} marker.
         */
        public static FieldAttribute nullifyField(Attribute attribute) {
            return new FieldAttribute(
                attribute.source(),
                null,
                attribute.qualifier(),
                attribute.name(),
                new MissingEsField(attribute.name())
            );
        }

        private LogicalPlan resolveFuse(Fuse fuse, List<Attribute> childrenOutput) {
            Source source = fuse.source();
            Attribute score = fuse.score();
            if (score instanceof UnresolvedAttribute) {
                score = maybeResolveAttribute((UnresolvedAttribute) score, childrenOutput);
            }
            if (score instanceof UnresolvedAttribute ua && score.name().equals(MetadataAttribute.SCORE)) {
                score = ua.withUnresolvedMessage(
                    "FUSE requires a score column, default [" + MetadataAttribute.SCORE + "] column not found."
                );
            }

            Attribute discriminator = fuse.discriminator();
            if (discriminator instanceof UnresolvedAttribute) {
                discriminator = maybeResolveAttribute((UnresolvedAttribute) discriminator, childrenOutput);
            }
            if (discriminator instanceof UnresolvedAttribute ua && discriminator.name().equals(Fork.FORK_FIELD)) {
                discriminator = ua.withUnresolvedMessage(
                    "FUSE requires a column to group by, default [" + Fork.FORK_FIELD + "] column not found."
                );
            }

            List<NamedExpression> keys = fuse.keys().stream().map(attr -> {
                if (attr.resolved()) {
                    return attr;
                }
                attr = maybeResolveAttribute((UnresolvedAttribute) attr, childrenOutput);

                if (attr instanceof UnresolvedAttribute ua && ua.name().equals(IdFieldMapper.NAME)) {
                    return ua.withUnresolvedMessage("FUSE requires a key column, default [" + IdFieldMapper.NAME + "] column not found");
                }

                if (attr instanceof UnresolvedAttribute ua && ua.name().equals(MetadataAttribute.INDEX)) {
                    return ua.withUnresolvedMessage(
                        "FUSE requires a key column, default [" + MetadataAttribute.INDEX + "] column not found"
                    );
                }

                return attr;
            }).toList();

            // some attributes were unresolved or the wrong type
            // we return Fuse here so that the Verifier can raise an error message
            if (score instanceof UnresolvedAttribute
                || (score.resolved() && score.dataType() != DOUBLE)
                || discriminator instanceof UnresolvedAttribute
                || (discriminator.resolved() && DataType.isString(discriminator.dataType()) == false)
                || keys.stream().allMatch(attr -> attr.resolved() && DataType.isString(attr.dataType())) == false) {
                return new Fuse(fuse.source(), fuse.child(), score, discriminator, keys, fuse.fuseType(), fuse.options());
            }

            LogicalPlan scoreEval = new FuseScoreEval(source, fuse.child(), score, discriminator, fuse.fuseType(), fuse.options());

            // create aggregations
            Expression aggFilter = new Literal(source, true, DataType.BOOLEAN);

            List<NamedExpression> aggregates = new ArrayList<>();
            aggregates.add(
                new Alias(
                    source,
                    score.name(),
                    new Sum(source, score, aggFilter, AggregateFunction.NO_WINDOW, SummationMode.COMPENSATED_LITERAL)
                )
            );

            for (Attribute attr : childrenOutput) {
                if (attr.name().equals(score.name())) {
                    continue;
                }
                // _fork differs per branch for the same document, use VALUES to collect all
                // branch names into a multi-value field
                // All other columns come from the same document in every branch, use
                // FIRST(col, NULL), as "any value"
                Expression agg = attr.name().equals(discriminator.name())
                    ? new Values(source, attr, aggFilter, AggregateFunction.NO_WINDOW)
                    : new First(source, attr, Literal.NULL).withFilter(new IsNotNull(source, attr));
                if (agg.resolved()) {
                    aggregates.add(new Alias(source, attr.name(), agg));
                }
            }

            return resolveAggregate(new Aggregate(source, scoreEval, new ArrayList<>(keys), aggregates), childrenOutput);
        }

        /**
         * Above this many child attributes, exact-name resolution builds a one-shot name index for the node
         * instead of rescanning the whole output per reference, turning O(references * fields) into
         * O(fields + references). Below it, the per-reference scan is cheaper than building the map.
         */
        static final int NAME_INDEX_THRESHOLD_DEFAULT = 128;
        static volatile int nameIndexThreshold = NAME_INDEX_THRESHOLD_DEFAULT;

        /**
         * Test-only hook to force the exact-name resolution path regardless of output width: {@code 0} always uses
         * the name index, {@link Integer#MAX_VALUE} always uses the linear scan. Callers MUST restore the default
         * with {@link #resetNameIndexThreshold()} afterwards.
         */
        public static void setNameIndexThresholdForTests(int threshold) {
            nameIndexThreshold = threshold;
        }

        public static void resetNameIndexThreshold() {
            nameIndexThreshold = NAME_INDEX_THRESHOLD_DEFAULT;
        }

        // Resolve references for nodes without a dedicated resolver (WHERE, SORT, LIMIT, ...).
        private LogicalPlan resolveExpressions(LogicalPlan plan, List<Attribute> childrenOutput) {
            return resolveExpressions(plan, childrenOutput, null);
        }

        /**
         * @param namesOfColumns see {@link #namesOfColumns}: every other name in {@code plan} may be a child of a map-like column.
         *                       {@code null} if none may.
         */
        private LogicalPlan resolveExpressions(
            LogicalPlan plan,
            List<Attribute> childrenOutput,
            @Nullable List<Expression> namesOfColumns
        ) {
            if (namesOfColumns != null) {
                return plan.transformExpressionsOnly(UnresolvedAttribute.class, ua -> {
                    for (Expression column : namesOfColumns) {
                        if (column == ua) {
                            return maybeResolveAttribute(ua, childrenOutput);
                        }
                    }
                    return resolveName(ua, childrenOutput, true);
                });
            }
            if (childrenOutput.size() <= nameIndexThreshold) {
                return plan.transformExpressionsOnly(UnresolvedAttribute.class, ua -> maybeResolveAttribute(ua, childrenOutput));
            }
            // Build the exact-name index lazily on first reference so ref-less wide nodes (e.g. LIMIT) don't pay for it.
            Holder<Map<String, List<Attribute>>> nameIndex = new Holder<>();
            return plan.transformExpressionsOnly(UnresolvedAttribute.class, ua -> {
                if (nameIndex.get() == null) {
                    nameIndex.set(buildNameIndex(childrenOutput));
                }
                return maybeResolveAttribute(ua, nameIndex.get(), childrenOutput);
            });
        }

        // Skips synthetic attributes to match the scanning resolver; duplicate names share a bucket so they stay ambiguous.
        private static Map<String, List<Attribute>> buildNameIndex(List<Attribute> attrs) {
            Map<String, List<Attribute>> index = new HashMap<>(attrs.size());
            for (Attribute a : attrs) {
                if (a.synthetic() == false) {
                    index.computeIfAbsent(a.name(), k -> new ArrayList<>(1)).add(a);
                }
            }
            return index;
        }

        private Attribute maybeResolveAttribute(UnresolvedAttribute ua, List<Attribute> childrenOutput) {
            return maybeResolveAttribute(ua, childrenOutput, log);
        }

        private Attribute maybeResolveAttribute(
            UnresolvedAttribute ua,
            Map<String, List<Attribute>> nameIndex,
            List<Attribute> childrenOutput
        ) {
            // if we already tried and failed to resolve this attribute, don't try again
            if (ua.customMessage()) {
                return ua;
            }
            return resolveAttribute(ua, nameIndex, childrenOutput, log);
        }

        private static Attribute maybeResolveAttribute(UnresolvedAttribute ua, List<Attribute> childrenOutput, Logger logger) {
            // if we already tried and failed to resolve this attribute, don't try again
            if (ua.customMessage()) {
                return ua;
            }
            return resolveAttribute(ua, childrenOutput, logger);
        }

        private Attribute resolveAttribute(UnresolvedAttribute ua, List<Attribute> childrenOutput) {
            return resolveAttribute(ua, childrenOutput, log);
        }

        private static Attribute resolveAttribute(UnresolvedAttribute ua, List<Attribute> childrenOutput, Logger logger) {
            return resolveAttribute(ua, null, childrenOutput, logger);
        }

        private static Attribute resolveAttribute(
            UnresolvedAttribute ua,
            Map<String, List<Attribute>> nameIndex,
            List<Attribute> childrenOutput,
            Logger logger
        ) {
            Attribute resolved = ua;
            List<Attribute> named = nameIndex == null
                ? resolveAgainstList(ua, childrenOutput)
                : resolveAgainstList(ua, nameIndex, childrenOutput);
            // if resolved, return it; otherwise keep it in place to be resolved later
            if (named.size() == 1) {
                resolved = named.get(0);
                if (logger != null && logger.isTraceEnabled() && resolved.resolved()) {
                    logger.trace("Resolved {} to {}", ua, resolved);
                }
            } else {
                if (named.size() > 0) {
                    resolved = ua.withUnresolvedMessage("Resolved [" + ua + "] unexpectedly to multiple attributes " + named);
                }
            }
            return resolved;
        }

        private LogicalPlan resolveEval(Eval eval, List<Attribute> childOutput, boolean readChildren) {
            var resolved = resolveFields(eval.fields(), childOutput, readChildren);
            return resolved != null ? new Eval(eval.source(), eval.child(), resolved) : eval;
        }

        /**
         * Resolve Row fields, allowing later fields to reference earlier ones using attribute references.
         * Field deduplication (shadowing) is handled by {@link Row#output()} via mergeOutputAttributes.
         */
        private LogicalPlan resolveRow(Row row) {
            var resolved = resolveFields(row.fields(), List.of(), false);
            return resolved != null ? new Row(row.source(), resolved) : row;
        }

        private List<Alias> resolveFields(List<Alias> fields, List<Attribute> initialInputs, boolean readChildren) {
            Set<String> evalFieldNames = new HashSet<>(fields.size());
            for (Alias f : fields) {
                evalFieldNames.add(f.name());
            }
            List<Attribute> allResolvedInputs = new ArrayList<>(initialInputs);
            // What a child is looked up in: an earlier field that is not resolved yet is in here too, as an unresolved name, and
            // hides the input column of its name. What is under such a name is only known once it is resolved.
            List<Attribute> childScope = readChildren ? new ArrayList<>(initialInputs) : allResolvedInputs;
            List<Alias> newFields = new ArrayList<>();
            boolean changed = false;
            for (Alias field : fields) {
                Alias result = (Alias) field.transformUp(UnresolvedAttribute.class, ua -> {
                    Expression resolved = orChildRead(resolveAttribute(ua, allResolvedInputs), ua, childScope, readChildren);
                    // If the unresolved attribute references another EVAL field, give it another opportunity to resolve
                    // in the next pass (after implicit casting has run). If we set customMessage() it won't try to resolve again
                    if (resolved instanceof UnresolvedAttribute u
                        && u.customMessage()
                        && (evalFieldNames.contains(ua.name()) || readChildren && ChildReads.mayBeChild(ua, childScope))) {
                        return ua;
                    }
                    return resolved;
                });

                changed |= result != field;
                newFields.add(result);

                if (result.resolved()) {
                    // for proper resolution, duplicate attribute names are problematic, only last occurrence matters
                    Attribute existing = allResolvedInputs.stream()
                        .filter(attr -> attr.name().equals(result.name()))
                        .findFirst()
                        .orElse(null);
                    if (existing != null) {
                        allResolvedInputs.remove(existing);
                    }
                    allResolvedInputs.add(result.toAttribute());
                }
                if (readChildren) {
                    childScope.removeIf(hidden -> hidden.name().equals(result.name()));
                    childScope.add(result.toAttribute());
                }
            }
            return changed ? newFields : null;
        }

        /**
         * resolve each item manually.
         *
         * Fields are added in the order they appear.
         *
         * If one field matches multiple expressions, the following precedence rules apply (higher to lower):
         * 1. complete field name (ie. no wildcards)
         * 2. partial wildcard expressions (eg. fieldNam*)
         * 3. wildcard only (ie. *)
         *
         * If a field name matches multiple expressions with the same precedence, last one is used.
         *
         * A few examples below:
         *
         * // full name
         * row foo = 1, bar = 2 | keep foo, bar, foo   ->  bar, foo
         *
         * // the full name has precedence on wildcard expression
         * row foo = 1, bar = 2 | keep foo, bar, foo*   ->  foo, bar
         *
         * // the two wildcard expressions have the same priority, even though the first one is more specific
         * // so last one wins
         * row foo = 1, bar = 2 | keep foo*, bar, fo*   ->  bar, foo
         *
         * // * has the lowest priority
         * row foo = 1, bar = 2 | keep *, foo   ->  bar, foo
         * row foo = 1, bar = 2 | keep foo, *   ->  foo, bar
         * row foo = 1, bar = 2 | keep bar*, foo, *   ->  bar, foo
         */
        private static LogicalPlan resolveKeep(Keep keep, UnmappedResolution unmappedResolution) {
            if (unmappedResolution != UnmappedResolution.DEFAULT) {
                UnmatchedPatterns unmatchedPatterns = unmappedResolution.loadsAllUnmappedFields()
                    ? UnmatchedPatterns.IGNORE
                    : UnmatchedPatterns.FAIL;
                return new ResolvingProject(
                    keep.source(),
                    keep.child(),
                    new ResolvingProject.Command(
                        ResolvingProject.Kind.KEEP,
                        keep.projections(),
                        inputAttributes -> keepResolver(keep.projections(), inputAttributes, unmatchedPatterns)
                    )
                );
            }
            List<NamedExpression> resolved = keepResolver(keep.projections(), keep.child().output(), UnmatchedPatterns.FAIL);
            // Provenance for the external-metadata surfacing rule: when a Keep projection lists an
            // engine-synthesized virtual column (ExternalMetadataAttribute), emit a Keep node, not
            // a bare Project, so planWithoutSyntheticAttributes can tell "the user kept this
            // virtual column" apart from "a DROP carried it forward". A DROP resolves to a plain
            // Project (resolveDrop). KEEP * keeps ExternalMetadataAttribute, so a dataset KEEP *
            // that includes METADATA-bound columns also emits Keep.
            //
            // Regular-index KEEP has no ExternalMetadataAttribute and resolves to a plain Project.
            boolean keptVirtual = false;
            for (NamedExpression ne : resolved) {
                if (ne instanceof VirtualAttribute) {
                    keptVirtual = true;
                    break;
                }
            }
            return keptVirtual ? new Keep(keep.source(), keep.child(), resolved) : new Project(keep.source(), keep.child(), resolved);
        }

        // Star expansion keeps concrete attributes and {@link ExternalMetadataAttribute}
        // (METADATA-bound on FROM <dataset>). Any other {@link VirtualAttribute} is hidden,
        // identified by type so a new virtual attribute is omitted from {@code *} without a
        // name check. {@link ExternalMetadataAttribute} is the only {@link VirtualAttribute},
        // so the skip matches nothing until another implementation exists.
        private static <T extends NamedExpression> List<T> withoutHiddenVirtualAttributes(List<T> attributes) {
            List<T> filtered = new ArrayList<>(attributes.size());
            for (T attr : attributes) {
                if (attr instanceof VirtualAttribute && attr instanceof ExternalMetadataAttribute == false) {
                    continue;
                }
                filtered.add(attr);
            }
            return filtered;
        }

        /** What a wildcard projection that matches nothing in the child output should do. */
        private enum UnmatchedPatterns {
            /** Drop the wildcard: it may only match unmapped fields, which are not columns. */
            IGNORE,
            /** Keep the unresolved attribute so the {@code Verifier} reports "No matches found". */
            FAIL
        }

        private static List<NamedExpression> keepResolver(
            List<? extends NamedExpression> projections,
            List<Attribute> childOutput,
            UnmatchedPatterns unmatchedPatterns
        ) {
            List<NamedExpression> resolvedProjections;
            // start with projections

            // no projection specified or just *
            if (projections.isEmpty() || (projections.size() == 1 && projections.getFirst() instanceof UnresolvedStar)) {
                // Widen List<Attribute> to List<NamedExpression> via copy; safe because every
                // Attribute is a NamedExpression and the result is a fresh, mutable list.
                resolvedProjections = new ArrayList<>(withoutHiddenVirtualAttributes(childOutput));
            }
            // otherwise resolve them
            else {
                // Build the exact-name index lazily and only for wide outputs; pattern/star projections don't use it.
                boolean useIndex = childOutput.size() > nameIndexThreshold;
                Holder<Map<String, List<Attribute>>> nameIndex = new Holder<>();
                Map<NamedExpression, Integer> priorities = new LinkedHashMap<>();
                for (var proj : projections) {
                    final List<Attribute> resolved;
                    final int priority;
                    if (proj instanceof UnresolvedStar) {
                        // KEEP x, * on an empty mapping: * would otherwise keep the <no-fields> placeholder
                        // after ResolveUnmapped has already replaced it on the relation with x.
                        resolved = withoutHiddenVirtualAttributes(childOutput).stream()
                            .filter(a -> NO_FIELDS_NAME.equals(a.name()) == false)
                            .toList();
                        priority = 4;
                    } else if (proj instanceof UnresolvedNamePattern up) {
                        List<Attribute> matched = resolveAgainstList(up, childOutput);
                        // A wildcard that matches nothing resolves to a single unresolved UnresolvedAttribute. Under
                        // LOAD_ALL it may match only unmapped source fields, which are not columns, so skip it here
                        // instead of failing with "No matches found".
                        if (unmatchedPatterns == UnmatchedPatterns.IGNORE
                            && matched.size() == 1
                            && matched.getFirst() instanceof UnresolvedAttribute) {
                            continue;
                        }
                        resolved = matched;
                        priority = 3;
                    } else if (proj instanceof UnsupportedAttribute) {
                        resolved = List.of(proj.toAttribute());
                        priority = 2;
                    } else if (proj instanceof UnresolvedAttribute ua) {
                        if (useIndex) {
                            if (nameIndex.get() == null) {
                                nameIndex.set(buildNameIndex(childOutput));
                            }
                            resolved = resolveAgainstList(ua, nameIndex.get(), childOutput);
                        } else {
                            resolved = resolveAgainstList(ua, childOutput);
                        }
                        priority = 1;
                    } else if (proj.resolved()) {
                        resolved = List.of(proj.toAttribute());
                        priority = 0;
                    } else {
                        throw new EsqlIllegalArgumentException("unexpected projection: " + proj);
                    }
                    for (var attr : resolved) {
                        Integer previousPrio = priorities.get(attr);
                        if (previousPrio == null || previousPrio >= priority) {
                            priorities.remove(attr);
                            priorities.put(attr, priority);
                        }
                    }
                }
                resolvedProjections = new ArrayList<>(priorities.keySet());
            }

            return resolvedProjections;
        }

        private static LogicalPlan resolveDrop(Drop drop, UnmappedResolution unmappedResolution) {
            return unmappedResolution != UnmappedResolution.DEFAULT
                ? new ResolvingProject(
                    drop.source(),
                    drop.child(),
                    new ResolvingProject.Command(
                        ResolvingProject.Kind.DROP,
                        drop.removals(),
                        inputAttributes -> dropResolver(drop.removals(), inputAttributes, UnmatchedPatterns.IGNORE)
                    )
                )
                : new Project(drop.source(), drop.child(), dropResolver(drop.removals(), drop.output(), UnmatchedPatterns.FAIL));
        }

        private static List<NamedExpression> dropResolver(
            List<NamedExpression> removals,
            List<Attribute> childOutput,
            UnmatchedPatterns unmatchedPatterns
        ) {
            // DROP must operate over the full childOutput — including any external metadata
            // (`_file.*`, partition columns) the user already pulled in via KEEP — so it can
            // remove a data column without silently stripping previously-kept virtual columns.
            // Wildcard / default-output filtering is handled in keepResolver and
            // planWithoutSyntheticAttributes, not here.
            //
            // A LinkedHashSet keeps output order while giving O(1) removal, so dropping many columns
            // is O(childOutput + removals) instead of a removeIf-per-removal O(removals × childOutput).
            // childOutput attributes are unique by name id (same assumption keepResolver relies on when
            // it keys `priorities` by attribute), so seeding the set does not collapse distinct columns.
            // Only exact-name removals use the name index, built lazily on the first UnresolvedAttribute
            // (for wide outputs); wildcard removals still scan, as they can match many attributes at once.
            LinkedHashSet<NamedExpression> resolvedProjections = new LinkedHashSet<>(childOutput);
            boolean useIndex = childOutput.size() > nameIndexThreshold;
            Holder<Map<String, List<Attribute>>> nameIndex = new Holder<>();

            for (NamedExpression ne : removals) {
                List<? extends NamedExpression> resolved;

                if (ne instanceof UnresolvedNamePattern np) {
                    resolved = resolveAgainstList(np, childOutput);
                    // A wildcard that matches no field resolves to a single unresolved UnresolvedAttribute.
                    if (unmatchedPatterns == UnmatchedPatterns.IGNORE
                        && resolved.size() == 1
                        && resolved.getFirst() instanceof UnresolvedAttribute) {
                        continue;
                    }
                } else if (ne instanceof UnresolvedAttribute ua) {
                    if (useIndex) {
                        if (nameIndex.get() == null) {
                            nameIndex.set(buildNameIndex(childOutput));
                        }
                        resolved = resolveAgainstList(ua, nameIndex.get(), childOutput);
                    } else {
                        resolved = resolveAgainstList(ua, childOutput);
                    }
                } else {
                    resolved = singletonList(ne);
                }

                // the return list might contain either resolved elements or unresolved ones.
                // if things are resolved, remove them - if not add them to the list to trip the Verifier;
                // thus make sure to remove the intersection but add the unresolved difference (if any).
                // removeAll(List) rescans matches per element only once resolvedProjections has shrunk to <= the
                // match count (AbstractSet.removeAll); wrap just that case in a HashSet.
                boolean wrapMatches = resolved.size() > 1 && resolvedProjections.size() <= resolved.size();
                resolvedProjections.removeAll(wrapMatches ? new HashSet<>(resolved) : resolved);
                // but add non-projected, unresolved extras to later trip the Verifier.
                resolved.forEach(r -> {
                    if (r.resolved() == false && r instanceof UnsupportedAttribute == false) {
                        resolvedProjections.add(r);
                    }
                });
            }

            return new ArrayList<>(resolvedProjections);
        }

        private LogicalPlan resolveRename(Rename rename, UnmappedResolution unmappedResolution) {
            return unmappedResolution == UnmappedResolution.DEFAULT
                ? new Project(rename.source(), rename.child(), projectionsForRename(rename, rename.child().output(), log))
                : new ResolvingProject(
                    rename.source(),
                    rename.child(),
                    new ResolvingProject.Command(
                        ResolvingProject.Kind.RENAME,
                        rename.renamings(),
                        inputAttributes -> projectionsForRename(rename, inputAttributes, log)
                    )
                );
        }

        /**
         * This will compute the projections for a {@link Rename}.
         */
        public static List<NamedExpression> projectionsForRename(Rename rename, List<Attribute> inputAttributes, Logger logger) {
            List<Attribute> childrenOutput = new ArrayList<>(inputAttributes);
            List<NamedExpression> projections = new ArrayList<>(inputAttributes);

            int renamingsCount = rename.renamings().size();
            List<NamedExpression> unresolved = new ArrayList<>(renamingsCount);
            Map<String, String> reverseAliasing = new HashMap<>(renamingsCount); // `| rename a as x` => map(a: x)

            rename.renamings().forEach(alias -> {
                // skip NOPs: `| rename a as a`
                if (alias.child() instanceof UnresolvedAttribute ua && alias.name().equals(ua.name()) == false) {
                    // remove attributes overwritten by a renaming: `| keep a, b, c | rename a as b`
                    projections.removeIf(x -> x.name().equals(alias.name()));
                    childrenOutput.removeIf(x -> x.name().equals(alias.name()));

                    var resolved = maybeResolveAttribute(ua, childrenOutput, logger);
                    if (resolved instanceof UnsupportedAttribute || resolved.resolved()) {
                        var realiased = (NamedExpression) alias.replaceChildren(List.of(resolved));
                        projections.replaceAll(x -> x.equals(resolved) ? realiased : x);
                        childrenOutput.removeIf(x -> x.equals(resolved));
                        reverseAliasing.put(resolved.name(), alias.name());
                    } else { // remained UnresolvedAttribute
                        // is the current alias referencing a previously declared alias?
                        boolean updated = false;
                        if (reverseAliasing.containsValue(resolved.name())) {
                            for (var li = projections.listIterator(); li.hasNext();) {
                                // does alias still exist? i.e. it hasn't been renamed again (`| rename a as b, b as c, b as d`)
                                if (li.next() instanceof Alias a && a.name().equals(resolved.name())) {
                                    reverseAliasing.put(resolved.name(), alias.name());
                                    // update aliased projection in place
                                    li.set(alias.replaceChildren(a.children()));
                                    updated = true;
                                    break;
                                }
                            }
                        }
                        if (updated == false) {
                            var u = resolved;
                            var previousAliasName = reverseAliasing.get(resolved.name());
                            if (previousAliasName != null) {
                                String message = LoggerMessageFormat.format(
                                    null,
                                    "Column [{}] renamed to [{}] and is no longer available [{}]",
                                    resolved.name(),
                                    previousAliasName,
                                    alias.sourceText()
                                );
                                u = ua.withUnresolvedMessage(message);
                            }
                            unresolved.add(alias.replaceChild(u)); // keep the alias around for potential later resolution
                        }
                    }
                }
            });

            // add unresolved renamings to later trip the Verifier.
            projections.addAll(unresolved);

            return projections;
        }

        private LogicalPlan resolveEnrich(Enrich enrich, List<Attribute> childrenOutput) {
            if (enrich.matchField().toAttribute() instanceof UnresolvedAttribute ua) {
                Attribute resolved = maybeResolveAttribute(ua, childrenOutput);
                if (resolved.equals(ua)) {
                    return enrich;
                }
                // For type-conflicted fields, defer to ResolveUnionTypes and ultimately UnionTypesCleanup (which produces the "Cannot use
                // field ... due to ambiguities" error for incompatible ones). Reading dataType() off an TypeConflictedField returns
                // UNSUPPORTED, which would otherwise produce a misleading error here.
                boolean deferToUnionTypes = resolved instanceof FieldAttribute fa && fa.hasTypeConflicts();
                if (deferToUnionTypes == false && resolved.resolved() && resolved.dataType() != NULL && enrich.policy() != null) {
                    String matchType = enrich.policy().getType();
                    List<DataType> allowed = allowedEnrichTypes(matchType);
                    if (allowed.contains(resolved.dataType()) == false) {
                        resolved = ua.withUnresolvedMessage(
                            Strings.format(
                                "Unsupported type [%s] for enrich matching field [%s]; only [%s] allowed for type [%s]",
                                resolved.dataType().typeName(),
                                ua.name(),
                                allowed.stream().map(DataType::typeName).collect(Collectors.joining(", ")),
                                matchType
                            )
                        );
                    }
                }
                return new Enrich(
                    enrich.source(),
                    enrich.child(),
                    enrich.mode(),
                    enrich.policyName(),
                    resolved,
                    enrich.policy(),
                    enrich.concreteIndices(),
                    enrich.enrichFields()
                );
            }
            return enrich;
        }

        private LogicalPlan resolveMMR(MMR mmr, List<Attribute> childrenOutput) {
            MMR resolved = (MMR) mmr.transformExpressionsOnly(UnresolvedAttribute.class, ua -> maybeResolveAttribute(ua, childrenOutput));

            Expression queryVector = resolved.queryVector();

            if (queryVector != null
                && queryVector.resolved()
                && (queryVector.dataType().isNumeric() || queryVector.dataType() == KEYWORD)) {
                return new MMR(
                    resolved.source(),
                    resolved.child(),
                    resolved.diversifyField(),
                    resolved.limit(),
                    new ToDenseVector(resolved.queryVector().source(), resolved.queryVector()),
                    resolved.options()
                );
            }

            return resolved;
        }

        private static final List<DataType> GEO_TYPES = List.of(GEO_POINT, GEO_SHAPE);
        private static final List<DataType> NON_GEO_TYPES = List.of(KEYWORD, TEXT, IP, LONG, INTEGER, FLOAT, DOUBLE, DATETIME);

        private List<DataType> allowedEnrichTypes(String matchType) {
            return matchType.equals(GEO_MATCH_TYPE) ? GEO_TYPES : NON_GEO_TYPES;
        }
    }

    private static List<Attribute> resolveAgainstList(UnresolvedNamePattern up, Collection<Attribute> attrList) {
        UnresolvedAttribute ua = new UnresolvedPattern(up.source(), up.pattern());
        Predicate<Attribute> matcher = a -> up.match(a.name());
        var matches = AnalyzerRules.maybeResolveAgainstList(matcher, () -> ua, attrList, true, a -> Analyzer.handleSpecialFields(ua, a));
        return potentialCandidatesIfNoMatchesFound(ua, matches, attrList, list -> UnresolvedNamePattern.errorMessage(up.pattern(), list));
    }

    private static List<Attribute> resolveAgainstList(UnresolvedAttribute ua, Collection<Attribute> attrList) {
        var matches = AnalyzerRules.maybeResolveAgainstList(ua, attrList, a -> Analyzer.handleSpecialFields(ua, a));
        return potentialCandidatesIfNoMatchesFound(ua, matches, attrList, ua::defaultUnresolvedMessage);
    }

    private static List<Attribute> resolveAgainstList(
        UnresolvedAttribute ua,
        Map<String, List<Attribute>> nameIndex,
        Collection<Attribute> attrList
    ) {
        var matches = AnalyzerRules.maybeResolveAgainstList(ua, nameIndex, a -> Analyzer.handleSpecialFields(ua, a));
        return potentialCandidatesIfNoMatchesFound(ua, matches, attrList, ua::defaultUnresolvedMessage);
    }

    private static List<Attribute> potentialCandidatesIfNoMatchesFound(
        UnresolvedAttribute ua,
        List<Attribute> matches,
        Collection<Attribute> attrList,
        java.util.function.Function<List<String>, String> messageProducer
    ) {
        if (ua.customMessage()) {
            return List.of();
        }
        // none found - add error message
        if (matches.isEmpty()) {
            Set<String> names = new HashSet<>(attrList.size());
            for (var a : attrList) {
                String nameCandidate = a.name();
                if (a instanceof UnresolvedAttribute == false && DataType.isPrimitive(a.dataType())) {
                    names.add(nameCandidate);
                }
            }
            var name = ua.name();
            UnresolvedAttribute unresolved = ua.withUnresolvedMessage(messageProducer.apply(StringUtils.findSimilar(name, names)));
            matches = singletonList(unresolved);
        }
        return matches;
    }

    private static Attribute handleSpecialFields(UnresolvedAttribute u, Attribute named) {
        return named.withLocation(u.source());
    }

    private static class ResolveConfigurationAware extends ParameterizedAnalyzerRule<LogicalPlan, AnalyzerContext> {

        @Override
        protected boolean skipResolved() {
            return false;
        }

        @Override
        protected LogicalPlan rule(LogicalPlan plan, AnalyzerContext context) {
            return plan.transformExpressionsUp(
                Expression.class,
                expression -> resolveConfigurationAware(expression, context.configuration())
            );
        }

        private static Expression resolveConfigurationAware(Expression expression, Configuration configuration) {
            if (expression instanceof ConfigurationAware ca && ca.configuration() == ConfigurationAware.CONFIGURATION_MARKER) {
                return ca.withConfiguration(configuration);
            }
            return expression;
        }
    }

    private static class ResolveTimestampBoundsAware extends ParameterizedAnalyzerRule<LogicalPlan, AnalyzerContext> {

        @Override
        protected boolean skipResolved() {
            return false;
        }

        @Override
        protected LogicalPlan rule(LogicalPlan plan, AnalyzerContext context) {
            var bounds = context.timestampBounds();
            if (bounds == null) {
                return plan;
            }
            if (plan instanceof TimestampBoundsAware.OfLogicalPlan tba && tba.needsTimestampBounds()) {
                plan = tba.withTimestampBounds(
                    Literal.dateTime(plan.source(), bounds.start()),
                    Literal.dateTime(plan.source(), bounds.end())
                );
            }
            return plan.transformExpressionsUp(Expression.class, expression -> {
                if (expression instanceof TimestampBoundsAware.OfExpression tba && tba.needsTimestampBounds()) {
                    return tba.withTimestampBounds(
                        Literal.dateTime(expression.source(), bounds.start()),
                        Literal.dateTime(expression.source(), bounds.end())
                    );
                }
                return expression;
            });
        }
    }

    private static class ResolveInference extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            return plan.transformExpressionsOnly(InferenceFunction.class, f -> resolveInferenceFunction(f, context))
                .transformDown(InferencePlan.class, p -> resolveInferencePlan(p, context));
        }

        private LogicalPlan resolveInferencePlan(InferencePlan<?> plan, AnalyzerContext context) {
            assert plan.inferenceId().resolved() && plan.inferenceId().foldable();

            if (plan instanceof DenseVector denseVector && denseVector.selectsDefaultInferenceId()) {
                DenseVector selected = selectDefaultInferenceId(denseVector, context);
                if (selected.inferenceId().resolved() == false) {
                    return selected;
                }
                plan = selected;
            }

            String inferenceId = BytesRefs.toString(plan.inferenceId().fold(FoldContext.small()));
            ResolvedInference resolvedInference = context.inferenceResolution().getResolvedInference(inferenceId);

            if (resolvedInference == null) {
                String error = context.inferenceResolution().getError(inferenceId);
                return plan.withInferenceResolutionError(inferenceId, error);
            }

            EnumSet<TaskType> acceptedTaskTypes = plan.acceptedTaskTypes();
            if (acceptedTaskTypes.contains(resolvedInference.taskType()) == false) {
                String error = "cannot use inference endpoint ["
                    + inferenceId
                    + "] with task type ["
                    + resolvedInference.taskType()
                    + "] within a "
                    + plan.nodeName()
                    + " command. Only inference endpoints with the task type "
                    + acceptedTaskTypes
                    + " are supported.";
                return plan.withInferenceResolutionError(inferenceId, error);
            }

            if (plan.isFoldable()) {
                // Transform foldable InferencePlan to Eval with function call
                return transformToEval(plan, inferenceId);
            }

            // DENSE_VECTOR routes text inputs by the endpoint's task type, so record it on the node for the planner.
            if (plan instanceof DenseVector denseVector) {
                return denseVector.withEndpointTaskType(resolvedInference.taskType());
            }

            return plan;
        }

        /**
         * Picks the first of {@link DenseVector#DEFAULT_INFERENCE_ID_CANDIDATES} that this deployment has and that serves the
         * command's input, so a query naming no endpoint runs wherever one of them exists. Pre-analysis resolved every candidate
         * (see {@link InferencePlan#candidateInferenceIds()}), so the chosen endpoint carries a validated task type; resolution
         * runs once, and an endpoint first named here could not be checked.
         * <p>
         * Returns the plan carrying a resolution error that names each candidate and why it was rejected, when this deployment
         * can use none of them.
         */
        private DenseVector selectDefaultInferenceId(DenseVector denseVector, AnalyzerContext context) {
            EnumSet<TaskType> acceptedTaskTypes = denseVector.acceptedTaskTypes();
            List<String> rejections = new ArrayList<>(DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES.size());
            for (String candidate : DenseVector.DEFAULT_INFERENCE_ID_CANDIDATES) {
                ResolvedInference resolvedInference = context.inferenceResolution().getResolvedInference(candidate);
                if (resolvedInference == null) {
                    rejections.add("[" + candidate + "]: " + context.inferenceResolution().getError(candidate));
                } else if (acceptedTaskTypes.contains(resolvedInference.taskType()) == false) {
                    rejections.add("[" + candidate + "]: task type [" + resolvedInference.taskType() + "] is not supported");
                } else {
                    return denseVector.withInferenceId(Literal.keyword(denseVector.inferenceId().source(), candidate));
                }
            }

            String error = "no inference endpoint is available for the "
                + denseVector.nodeName()
                + " command: "
                + String.join("; ", rejections)
                + ". Specify an endpoint using the ["
                + InferencePlan.INFERENCE_ID_OPTION_NAME
                + "] option.";
            return denseVector.withInferenceResolutionError(DenseVector.DEFAULT_INFERENCE_ID, error);
        }

        /**
         * Transforms a foldable InferencePlan to an Eval with the appropriate function call.
         */
        private LogicalPlan transformToEval(InferencePlan<?> plan, String inferenceId) {
            Expression inferenceIdLiteral = Literal.keyword(plan.inferenceId().source(), inferenceId);
            Source source = plan.source();
            LogicalPlan child = plan.child();

            if (plan instanceof Completion completion) {
                CompletionFunction completionFunction = new CompletionFunction(
                    source,
                    completion.prompt(),
                    inferenceIdLiteral,
                    completion.taskSettings(),
                    completion.timeout()
                );
                Alias alias = new Alias(source, completion.targetField().name(), completionFunction, completion.targetField().id());
                return new Eval(source, child, List.of(alias));
            }

            return plan;
        }

        private InferenceFunction<?> resolveInferenceFunction(InferenceFunction<?> inferenceFunction, AnalyzerContext context) {
            if (inferenceFunction.inferenceId().resolved()
                && inferenceFunction.inferenceId().foldable()
                && DataType.isString(inferenceFunction.inferenceId().dataType())) {

                String inferenceId = BytesRefs.toString(inferenceFunction.inferenceId().fold(FoldContext.small()));
                ResolvedInference resolvedInference = context.inferenceResolution().getResolvedInference(inferenceId);

                if (resolvedInference == null) {
                    String error = context.inferenceResolution().getError(inferenceId);
                    return inferenceFunction.withInferenceResolutionError(inferenceId, error);
                }

                if (resolvedInference.taskType() != inferenceFunction.taskType()) {
                    String error = "cannot use inference endpoint ["
                        + inferenceId
                        + "] with task type ["
                        + resolvedInference.taskType()
                        + "] within a "
                        + context.functionRegistry().snapshotRegistry().functionName(inferenceFunction.getClass())
                        + " function. Only inference endpoints with the task type ["
                        + inferenceFunction.taskType()
                        + "] are supported.";
                    return inferenceFunction.withInferenceResolutionError(inferenceId, error);
                }
            }

            return inferenceFunction;
        }
    }

    /**
     * Resolves the similarity used by runtime KNN from the inference endpoints that produced either vector,
     * following aliases that preserve the generated vector's values.
     * Indexed fields deliberately do not participate because their mapping remains the source of truth.
     */
    private static class InferKnnSimilarity extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            Map<NameId, String> attributeToInferenceId = new HashMap<>();

            plan.forEachDown(LogicalPlan.class, node -> {
                if (node instanceof DenseVector denseVector) {
                    String inferenceId = foldInferenceId(denseVector.inferenceId());
                    if (inferenceId != null) {
                        for (Attribute generatedAttribute : denseVector.generatedAttributes()) {
                            attributeToInferenceId.put(generatedAttribute.id(), inferenceId);
                        }
                    }
                }
            });

            // Visit producers before consumers so chains of EVAL assignments and RENAME projections retain their provenance.
            // Only direct aliases preserve it: expressions that modify vector values may require a different similarity.
            plan.forEachExpressionUp(Alias.class, alias -> {
                String inferenceId = expressionInferenceId(alias.child(), attributeToInferenceId);
                if (inferenceId != null) {
                    attributeToInferenceId.put(alias.id(), inferenceId);
                }
            });

            return plan.transformUp(
                LogicalPlan.class,
                node -> node.transformExpressionsOnly(Knn.class, knn -> inferSimilarityForRuntimeKnn(knn, attributeToInferenceId, context))
            );
        }

        private static Knn inferSimilarityForRuntimeKnn(Knn knn, Map<NameId, String> attributeToInferenceIdMap, AnalyzerContext context) {
            if (knn.isRuntimeSearch() == false) {
                return knn;
            }

            String fieldInferenceId = knn.field() instanceof Attribute attribute ? attributeToInferenceIdMap.get(attribute.id()) : null;
            SimilarityMeasure fieldSimilarity = fieldInferenceId != null ? resolveSimilarity(fieldInferenceId, context) : null;
            String queryInferenceId = expressionInferenceId(knn.query(), attributeToInferenceIdMap);
            SimilarityMeasure querySimilarity = queryInferenceId != null ? resolveSimilarity(queryInferenceId, context) : null;

            if (fieldSimilarity != null && querySimilarity != null && fieldSimilarity != querySimilarity) {
                String error = "KNN field inference endpoint ["
                    + fieldInferenceId
                    + "] uses similarity ["
                    + fieldSimilarity
                    + "] but query inference endpoint ["
                    + queryInferenceId
                    + "] uses similarity ["
                    + querySimilarity
                    + "]";
                return knn.replaceQuery(new UnresolvedAttribute(knn.query().source(), "query", error));
            }

            if (knn.options() instanceof MapExpression options && options.containsKey(Knn.SIMILARITY_FUNCTION_OPTION)) {
                return knn;
            }

            SimilarityMeasure inferred = fieldSimilarity != null ? fieldSimilarity : querySimilarity;
            if (inferred == null) {
                return knn;
            }

            List<Expression> entries = knn.options() == null ? new ArrayList<>() : new ArrayList<>(knn.options().children());
            entries.add(Literal.keyword(knn.source(), Knn.SIMILARITY_FUNCTION_OPTION));
            entries.add(Literal.keyword(knn.source(), inferred.toString()));
            return knn.replaceOptions(new MapExpression(knn.source(), entries));
        }

        @Nullable
        private static String expressionInferenceId(Expression expression, Map<NameId, String> attributeInferenceIds) {
            if (expression instanceof Attribute attribute) {
                return attributeInferenceIds.get(attribute.id());
            }
            if (expression instanceof InferenceFunction == false) {
                return null;
            }
            return foldInferenceId(((InferenceFunction<?>) expression).inferenceId());
        }

        @Nullable
        private static String foldInferenceId(Expression inferenceId) {
            if (inferenceId == null
                || inferenceId.resolved() == false
                || inferenceId.foldable() == false
                || DataType.isString(inferenceId.dataType()) == false) {
                return null;
            }
            return BytesRefs.toString(inferenceId.fold(FoldContext.small()));
        }

        private static SimilarityMeasure resolveSimilarity(String inferenceId, AnalyzerContext context) {
            ResolvedInference resolvedInference = context.inferenceResolution().getResolvedInference(inferenceId);
            return resolvedInference == null ? null : resolvedInference.similarity();
        }
    }

    /**
     * The {@code DESCRIBE} that {@code plan} ends with, followed only by commands that don't add rows, or {@code null}. Such a
     * plan returns at most one row per column of the input of the {@code DESCRIBE}.
     */
    @Nullable
    private static Describe boundingDescribe(LogicalPlan plan) {
        while (plan instanceof Project
            || plan instanceof Eval
            || plan instanceof Filter
            || plan instanceof OrderBy
            || plan instanceof RegexExtract
            || plan instanceof Limit) {
            plan = ((UnaryPlan) plan).child();
        }
        return plan instanceof Describe describe ? describe : null;
    }

    /**
     * The {@code LIMIT} that {@code plan} ends with, followed only by commands that don't add rows, or {@code null}. A SORT over
     * such a plan sees at most that many rows, so it is bounded even with no implicit limit.
     */
    @Nullable
    private static Limit boundingLimit(LogicalPlan plan) {
        while (plan instanceof Project
            || plan instanceof Eval
            || plan instanceof Filter
            || plan instanceof OrderBy
            || plan instanceof RegexExtract) {
            plan = ((UnaryPlan) plan).child();
        }
        return plan instanceof Limit limit ? limit : null;
    }

    private static class AddImplicitLimit extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan logicalPlan, AnalyzerContext context) {
            if (logicalPlan instanceof Into) {
                // INTO returns one stats row, so the default 1000 cap must not truncate the rows it writes.
                return logicalPlan;
            }
            Describe describe = boundingDescribe(logicalPlan);
            if (describe != null) {
                // DESCRIBE returns one row per column, so a lower limit would only drop columns. Once the table is known,
                // replaceDescribe sets the limit to its number of rows.
                var source = logicalPlan.source();
                return new Limit(source, new Literal(source, describe.child().output().size(), DataType.INTEGER), logicalPlan);
            }
            if (context.configuration().unlimitedResults()) {
                // A stream with store=none sends the pages to the client as they are produced and is bounded by its own max_rows and
                // max_bytes, so neither the default limit nor the max-size cap applies to it. With no implicit limit PushLimitToKnn has
                // nothing to push, so a knn with no k option and no LIMIT after it fails in Knn.postOptimizationVerification.
                // A SORT whose input is capped by a LIMIT gets a LIMIT of that value directly above it, so that it becomes a TopN
                // as it does on _query. It goes above the SORT and not at the root, as a command after the SORT may add rows.
                // Any other unbounded SORT is rejected by the Verifier, so that unresolved attributes are reported first.
                OrderBy sort;
                while ((sort = Into.unboundedSort(logicalPlan)) != null) {
                    Limit bound = boundingLimit(sort.child());
                    if (bound == null) {
                        break;
                    }
                    OrderBy target = sort;
                    logicalPlan = logicalPlan.transformUp(OrderBy.class, o -> o == target ? new Limit(o.source(), bound.limit(), o) : o);
                }
                return logicalPlan;
            }
            // A LIMIT or a time-series aggregation in the subquery of an IN or a JOIN shapes only that subquery's result, not what
            // the query returns.
            boolean hasLimit = IndependentSubqueryJoin.anyMatchInMainScope(logicalPlan, Limit.class::isInstance);
            // We check whether the query contains a TimeSeriesAggregate to determine if we should apply
            // the default limit for TS queries or for non-TS queries.
            // NOTE: PromqlCommand is translated to TimeSeriesAggregate during optimization.
            // TimeSeriesCollapse is included because const-folded PromQL plans (e.g. literals on empty indices)
            // replace PromqlCommand with a LocalRelation but retain the TimeSeriesCollapse wrapper.
            boolean isTsAggregate = IndependentSubqueryJoin.anyMatchInMainScope(
                logicalPlan,
                lp -> lp instanceof TimeSeriesAggregate || lp instanceof PromqlCommand || lp instanceof TimeSeriesCollapse
            );

            int limit;
            if (hasLimit == false) {
                limit = context.configuration().resultTruncationDefaultSize(isTsAggregate); // user provided no limit: cap to a
                // default
                // With a limit in the exemplars setting, the result of the metrics query is replaced by at most that many exemplars,
                // so the default limit doesn't apply to what the query returns.
                boolean exemplarsLimited = QuerySettings.EXEMPLARS.get(context.configuration().resolvedSettings()).limit() != null;
                if (isTsAggregate == false && exemplarsLimited == false) {
                    HeaderWarning.addWarning("No limit defined, adding default limit of [{}]", limit);
                }
            } else {
                limit = context.configuration().resultTruncationMaxSize(isTsAggregate); // user provided a limit: cap result
                // entries to the max
            }
            var source = logicalPlan.source();
            return new Limit(source, new Literal(source, limit, DataType.INTEGER), logicalPlan);
        }
    }

    /**
     * For TS queries without explicit SORT or STATS, inject an implicit SORT by @timestamp DESC
     * so that the most recent points are returned first, instead of physical index order.
     */
    private static class AddImplicitTimestampSort extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            if (plan instanceof Into) {
                // INTO writes the rows as produced, so the implicit @timestamp sort must not be injected under it.
                return plan;
            }
            if (plan instanceof Limit limit) {
                return injectTimestampSort(limit);
            }
            if (context.configuration().unlimitedResults()) {
                // AddImplicitLimit added no cap Limit to this unlimited query, so inject under the user's innermost LIMIT(s)
                // wherever they sit; with no LIMIT there is nothing to inject under and the plan is returned unchanged.
                return injectTimestampSort(plan);
            }
            throw new IllegalStateException(
                "Rule " + AddImplicitTimestampSort.class.getName() + " should run after " + AddImplicitLimit.class.getName()
            );
        }

        private LogicalPlan injectTimestampSort(LogicalPlan limit) {
            LogicalPlan child = limit instanceof Limit l ? l.child() : limit;

            boolean hasExplicitSortOrAggregate = child.collectFirstChildren(lp -> lp instanceof OrderBy || lp instanceof Aggregate)
                .isEmpty() == false;

            if (hasExplicitSortOrAggregate) {
                return limit;
            }

            boolean hasTimeSeries = child.collect(EsRelation.class, r -> r.indexMode().isTsdb()).isEmpty() == false;
            if (hasTimeSeries == false) {
                return limit;
            }

            // Inject the OrderBy below each (to handle FORK) innermost Limit.
            return limit.transformDown(Limit.class, l -> {
                if (l.child().collect(Limit.class).isEmpty()) {
                    var localChild = l.child();
                    var localTimestampAttr = localChild.collect(EsRelation.class, r -> r.indexMode().isTsdb())
                        .stream()
                        .findFirst()
                        .flatMap(r -> r.output().stream().filter(a -> MetadataAttribute.TIMESTAMP_FIELD.equals(a.name())).findFirst())
                        .flatMap(ts -> localChild.output().stream().filter(a -> a.id().equals(ts.id())).findFirst());

                    if (localTimestampAttr.isPresent()) {
                        var source = l.source();
                        Order order = new Order(source, localTimestampAttr.get(), Order.OrderDirection.DESC, Order.NullsPosition.LAST);
                        return l.replaceChild(new OrderBy(source, localChild, List.of(order)));
                    }
                }
                return l;
            });
        }
    }

    private BitSet gatherPreAnalysisMetrics(LogicalPlan plan, BitSet b) {
        // count only the explicit "limit" the user added, otherwise all queries will have a "limit" and telemetry won't reflect reality
        if (plan.collectFirstChildren(Limit.class::isInstance).isEmpty() == false) {
            b.set(LIMIT.ordinal());
        }

        // count only the Aggregate (STATS command) that is "standalone" not also the one that is part of an INLINE STATS command
        if (plan instanceof Aggregate) {
            b.set(STATS.ordinal());
        } else {
            plan.forEachDownMayReturnEarly((p, breakEarly) -> {
                if (p instanceof InlineStats) {
                    return;
                }
                for (var c : p.children()) {
                    if (c instanceof Aggregate) {
                        b.set(STATS.ordinal());
                        breakEarly.set(true);
                        return;
                    }
                }
            });
        }
        plan.forEachDown(p -> FeatureMetric.set(p, b));
        return b;
    }

    /**
     * The {@code IN} with its string literals cast to the type of its value, as the implicit casting of the analysis does it, for the
     * rules that need to know what an {@code IN} is once the analysis has cast it. A literal that can't be cast is an
     * {@link UnresolvedAttribute} with the reason. The {@code IN} is returned as it is when there is nothing to cast.
     */
    public static Expression castInValues(In in, Configuration configuration) {
        return ImplicitCasting.processIn(in, configuration);
    }

    /**
     * Cast string literals in ScalarFunction, EsqlArithmeticOperation, BinaryComparison, In and GroupingFunction to desired data types.
     * For example, the string literals in the following expressions will be cast implicitly to the field data type on the left hand side.
     * <ul>
     * <li>date > "2024-08-21"</li>
     * <li>date in ("2024-08-21", "2024-08-22", "2024-08-23")</li>
     * <li>date = "2024-08-21" + 3 days</li>
     * <li>ip == "127.0.0.1"</li>
     * <li>version != "1.0"</li>
     * <li>bucket(dateField, "1 month")</li>
     * <li>date_trunc("1 minute", dateField)</li>
     * </ul>
     * If the inputs to Coalesce are mixed numeric types, cast the rest of the numeric field or value to the first numeric data type if
     * applicable, the same applies to Case, Greatest, Least. For example, implicit casting converts:
     * <ul>
     * <li>Coalesce(Long, Int) to Coalesce(Long, Long)</li>
     * <li>Coalesce(null, Long, Int) to Coalesce(null, Long, Long)</li>
     * <li>Coalesce(Double, Long, Int) to Coalesce(Double, Double, Double)</li>
     * <li>Coalesce(null, Double, Long, Int) to Coalesce(null, Double, Double, Double)</li>
     * </ul>
     * Coalesce(Int, Long) will NOT be converted to Coalesce(Long, Long) or Coalesce(Int, Int).
     */
    private static class ImplicitCasting extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            // do implicit casting for named parameters
            return plan.transformExpressionsUp(
                org.elasticsearch.xpack.esql.core.expression.function.Function.class,
                e -> ImplicitCasting.cast(e, context.functionRegistry().snapshotRegistry(), context.configuration())
            );
        }

        private static Expression cast(
            org.elasticsearch.xpack.esql.core.expression.function.Function f,
            EsqlFunctionRegistry registry,
            Configuration configuration
        ) {
            if (f instanceof In in) {
                return processIn(in, configuration);
            }
            if (f instanceof VectorFunction) {
                return processVectorFunction(f, registry, configuration);
            }
            if (f instanceof EsqlScalarFunction || f instanceof GroupingFunction) { // exclude AggregateFunction until it is needed
                return processScalarOrGroupingFunction(f, registry, configuration);
            }
            if (f instanceof EsqlArithmeticOperation || f instanceof BinaryComparison) {
                return processBinaryOperator((BinaryOperator) f, configuration);
            }
            return f;
        }

        private static Expression processScalarOrGroupingFunction(
            org.elasticsearch.xpack.esql.core.expression.function.Function f,
            EsqlFunctionRegistry registry,
            Configuration configuration
        ) {
            List<Expression> args = f.arguments();
            List<DataType> targetDataTypes = registry.getDataTypeForStringLiteralConversion(f.getClass());
            if (targetDataTypes == null || targetDataTypes.isEmpty()) {
                return f;
            }
            List<Expression> newChildren = new ArrayList<>(args.size());
            boolean childrenChanged = false;
            DataType targetDataType = NULL;
            Expression arg;
            DataType targetNumericType = null;
            boolean castNumericArgs = true;
            for (int i = 0; i < args.size(); i++) {
                arg = args.get(i);
                if (arg.resolved()) {
                    var dataType = arg.dataType();
                    if (dataType == KEYWORD) {
                        if (arg.foldable() && ((arg instanceof EsqlScalarFunction) == false)) {
                            if (i < targetDataTypes.size()) {
                                targetDataType = targetDataTypes.get(i);
                            } // else the last type applies to all elements in a possible list (variadic)
                            if (targetDataType != NULL && targetDataType != UNSUPPORTED) {
                                Expression e = castStringLiteral(arg, targetDataType, configuration);
                                if (e != arg) {
                                    childrenChanged = true;
                                    newChildren.add(e);
                                    continue;
                                }
                            }
                        }
                    } else if (dataType.isNumeric() && canCastMixedNumericTypes(f) && castNumericArgs) {
                        if (targetNumericType == null) {
                            targetNumericType = dataType;  // target data type is the first numeric data type
                        } else if (dataType != targetNumericType) {
                            castNumericArgs = canCastNumeric(dataType, targetNumericType);
                        }
                    }
                }
                newChildren.add(args.get(i));
            }
            Expression resultF = childrenChanged ? f.replaceChildren(newChildren) : f;
            return targetNumericType != null && castNumericArgs
                ? castMixedNumericTypes((EsqlScalarFunction) resultF, targetNumericType)
                : resultF;
        }

        private static Expression processBinaryOperator(BinaryOperator<?, ?, ?, ?> o, Configuration configuration) {
            Expression left = o.left();
            Expression right = o.right();
            if (left.resolved() == false || right.resolved() == false) {
                return o;
            }
            List<Expression> newChildren = new ArrayList<>(2);
            boolean childrenChanged = false;
            DataType targetDataType = NULL;
            Expression from = Literal.NULL;

            if (left.dataType() == KEYWORD && left.foldable() && (left instanceof EsqlScalarFunction == false)) {
                if (supportsStringImplicitCasting(right.dataType())) {
                    targetDataType = right.dataType();
                    from = left;
                } else if (supportsImplicitTemporalCasting(right, o)) {
                    targetDataType = DATETIME;
                    from = left;
                }
            }
            if (right.dataType() == KEYWORD && right.foldable() && (right instanceof EsqlScalarFunction == false)) {
                if (supportsStringImplicitCasting(left.dataType())) {
                    targetDataType = left.dataType();
                    from = right;
                } else if (supportsImplicitTemporalCasting(left, o)) {
                    targetDataType = DATETIME;
                    from = right;
                }
            }
            if (from != Literal.NULL) {
                Expression e = castStringLiteral(from, targetDataType, configuration);
                newChildren.add(from == left ? e : left);
                newChildren.add(from == right ? e : right);
                childrenChanged = true;
            }
            return childrenChanged ? o.replaceChildren(newChildren) : o;
        }

        private static Expression processIn(In in, Configuration configuration) {
            Expression left = in.value();
            List<Expression> right = in.list();

            if (left.resolved() == false || supportsStringImplicitCasting(left.dataType()) == false) {
                return in;
            }

            DataType targetDataType = left.dataType();
            List<Expression> newChildren = new ArrayList<>(right.size() + 1);
            boolean childrenChanged = false;

            for (Expression value : right) {
                if (value.resolved() && value.dataType() == KEYWORD && value.foldable()) {
                    Expression e = castStringLiteral(value, targetDataType, configuration);
                    newChildren.add(e);
                    childrenChanged = true;
                } else {
                    newChildren.add(value);
                }
            }
            newChildren.add(left);
            return childrenChanged ? in.replaceChildren(newChildren) : in;
        }

        private static boolean canCastMixedNumericTypes(org.elasticsearch.xpack.esql.core.expression.function.Function f) {
            return f instanceof Coalesce || f instanceof Case || f instanceof Greatest || f instanceof Least;
        }

        private static boolean canCastNumeric(DataType from, DataType to) {
            DataType commonType = EsqlDataTypeConverter.commonType(from, to);
            return commonType == to;
        }

        private static Expression castMixedNumericTypes(EsqlScalarFunction f, DataType targetNumericType) {
            List<Expression> newChildren = new ArrayList<>(f.children().size());
            boolean childrenChanged = false;
            DataType childDataType;

            for (Expression e : f.children()) {
                if (e.resolved()) {
                    childDataType = e.dataType();
                    if (childDataType.isNumeric() == false
                        || childDataType == targetNumericType
                        || canCastNumeric(childDataType, targetNumericType) == false) {
                        newChildren.add(e);
                        continue;
                    }
                    childrenChanged = true;
                    // add a casting function
                    switch (targetNumericType) {
                        case INTEGER -> newChildren.add(new ToInteger(e.source(), e));
                        case LONG -> newChildren.add(new ToLong(e.source(), e));
                        case DOUBLE -> newChildren.add(new ToDouble(e.source(), e));
                        case UNSIGNED_LONG -> newChildren.add(new ToUnsignedLong(e.source(), e));
                        default -> throw new EsqlIllegalArgumentException("unexpected data type: " + targetNumericType);
                    }
                } else {
                    newChildren.add(e);
                }
            }
            return childrenChanged ? f.replaceChildren(newChildren) : f;
        }

        private static boolean supportsImplicitTemporalCasting(Expression e, BinaryOperator<?, ?, ?, ?> o) {
            return isTemporalAmount(e.dataType()) && (o instanceof DateTimeArithmeticOperation);
        }

        private static boolean supportsStringImplicitCasting(DataType type) {
            return EsqlDataTypeConverter.isStringImplicitlyCastableTo(type);
        }

        private static UnresolvedAttribute unresolvedAttribute(Expression value, String type, Exception e) {
            String name = BytesRefs.toString(value.fold(FoldContext.small()) /* TODO remove me */);
            String message = LoggerMessageFormat.format(
                null,
                "Cannot convert string [{}] to [{}], error [{}]",
                name,
                type,
                (e instanceof ParsingException pe) ? pe.getErrorMessage() : e.getMessage()
            );
            return new UnresolvedAttribute(value.source(), name, message);
        }

        private static Expression castStringLiteralToTemporalAmount(Expression from) {
            try {
                TemporalAmount result = maybeParseTemporalAmount(
                    BytesRefs.toString(from.fold(FoldContext.small() /* TODO remove me */)).strip()
                );
                if (result == null) {
                    return from;
                }
                DataType target = result instanceof Duration ? TIME_DURATION : DATE_PERIOD;
                return new Literal(from.source(), result, target);
            } catch (Exception e) {
                return unresolvedAttribute(from, DATE_PERIOD + " or " + TIME_DURATION, e);
            }
        }

        private static Expression castStringLiteral(Expression from, DataType target, Configuration configuration) {
            assert from.foldable();
            try {
                return isTemporalAmount(target)
                    ? castStringLiteralToTemporalAmount(from)
                    : new Literal(
                        from.source(),
                        EsqlDataTypeConverter.convert(from.fold(FoldContext.small() /* TODO remove me */), target, configuration),
                        target
                    );
            } catch (Exception e) {
                return unresolvedAttribute(from, target.toString(), e);
            }
        }

        @SuppressWarnings("unchecked")
        private static Expression processVectorFunction(
            org.elasticsearch.xpack.esql.core.expression.function.Function vectorFunction,
            EsqlFunctionRegistry registry,
            Configuration configuration
        ) {
            // Perform implicit casting for dense_vector from numeric and keyword values
            List<Expression> args = vectorFunction.arguments();
            List<DataType> targetDataTypes = registry.getDataTypeForStringLiteralConversion(vectorFunction.getClass());
            List<Expression> newArgs = new ArrayList<>();
            for (int i = 0; i < args.size(); i++) {
                Expression arg = args.get(i);
                if (targetDataTypes.get(i) == DENSE_VECTOR && arg.resolved()) {
                    var dataType = arg.dataType();
                    if (dataType == KEYWORD) {
                        if (arg.foldable()) {
                            Expression exp = castStringLiteral(arg, DENSE_VECTOR, configuration);
                            if (exp != arg) {
                                newArgs.add(exp);
                                continue;
                            }
                        }
                    } else if (dataType.isNumeric()) {
                        // Only the types it accepts: it's null for any other, which would hide the error of the vector function
                        var cast = new ToDenseVector(vectorFunction.source(), arg);
                        if (cast.supportedTypes().contains(dataType)) {
                            newArgs.add(cast);
                            continue;
                        }
                    }
                }
                newArgs.add(arg);
            }

            return vectorFunction.replaceChildren(newArgs);
        }
    }

    /**
     * The EsqlIndexResolver will create TypeConflictedField instances for fields that are ambiguous (i.e. have multiple mappings).
     * During {@link ResolveRefs} we do not convert these to UnresolvedAttribute instances, as we want to first determine if they can
     * instead be handled by conversion functions within the query. This rule looks for matching conversion functions and converts
     * those fields into UnionTypeEsField, which encapsulates the knowledge of how to convert these into a single type.
     * This knowledge will be used later in generating the FieldExtractExec with built-in type conversion.
     * Any fields which could not be resolved by conversion functions will be converted to UnresolvedAttribute instances in a later rule
     * (See {@link UnionTypesCleanup} below).
     */
    private static class ResolveUnionTypes extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

        record TypeResolutionKey(String fieldName, DataType fieldType) {}

        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            // A convert inside a view must see that view's unmapped_fields. The caller's mode decides the same convert
            // outside the view. Keyed by the identity of the input plan's nodes. A node rebuilt because a child changed is a new
            // instance, so the walk looks up the node it was rebuilt from.
            Map<LogicalPlan, AnalyzerContext> contextByPlan = new IdentityHashMap<>();
            assignScopedContext(plan, context, contextByPlan);
            return resolveScope(plan, contextByPlan);
        }

        /**
         * Resolves one query scope bottom-up. The state is shared by the whole scope, so the right side of an
         * {@link IndependentSubqueryJoin} is resolved as a scope of its own: its relations and aggregations say nothing about the
         * fields the main query can convert.
         */
        private static LogicalPlan resolveScope(LogicalPlan plan, Map<LogicalPlan, AnalyzerContext> contextByPlan) {
            UnionTypeResolutionState state = new UnionTypeResolutionState();
            return plan.transformUpSkipBranchWithOriginal(IndependentSubqueryJoin::isSubqueryBranch, (original, p) -> {
                AnalyzerContext planContext = contextByPlan.get(original);
                assert planContext != null : "no analyzer context for [" + original.nodeName() + "]";
                if (p instanceof IndependentSubqueryJoin join) {
                    // The right side is skipped by the walk, so it is still the input plan's node.
                    LogicalPlan right = resolveScope(join.right(), contextByPlan);
                    if (right.equals(join.right()) == false) {
                        p = p.replaceChildren(List.of(join.left(), right));
                    }
                }
                if (p.childrenResolved() == false) {
                    return p;
                }
                return doRule(p, state, planContext);
            });
        }

        private static void assignScopedContext(
            LogicalPlan plan,
            AnalyzerContext context,
            Map<LogicalPlan, AnalyzerContext> contextByPlan
        ) {
            contextByPlan.put(plan, context);
            List<LogicalPlan> children = plan.children();
            for (int i = 0; i < children.size(); i++) {
                AnalyzerContext childContext = context;
                if (plan instanceof BranchPlan branchPlan && branchPlan.isViewBranch(i)) {
                    String viewName = branchPlan.branchIdentity(i).settingsViewName();
                    childContext = context.withUnmappedResolution(
                        ViewQuerySettings.forView(viewName, context.viewSettings()).unmappedFields()
                    );
                }
                assignScopedContext(children.get(i), childContext, contextByPlan);
            }
        }

        private static class UnionTypeResolutionState {
            private final List<Attribute.IdIgnoringWrapper> unionFieldAttributes = new ArrayList<>();
            private boolean isAfterAggregate = false;
            /** The children a {@code NESTED_EXPAND} reads, by id, with the relative path each is read from. */
            private final Map<NameId, String> expandedChildren = new HashMap<>();
            /** The generated attributes that convert an expanded child, by id, with the child they convert. */
            private final Map<NameId, FieldAttribute> convertedChildren = new HashMap<>();
            /** The generated attributes that convert a child {@code NESTED_ANY} reads. They live in its predicate, not the relation. */
            private final Set<NameId> nestedPredicateConversions = new HashSet<>();
        }

        private static LogicalPlan doRule(LogicalPlan plan, UnionTypeResolutionState state, AnalyzerContext context) {
            // Collect field attributes from previous runs
            if (plan instanceof EsRelation rel) {
                state.unionFieldAttributes.clear();
                // A new source relation may belong to a sibling FORK/UnionAll branch; Aggregate context is branch-local.
                state.isAfterAggregate = false;
                for (Attribute attr : rel.output()) {
                    if (attr instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField && fa.synthetic()) {
                        state.unionFieldAttributes.add(fa.ignoreId());
                    }
                }
            }

            if (plan instanceof NestedExpand expand && expand.bound()) {
                for (int i = 0; i < expand.expanded().size(); i++) {
                    state.expandedChildren.put(expand.expanded().get(i).id(), expand.paths().get(i));
                }
            }

            if (state.isAfterAggregate) {
                return plan;
            }

            int alreadyAddedUnionFieldAttributes = state.unionFieldAttributes.size();
            // See if the eval function has an unresolved UnionTypeEsField field
            // Replace the entire convert function with a new FieldAttribute (containing type conversion knowledge)
            LogicalPlan beforeConverts = plan;
            Set<NameId> nestedFieldReads = BindNestedAny.nestedFieldReads(plan);
            plan = plan.transformExpressionsOnly(e -> {
                if (e instanceof ConvertFunction convert) {
                    int before = state.unionFieldAttributes.size();
                    Expression resolved = resolveConvertFunction(convert, state.unionFieldAttributes, context);
                    if (convertedField(convert) instanceof FieldAttribute child) {
                        for (int i = before; i < state.unionFieldAttributes.size(); i++) {
                            if (state.expandedChildren.containsKey(child.id())) {
                                state.convertedChildren.put(state.unionFieldAttributes.get(i).inner().id(), child);
                            } else if (nestedFieldReads.contains(child.id())) {
                                state.nestedPredicateConversions.add(state.unionFieldAttributes.get(i).inner().id());
                            }
                        }
                    }
                    return resolved;
                }
                return e;
            });

            boolean generatedUnionFields = state.unionFieldAttributes.size() > alreadyAddedUnionFieldAttributes;
            if (generatedUnionFields == false
                && plan.equals(beforeConverts) == false
                && referencesMissingFromInputs(plan, state.nestedPredicateConversions)) {
                // The cast reused a field an earlier cast created, so no field was generated to carry through the projects between
                // the two. Bind it for this node within the scope. Only projects below this node are touched, so the scope's final
                // projection is not widened.
                List<LogicalPlan> children = plan.children()
                    .stream()
                    .map(c -> carryOverSyntheticAttributesThroughProjects(c, context.unmappedResolution().loadsAllUnmappedFields()))
                    .toList();
                if (children.equals(plan.children()) == false) {
                    plan = plan.replaceChildren(children);
                }
            }
            if (generatedUnionFields == false && plan instanceof Aggregate == false) {
                return plan;
            }

            if (generatedUnionFields) {
                List<FieldAttribute> generated = state.unionFieldAttributes.stream().map(attr -> (FieldAttribute) attr.inner()).toList();
                // An expanded child is not a field of the relation: its conversion is part of the expansion that reads it.
                if (state.convertedChildren.isEmpty() == false) {
                    plan = addGeneratedFieldsToNestedExpands(plan, generated, state);
                    Set<NameId> convertedChildren = state.convertedChildren.keySet();
                    plan = carryOverSyntheticAttributesThroughProjects(
                        plan,
                        attr -> convertedChildren.contains(attr.id()),
                        context.unmappedResolution().loadsAllUnmappedFields()
                    );
                }
                plan = addGeneratedFieldsToEsRelations(
                    plan,
                    generated.stream()
                        .filter(fa -> state.convertedChildren.containsKey(fa.id()) == false)
                        .filter(fa -> state.nestedPredicateConversions.contains(fa.id()) == false)
                        .toList(),
                    context.unmappedResolution().loadsAllUnmappedFields()
                );
            }

            if (plan instanceof Aggregate) {
                // Parent plans see aggregate output, not source fields, even when a grouping key preserves the same name and id.
                state.unionFieldAttributes.clear();
                state.isAfterAggregate = true;
            }
            return plan;
        }

        /** The field a convert reads, looking through the converts it is nested in, as in {@code foo::long::double}. */
        private static Expression convertedField(ConvertFunction convert) {
            Expression field = convert.field();
            while (field instanceof ConvertFunction inner) {
                field = inner.field();
            }
            return field;
        }

        /**
         * Adds the generated attributes that convert a child of a {@code NESTED_EXPAND} to that expansion, which reads the child
         * from each shard's mapping and converts it there.
         */
        private static LogicalPlan addGeneratedFieldsToNestedExpands(
            LogicalPlan plan,
            List<FieldAttribute> unionFieldAttributes,
            UnionTypeResolutionState state
        ) {
            return plan.transformDown(NestedExpand.class, expand -> {
                if (expand.bound() == false) {
                    return expand;
                }
                List<Attribute> expanded = new ArrayList<>(expand.expanded());
                List<String> paths = new ArrayList<>(expand.paths());
                for (FieldAttribute generated : unionFieldAttributes) {
                    FieldAttribute child = state.convertedChildren.get(generated.id());
                    int index = -1;
                    for (int i = 0; child != null && i < expand.expanded().size(); i++) {
                        if (expand.expanded().get(i).id().equals(child.id())) {
                            index = i;
                            break;
                        }
                    }
                    if (index >= 0 && expanded.contains(generated) == false) {
                        expanded.add(generated);
                        paths.add(expand.paths().get(index));
                    }
                }
                return expanded.size() == expand.expanded().size() ? expand : expand.with(expanded, paths);
            });
        }

        /**
         * Whether {@code plan} references a synthetic attribute that its children do not output, which is what a reused conversion
         * leaves behind when a projection between the two casts dropped it. Checked first so that a chain of casts over the same field
         * does not walk the subtree below every cast.
         */
        private static boolean referencesMissingFromInputs(LogicalPlan plan, Set<NameId> nestedPredicateConversions) {
            AttributeSet inputs = plan.inputSet();
            for (Attribute reference : plan.references()) {
                if (reference.synthetic()
                    && inputs.contains(reference) == false
                    && nestedPredicateConversions.contains(reference.id()) == false) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Add generated fields to EsRelation, so these new attributes will appear in the OutputExec of the Fragment
         * and thereby get used in FieldExtractExec
         */
        private static LogicalPlan addGeneratedFieldsToEsRelations(LogicalPlan plan, List<FieldAttribute> unionFieldAttributes) {
            return addGeneratedFieldsToEsRelations(plan, unionFieldAttributes, false);
        }

        private static LogicalPlan addGeneratedFieldsToEsRelations(
            LogicalPlan plan,
            List<FieldAttribute> unionFieldAttributes,
            boolean preserveResolvingProject
        ) {
            // The right side of an IndependentSubqueryJoin is a separate query: the fields converted here are not its to load.
            var res = plan.transformUpSkipBranch(IndependentSubqueryJoin::isSubqueryBranch, node -> {
                if (node instanceof EsRelation esr) {
                    List<Attribute> missing = new ArrayList<>();
                    for (FieldAttribute fa : unionFieldAttributes) {
                        // Using outputSet().contains looks by NameId, resp. uses semanticEquals.
                        if (esr.outputSet().contains(fa) == false) {
                            missing.add(fa);
                        }
                    }

                    if (missing.isEmpty() == false) {
                        return esr.withAttributes(CollectionUtils.combine(esr.output(), missing));
                    }
                }
                return node;
            });
            if (res.equals(plan) == false) {
                res = carryOverSyntheticAttributesThroughProjects(res, preserveResolvingProject);
            }
            return res;
        }

        /**
         * This method decides how to handle a convert function (e.g., {@code TO_INTEGER(foo)}, {@code foo::double}) when applied to a field
         * that has different types across indices. It doesn't discover or collect type information; that's already done during index
         * resolution.
         *
         * <p>There are three cases to handle.
         * <ol>
         *   <li>If the field has unresolved type conflicts ({@link TypeConflictedField}), we try to build a {@link UnionTypeEsField} with
         *   per-type conversions. The conversions run while loading the field, so besides the field they can only have constant
         *   arguments, like the base of {@code TO_LONG(x, 16)}; otherwise, or if an argument is invalid for one of the types, we return an
         *   {@link UnresolvedAttribute} with the reason.</li>
         *   <li>If the field was already implicitly cast to a union type ({@link UnionTypeEsField}), rewrap with the explicit cast, or
         *   return an {@link UnresolvedAttribute} if the cast cannot consume one of the field's original mapped types.</li>
         *   <li>If the convert's input is itself a convert, e.g.: {@code foo::long::double}, recurse and resolve the inner one first.</li>
         * </ol>
         *
         * @return The resolved expression
         */
        private static Expression resolveConvertFunction(
            ConvertFunction convert,
            List<Attribute.IdIgnoringWrapper> unionFieldAttributes,
            AnalyzerContext context
        ) {
            Expression convertExpression = (Expression) convert;
            if (convert.field() instanceof FieldAttribute fa && fa.field() instanceof TypeConflictedField tcf) {
                if (convert instanceof ToText toText && toText.valuesAnalyzer() != null) {
                    // For to_text on a type-conflicted field, the analyzer option is rejected here in the same way the
                    // post-analysis verifier rejects it on a single-typed field.
                    return new UnresolvedAttribute(fa.source(), fa.name(), ToText.analyzerOnMappedFieldMessage(fa.name()));
                }
                if (convertExpression.childrenResolved() == false) {
                    // An argument that doesn't resolve, like an unknown column in the base of TO_LONG, is reported by itself, instead of
                    // by the conversion of the field.
                    return convertExpression;
                }
                // The field has an unresolved type conflict (TypeConflictedField), so we attempt to create UnionTypeEsField with
                // index-specific conversions
                Map<TypeResolutionKey, Expression> typeResolutions = new HashMap<>();
                Set<DataType> supportedTypes = convert.supportedTypes();
                if (convert instanceof FoldablesConvertFunction fcf) {
                    // FoldablesConvertFunction does not accept fields as inputs, they only accept constants
                    String unresolvedMessage = "argument of ["
                        + fcf.sourceText()
                        + "] must be a constant, received ["
                        + Expressions.name(fa)
                        + "]";
                    Expression ua = new UnresolvedAttribute(fa.source(), fa.name(), unresolvedMessage);
                    return fcf.replaceChildren(Collections.singletonList(ua));
                }
                // TO_GAUGE is a no-op when every branch is already a non-counter type (including aggregate_metric_double).
                // Strip it so union resolution can defer to implicit aggregate_metric_double casting in aggregations.
                if (convert instanceof ToGauge && ToGauge.isNoOpOnAllUnionTypes(tcf)) {
                    return fa;
                }
                // A type the conversion doesn't accept still gets its conversion, which is null for it, when every node can take part in
                // a lenient conversion and every type of the field can be sent to them.
                boolean lenient = isLenient(convert, tcf.types(), context);
                tcf.types().forEach(type -> {
                    if (lenient || supportedTypes.contains(type.widenSmallNumeric())) {
                        typeResolutions(convert, type, fa, tcf, typeResolutions);
                    }
                });

                // If all mapped types were resolved, create a new FieldAttribute with the resolved UnionTypeEsField
                if (typeResolutions.size() == tcf.getTypesToIndices().size()) {
                    for (Map.Entry<TypeResolutionKey, Expression> typeResolution : typeResolutions.entrySet()) {
                        Expression conversion = typeResolution.getValue();
                        // The conversion of a type it doesn't accept, which a lenient conversion keeps, is null and not evaluated, but
                        // its other arguments must be valid
                        String unusable = supportedTypes.contains(typeResolution.getKey().fieldType().widenSmallNumeric())
                            ? unusableAsFieldConversion(conversion, convertExpression)
                            : conversion.children().size() > 1 ? invalidArgumentsWithoutInput(conversion)
                            : null;
                        if (unusable != null) {
                            return new UnresolvedAttribute(fa.source(), fa.name(), unusable);
                        }
                    }
                    boolean loadUnmappedFields = context.unmappedResolution().loadsUnmappedFields();
                    // A lenient conversion that can't convert a keyword is null where the field is unmapped, like for any other type
                    if (lenient == false && skipMultiTypeForPotentiallyUnmappedKeyword(loadUnmappedFields, tcf, supportedTypes)) {
                        return convertExpression;
                    }
                    if (lenient) {
                        warnUnconvertedTypes(convert, fa, tcf, supportedTypes, context);
                    }

                    Expression potentiallyUnmappedConversion = tcf.isPotentiallyUnmapped()
                        ? ResolveUnionTypes.typeSpecificConvert(convert, fa.source(), KEYWORD, tcf)
                        : null;
                    EsField resolvedField = resolvedUnionTypeFields(fa, tcf, typeResolutions, potentiallyUnmappedConversion, context);
                    return createIfDoesNotAlreadyExist(fa, resolvedField, unionFieldAttributes);
                }
            } else if (convert.field() instanceof FieldAttribute fa
                && fa.synthetic() == false // UnionTypeEsField in EsRelation created by DateMillisToNanosInEsRelation or
                                           // ResolveTwoLeggedPunksInEsRelation has synthetic = false
                && fa.field() instanceof UnionTypeEsField unionTypeEsField) {
                    // This is an explicit casting of a union typed field that has been converted to UnionTypeEsField in EsRelation by
                    // DateMillisToNanosInEsRelation or ResolveTwoLeggedPunksInEsRelation, it is not necessary to cast it again to the same
                    // type, replace the implicit casting
                    // with explicit casting. However, it is useful to differentiate implicit and explicit casting in some cases, for
                    // example, an expression like multiTypeEsField(synthetic=false, date_nanos)::date_nanos::datetime is rewritten to
                    // multiTypeEsField(synthetic=true, date_nanos)::datetime, the implicit casting is overwritten by explicit casting and
                    // the multiTypeEsField is not casted to datetime directly.
                    if (convert.isNoop()
                        && (unionTypeEsField.getUnmappedConversionExpression() == null || convert.supportedTypes().contains(KEYWORD))) {
                        return createIfDoesNotAlreadyExist(fa, fa.field(), unionFieldAttributes);
                    }

                    Set<DataType> supportedTypes = convert.supportedTypes();
                    // A lenient conversion takes the types it doesn't accept: its conversion of them is null.
                    boolean lenient = isLenient(convert, mappedTypes(unionTypeEsField), context);
                    if (lenient == false && areMappedTypesSupported(unionTypeEsField, supportedTypes) == false) {
                        return new UnresolvedAttribute(
                            fa.source(),
                            fa.name(),
                            unsupportedExplicitCastMessage(unionTypeEsField, supportedTypes, fa.name(), convertExpression.sourceText())
                        );
                    }
                    if (lenient) {
                        // The analyzer isn't allowed on an index-mapped field, and the post-analysis verifier can't see a cast that is
                        // folded into the field, as this one is
                        if (convert instanceof ToText toText && toText.valuesAnalyzer() != null) {
                            return new UnresolvedAttribute(fa.source(), fa.name(), ToText.analyzerOnMappedFieldMessage(fa.name()));
                        }
                        // The other arguments, like the options of TO_IP, are still checked: the conversion of a type it doesn't accept
                        // is null, and substituting its surrogate below would drop them
                        String invalidArguments = convertExpression.children().size() > 1
                            ? invalidArgumentsWithoutInput(convertExpression)
                            : null;
                        if (invalidArguments != null) {
                            return new UnresolvedAttribute(fa.source(), fa.name(), invalidArguments);
                        }
                        warnUnconvertedMappedTypes(convert, fa, unionTypeEsField, supportedTypes, context);
                    }

                    Expression unmappedExpr = unionTypeEsField.getUnmappedConversionExpression();
                    // Resolve surrogates immediately, since expressions stored in UnionTypeEsField are serialized
                    // to data nodes, and SurrogateExpressions cannot be serialized.
                    Expression resolvedConvertExpression = SubstituteSurrogateExpressions.rule(convertExpression);
                    UnionTypeEsField rewrapped = unionTypeEsField.rewrapWithCast(resolvedConvertExpression);

                    if (unmappedExpr instanceof AbstractConvertFunction existingConvert) {
                        if (supportedTypes.contains(KEYWORD)) {
                            Expression keywordField = existingConvert.field();
                            Expression rewrappedUnmapped = resolvedConvertExpression.replaceChildren(singletonList(keywordField));
                            rewrapped = rewrapped.withPotentiallyUnmappedExpression(rewrappedUnmapped);
                        } else {
                            // At the moment this path is exercised by TO_DEGREES/TO_RADIANS for single-type PUNKs under LOAD.
                            // Function cannot consume keyword, so keep mapped branches and nullify unmapped ones. See #150378.
                            rewrapped = rewrapped.withPotentiallyUnmappedExpression(null);
                            boolean mappedTypeIsNull = mappedTypes(unionTypeEsField).stream()
                                .anyMatch(type -> supportedTypes.contains(type.widenSmallNumeric()) == false);
                            if (lenient && mappedTypeIsNull) {
                                // The cast already warns that a mapped type is null, as it does not accept it. Like it, the keyword
                                // where the field is unmapped is null: say so too. (When the mapped types are accepted, the unmapped
                                // ones are null without a warning, as they always were.)
                                warnUnconvertedUnmappedValues(convert, fa, context);
                            }
                        }
                    } else if (unmappedExpr != null) {
                        throw new IllegalStateException("Unexpected potentially unmapped expression for [" + fa.fieldName() + "]");
                    }

                    return createIfDoesNotAlreadyExist(fa, rewrapped, unionFieldAttributes);
                } else if (convert.field() instanceof AbstractConvertFunction subConvert) {
                    // Only the input is replaced, so the other arguments, like the options of TO_IP, are kept and validated later.
                    List<Expression> children = new ArrayList<>(convertExpression.children());
                    children.set(0, resolveConvertFunction(subConvert, unionFieldAttributes, context));
                    return convertExpression.replaceChildren(children);
                }
            return convertExpression;
        }

        /**
         * Why the conversion of one type of a union can't be used to load the field, or {@code null} if it can. The conversion is
         * evaluated by {@code ValuesSourceReaderOperator}, where the only attribute it can read is the field being loaded, so its other
         * arguments have to be constants.
         */
        private static @Nullable String unusableAsFieldConversion(Expression conversion, Expression original) {
            if (conversion.children().size() == 1) {
                // Only the field. Not looking at it further also avoids caching the references of every conversion of the union, which
                // are retained by the field in the plan and add up for fields with many types.
                return null;
            }
            if (conversion.typeResolved().unresolved()) {
                // An argument that is invalid for this type, like a non-numeric base. Surrogates are not substituted in this case.
                return conversion.typeResolved().message();
            }
            for (int i = 1; i < conversion.children().size(); i++) {
                if (conversion.children().get(i).foldable() == false) {
                    return "["
                        + original.sourceText()
                        + "] can't convert a field with multiple types if its other arguments are not constants, "
                        + "as the conversion happens when loading the field";
                }
            }
            return null;
        }

        /**
         * Whether the conversion of a field mapped to several types has a conversion for every type, including the ones it doesn't
         * accept, which are {@code null}. That needs every node of the query to support lenient conversions, a function that is lenient
         * on the type of its input, and types that every node can read.
         */
        private static boolean isLenient(ConvertFunction convert, Collection<DataType> types, AnalyzerContext context) {
            if (context.minimumVersion().supports(ConvertFunction.LENIENT_CAST) == false || convert.lenientOnInputType() == false) {
                return false;
            }
            boolean isSnapshot = Build.current().isSnapshot();
            return types.stream()
                .allMatch(
                    // An unsupported type is any type some node can't read, or ES|QL doesn't have: its leg is null, without reading it.
                    type -> type == DataType.UNSUPPORTED
                        // Small numerics are widened when loaded: it's the widened type that a query can return.
                        || (DataType.isRepresentableInOutput(type.widenSmallNumeric())
                            && type.supportedVersion().supportedOn(context.minimumVersion(), isSnapshot))
                );
        }

        /**
         * Warns, for each type of the field that the conversion doesn't accept, that the field is {@code null} in the indices that
         * map it. Like every warning of the analysis, it's only sent if the query is valid.
         */
        private static void warnUnconvertedTypes(
            ConvertFunction convert,
            FieldAttribute fa,
            TypeConflictedField tcf,
            Set<DataType> supportedTypes,
            AnalyzerContext context
        ) {
            // The types that ES|QL doesn't support are named as the indices have them, like rank_feature, instead of as unsupported.
            Map<String, Set<String>> unconverted = new TreeMap<>();
            tcf.getTypesToIndices().forEach((typeName, indices) -> {
                DataType type = DataType.fromTypeName(typeName);
                if (type == DataType.UNSUPPORTED) {
                    unconverted.putAll(tcf.unsupportedOriginalTypesToIndices());
                } else if (supportedTypes.contains(type.widenSmallNumeric()) == false) {
                    unconverted.put(type.typeName(), indices);
                }
            });
            unconverted.forEach((typeName, indices) -> {
                // A truncated list ends with a "..." sentinel, which stays last.
                List<String> names = new ArrayList<>(indices.stream().filter(i -> i.equals("...") == false).sorted().toList());
                if (names.size() < indices.size()) {
                    names.add("...");
                }
                context.deferredHeaderWarnings()
                    .add(
                        Strings.format(
                            "Field [%s] of type [%s] in [%s] cannot be converted to [%s] and will be null in those indices.",
                            fa.fieldName().string(),
                            typeName,
                            String.join(", ", names),
                            convert.dataType().nameUpper()
                        )
                    );
            });
            if (tcf.isPotentiallyUnmapped() && supportedTypes.contains(KEYWORD) == false) {
                warnUnconvertedUnmappedValues(convert, fa, context);
            }
        }

        /** Warns that the field is {@code null} where it is unmapped, as its values are read there as a keyword, which isn't converted. */
        private static void warnUnconvertedUnmappedValues(ConvertFunction convert, FieldAttribute fa, AnalyzerContext context) {
            context.deferredHeaderWarnings()
                .add(
                    Strings.format(
                        "Field [%s] of type [keyword] cannot be converted to [%s] and will be null where it has that type.",
                        fa.fieldName().string(),
                        convert.dataType().nameUpper()
                    )
                );
        }

        /**
         * Like {@link #warnUnconvertedTypes} for a field that was already a union when the conversion came, which doesn't know the
         * indices of each type.
         */
        private static void warnUnconvertedMappedTypes(
            ConvertFunction convert,
            FieldAttribute fa,
            UnionTypeEsField unionTypeEsField,
            Set<DataType> supportedTypes,
            AnalyzerContext context
        ) {
            mappedTypes(unionTypeEsField).stream()
                .filter(type -> supportedTypes.contains(type.widenSmallNumeric()) == false)
                .map(DataType::typeName)
                .distinct()
                .sorted()
                .forEach(
                    typeName -> context.deferredHeaderWarnings()
                        .add(
                            Strings.format(
                                "Field [%s] of type [%s] cannot be converted to [%s] and will be null where it has that type.",
                                fa.fieldName().string(),
                                typeName,
                                convert.dataType().nameUpper()
                            )
                        )
                );
        }

        private static boolean skipMultiTypeForPotentiallyUnmappedKeyword(
            boolean loadUnmappedFields,
            TypeConflictedField tcf,
            Set<DataType> supportedTypes
        ) {
            return loadUnmappedFields && tcf.isPotentiallyUnmapped() && supportedTypes.contains(KEYWORD) == false;
        }

        private static Expression createIfDoesNotAlreadyExist(
            FieldAttribute fa,
            EsField resolvedField,
            List<Attribute.IdIgnoringWrapper> unionFieldAttributes
        ) {
            // Generate new ID for the field and suffix it with the data type to maintain unique attribute names.
            // NOTE: The name has to start with $$ to not break bwc with 8.15 - in that version, this is how we had to mark this as
            // synthetic to work around a bug.
            String unionTypedFieldName = Attribute.rawTemporaryName(fa.name(), "converted_to", resolvedField.getDataType().typeName());
            FieldAttribute unionFieldAttribute = new FieldAttribute(
                fa.source(),
                fa.parentName(),
                fa.qualifier(),
                unionTypedFieldName,
                resolvedField,
                true
            );
            var nonSemanticUnionFieldAttribute = unionFieldAttribute.ignoreId();

            int existingIndex = unionFieldAttributes.indexOf(nonSemanticUnionFieldAttribute);
            if (existingIndex >= 0) {
                // Do not generate multiple name/type combinations with different IDs
                return unionFieldAttributes.get(existingIndex).inner();
            } else {
                unionFieldAttributes.add(nonSemanticUnionFieldAttribute);
                return nonSemanticUnionFieldAttribute.inner();
            }
        }

        private static EsField resolvedUnionTypeFields(
            FieldAttribute fa,
            TypeConflictedField tcf,
            Map<TypeResolutionKey, Expression> typeResolutions,
            @Nullable Expression potentiallyUnmappedConversion,
            AnalyzerContext context
        ) {
            Map<String, Expression> typesToConversionExpressions = new HashMap<>();
            tcf.getTypesToIndices().forEach((typeName, indexNames) -> {
                DataType type = DataType.fromTypeName(typeName);
                TypeResolutionKey key = new TypeResolutionKey(fa.name(), type);
                if (typeResolutions.containsKey(key)) {
                    typesToConversionExpressions.put(typeName, typeResolutions.get(key));
                }
            });
            return buildUnionTypeField(tcf, typesToConversionExpressions, potentiallyUnmappedConversion, context);
        }

        private static UnionTypeEsField buildUnionTypeField(
            TypeConflictedField tcf,
            Map<String, Expression> typesToConversionExpressions,
            @Nullable Expression unmappedConversionExpression,
            AnalyzerContext context
        ) {
            return context.minimumVersion().supports(CompactMultiTypeEsField.CompactMultiTypeEsField)
                ? CompactMultiTypeEsField.resolveFrom(tcf, typesToConversionExpressions, unmappedConversionExpression)
                : MultiTypeEsField.resolveFrom(tcf, typesToConversionExpressions)
                    .withPotentiallyUnmappedExpression(unmappedConversionExpression);
        }

        /**
         * Check if all the original mapped types in the {@code UnionTypeEsField} are supported by the convert function.
         * If the field is partially unmapped and the function cannot consume {@code KEYWORD}, the unmapped branches are nullified
         * outside this function.
         */
        private static boolean areMappedTypesSupported(UnionTypeEsField unionTypeEsField, Set<DataType> supportedTypes) {
            return unionTypeEsField.getConversionExpressions()
                .stream()
                .allMatch(
                    e -> e instanceof AbstractConvertFunction convertFunction
                        && supportedTypes.contains(convertFunction.field().dataType().widenSmallNumeric())
                );
        }

        /** The types a union field is mapped as: the types its per-type conversions read. */
        private static List<DataType> mappedTypes(UnionTypeEsField unionTypeEsField) {
            return unionTypeEsField.getConversionExpressions()
                .stream()
                .map(e -> e instanceof AbstractConvertFunction convertFunction ? convertFunction.field().dataType() : DataType.UNSUPPORTED)
                .toList();
        }

        private static String unsupportedMappedTypeNames(UnionTypeEsField unionTypeEsField, Set<DataType> supportedTypes) {
            return unionTypeEsField.getConversionExpressions().stream().<String>mapMulti((e, consumer) -> {
                if (e instanceof AbstractConvertFunction cf) {
                    DataType dataType = cf.field().dataType();
                    if (supportedTypes.contains(dataType.widenSmallNumeric()) == false) consumer.accept(dataType.typeName());
                }
            }).distinct().sorted().collect(Collectors.joining(", "));
        }

        private static String unsupportedExplicitCastMessage(
            UnionTypeEsField unionTypeEsField,
            Set<DataType> supportedTypes,
            String fieldName,
            String sourceText
        ) {
            if (unionTypeEsField.getUnmappedConversionExpression() == null) {
                // A null unmapped conversion means this isn't a two-legged PUNK (ResolveTwoLeggedPunksInEsRelation always sets one). The
                // only other non-synthetic union producer is DateMillisToNanosInEsRelation, so this is an all-dates union.
                if (unionTypeEsField.getConversionExpressions()
                    .stream()
                    .allMatch(e -> e instanceof AbstractConvertFunction cf && cf.field().dataType().isDate()) == false) {
                    throw new IllegalStateException("Expected a date/date_nanos union for [" + fieldName + "]");
                }
                return Strings.format(
                    "Mapped types [%s] of [%s] cannot be accepted in [%s]",
                    unsupportedMappedTypeNames(unionTypeEsField, supportedTypes),
                    fieldName,
                    sourceText
                );
            }
            return supportedTypes.contains(KEYWORD)
                ? Strings.format(
                    "Mapped types [%s] of partially unmapped field [%s] cannot be accepted in [%s]",
                    unsupportedMappedTypeNames(unionTypeEsField, supportedTypes),
                    fieldName,
                    sourceText
                )
                : Strings.format("[%s] is loaded as [KEYWORD] where unmapped, but [%s] does not accept [KEYWORD]", fieldName, sourceText);
        }

        private static Expression typeSpecificConvert(ConvertFunction convert, Source source, DataType type, TypeConflictedField tcf) {
            FieldAttribute originalFieldAttr = (FieldAttribute) convert.field();
            FieldAttribute resolvedAttr = new FieldAttribute(
                source,
                originalFieldAttr.parentName(),
                originalFieldAttr.qualifier(),
                originalFieldAttr.name(),
                typedEsField(type, tcf),
                originalFieldAttr.nullable(),
                originalFieldAttr.id(),
                true
            );
            Expression fn = (Expression) convert;
            List<Expression> children = new ArrayList<>(fn.children());
            children.set(0, resolvedAttr);
            for (int i = 1; i < children.size(); i++) {
                // The conversion is serialized with the field, so the surrogates in its constant arguments have to be resolved too
                children.set(i, children.get(i).transformUp(Expression.class, SubstituteSurrogateExpressions::rule));
            }
            Expression e = ((Expression) convert).replaceChildren(children);
            boolean nullForThisType = convert.lenientOnInputType() && convert.supportedTypes().contains(type.widenSmallNumeric()) == false;
            // The size is checked first: resolving a conversion caches state in it, like the evaluators of TO_STRING, which the field
            // then retains for each of its types.
            if (e.children().size() > 1 && (nullForThisType ? invalidArgumentsWithoutInput(e) != null : e.typeResolved().unresolved())) {
                // Only with other arguments, like the options of TO_IP or the base of TO_LONG: a surrogate can only be substituted when
                // they are valid. The caller reports the error. Conversions of the field alone don't resolve for every type they
                // convert, like small numerics, which are widened when converting. The conversion of a type that a lenient
                // conversion doesn't accept is unresolved too, but it is null and has no error to report when the other arguments are
                // valid, which it checks with a null input: it still has to be substituted, because the surrogates are not serializable.
                return e;
            }
            /*
             * Resolve surrogates immediately because these type specific conversions are serialized
             * and SurrogateExpressions are expected to be resolved on the coordinating node. At least,
             * TO_IP is expected to be resolved there.
             */
            return SubstituteSurrogateExpressions.rule(e);
        }

        /**
         * Why {@code conversion} doesn't resolve when its input is {@code null}, which every conversion accepts: only its other
         * arguments, like the options of TO_IP, can make it fail. {@code null} if they are valid.
         */
        private static @Nullable String invalidArgumentsWithoutInput(Expression conversion) {
            List<Expression> children = new ArrayList<>(conversion.children());
            children.set(0, Literal.NULL);
            Expression.TypeResolution resolution = conversion.replaceChildren(children).typeResolved();
            return resolution.unresolved() ? resolution.message() : null;
        }
    }

    // visible for testing
    static String shadowedExternalColumnsWarning(String dataset, List<String> names) {
        List<String> bracketed = new ArrayList<>(names.size());
        for (String name : names) {
            bracketed.add("[" + name + "]");
        }
        String listed = String.join(", ", bracketed);
        boolean one = names.size() == 1;
        String where = dataset != null ? "dataset [" + dataset + "]" : "this source";
        String warning = Strings.format(
            "Column%s %s in %s %s shadowed by METADATA; the METADATA value is used",
            one ? "" : "s",
            listed,
            where,
            one ? "is" : "are"
        );
        if (dataset != null) {
            warning += Strings.format("; rename %s in the dataset mapping to read both", one ? "it" : "them");
        }
        return warning;
    }

    /**
     * Upper bound on the field names listed in {@link #nonLoadablePunksWarning}; any further fields are only counted. Wide index patterns
     * can have hundreds of such fields, and listing them all makes the {@code Warning} header too large for some clients.
     */
    static final int MAX_LISTED_NON_LOADABLE_PUNKS = 20;

    // visible for testing
    static String nonLoadablePunksWarning(List<String> fieldNames) {
        assert fieldNames.isEmpty() == false : "no fields to warn about";
        int listed = Math.min(fieldNames.size(), MAX_LISTED_NON_LOADABLE_PUNKS);
        StringBuilder fields = new StringBuilder();
        for (int i = 0; i < listed; i++) {
            fields.append(i == 0 ? "[" : ", [").append(fieldNames.get(i)).append("]");
        }
        if (fieldNames.size() > listed) {
            fields.append(" and [").append(fieldNames.size() - listed).append("] more");
        }
        boolean one = fieldNames.size() == 1;
        return Strings.format(
            "Field%s %s %s unmapped in some indices and %s no implicit conversion from KEYWORD; %s null in those indices",
            one ? "" : "s",
            fields,
            one ? "is" : "are",
            one ? "has" : "have",
            one ? "it is" : "they are"
        );
    }

    /**
     * {@link ResolveUnionTypes} creates new, synthetic attributes for union types:
     * If there was no {@code AbstractConvertFunction} that resolved multi-type fields in the {@link ResolveUnionTypes} rule,
     * then there could still be some {@code FieldAttribute}s that contain unresolved {@link UnionTypeEsField}s.
     * These need to be converted back to actual {@code UnresolvedAttribute} in order for validation to generate appropriate failures.
     * <p>
     * Finally, if {@code client_ip} is present in 2 indices, once with type {@code ip} and once with type {@code keyword},
     * using {@code EVAL x = to_ip(client_ip)} will create a single attribute @{code $$client_ip$converted_to$ip}.
     * This should not spill into the query output, so we drop such attributes at the end.
     */
    private static class UnionTypesCleanup extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {

            // We start by dropping synthetic attributes if the plan is resolved
            LogicalPlan cleanPlan = plan.resolved() ? planWithoutSyntheticAttributes(plan) : plan;

            if (cleanPlan.resolved()) {
                // A single-type PUNK that survives to here has neither an implicit nor an explicit KEYWORD conversion (those turn it
                // into a UnionTypeEsField earlier), so it falls back to null where unmapped. Warn once about all such fields whose
                // value the user can actually observe. A view that loads warns about its own fields even when the caller does not.
                warnObservedNonLoadablePunks(cleanPlan, context);
            }

            // If not, we apply checkUnresolved to the field attributes of the original plan, resulting in unsupported attributes
            // This removes attributes such as converted types if they are aliased, but retains them otherwise, while also guaranteeing that
            // unsupported / unresolved fields can be explicitly retained
            return cleanPlan.transformUp(LogicalPlan.class, p -> {
                // Only a node with a conflict asks, as the reads need the node's input, which an unresolved node does not have
                Supplier<Set<NameId>> nestedFieldReads = CachedSupplier.wrap(() -> BindNestedAny.nestedFieldReads(p));
                return p.transformExpressionsOnly(FieldAttribute.class, fa -> cleanTypeConflicts(fa, nestedFieldReads));
            });
        }

        private static Attribute cleanTypeConflicts(FieldAttribute fa, Supplier<Set<NameId>> nestedFieldReads) {
            EsField field = fa.field();
            FieldAttribute shipped;
            if (field instanceof PotentiallyUnmappedSingleTypeEsField punk) {
                // Falls back to its single mapped type; that mapped field may still carry a nested conflict to neutralize.
                shipped = fallbackToMappedType(fa, punk);
            } else if (field instanceof TypeConflictedField) {
                // A top-level conflict is representable as an UnsupportedAttribute; its properties never ship.
                // A nested field read is named as the index names it, so its error quotes the name the query gives it instead.
                if (nestedFieldReads.get().contains(fa.id())) {
                    return ((FieldAttribute) fa.withName(fa.sourceText())).flagTypeConflicts();
                }
                return fa.flagTypeConflicts();
            } else {
                shipped = fa;
            }
            EsField cleaned = stripNestedConflicts(shipped.field());
            return cleaned == shipped.field() ? shipped : shipped.withField(cleaned);
        }

        /**
         * A conflict object nested in a healthy parent's {@code properties} throws when the parent serializes, so swap it for a
         * transportable {@link UnsupportedEsField} instead of stripping the properties: a text parent resolves its exact keyword
         * sub-field from this map on the data node ({@code TextEsField#getExactInfo}, used by Lucene pushdown), and the unsupported
         * replacement keeps the conflict's original types for error messages. Healthy sub-fields are kept as-is (rebuilding the
         * parent would downgrade an unsupported one and lose its original types), so the parent is rebuilt only when a nested
         * conflict was actually replaced.
         */
        private static EsField stripNestedConflicts(EsField field) {
            Map<String, EsField> properties = field.getProperties();
            if (properties == null || properties.isEmpty()) {
                return field;
            }
            Map<String, EsField> rewritten = new LinkedHashMap<>(properties.size());
            boolean changed = false;
            for (Map.Entry<String, EsField> entry : properties.entrySet()) {
                EsField child = entry.getValue();
                EsField cleanedChild = asTransportable(child);
                rewritten.put(entry.getKey(), cleanedChild);
                changed |= cleanedChild != child;
            }
            return changed ? field.withProperties(rewritten) : field;
        }

        private static EsField asTransportable(EsField field) {
            if (field instanceof TypeConflictedField tcf) {
                return new UnsupportedEsField(tcf.getName(), tcf.originalTypes());
            }
            if (field instanceof InvalidMappedRoleField role) {
                return new UnsupportedEsField(role.getName(), List.of());
            }
            return stripNestedConflicts(field);
        }

        private static void warnObservedNonLoadablePunks(LogicalPlan plan, AnalyzerContext context) {
            AttributeSet.Builder observed = AttributeSet.builder();
            plan.output().forEach(observed::add);
            plan.forEachDown(p -> observed.addAll(p.references()));
            // A merge reads every branch column that is one of its own columns, once the optimizer aligns its branches with it.
            plan.forEachDown(MergePlan.class, merge -> {
                Set<String> mergeColumns = merge.outputSet().names();
                for (LogicalPlan branch : merge.children()) {
                    for (Attribute attr : branch.output()) {
                        if (mergeColumns.contains(attr.name())) {
                            observed.add(attr);
                        }
                    }
                }
            });
            AttributeSet observedFields = observed.build();

            // A single warning listing all affected fields: one warning per field can exceed the clients' maximum header size.
            Set<String> nonLoadable = new LinkedHashSet<>();
            collectNonLoadablePunks(plan, context, observedFields, nonLoadable);

            if (context.unmappedResolution().loadsUnmappedFields()) {
                Set<String> observedNames = observedFields.stream().map(NamedExpression::name).collect(Collectors.toSet());
                for (String name : context.subqueryNonLoadableNullFills()) {
                    if (observedNames.contains(name)) {
                        nonLoadable.add(name);
                    }
                }
            }

            if (nonLoadable.isEmpty() == false) {
                context.deferredHeaderWarnings().add(nonLoadablePunksWarning(List.copyOf(nonLoadable)));
            }
        }

        /**
         * PUNKs in a loading scope, not those of a nested view that uses a different mode. {@code context} carries the
         * {@code unmapped_fields} mode of the scope {@code plan} is in.
         */
        private static void collectNonLoadablePunks(
            LogicalPlan plan,
            AnalyzerContext context,
            AttributeSet observedFields,
            Set<String> nonLoadable
        ) {
            boolean loads = context.unmappedResolution().loadsUnmappedFields();
            if (plan instanceof BranchPlan branchPlan) {
                List<LogicalPlan> children = branchPlan.children();
                for (int i = 0; i < children.size(); i++) {
                    AnalyzerContext childContext = context;
                    if (branchPlan.isViewBranch(i)) {
                        childContext = context.withUnmappedResolution(
                            resolutionForView(context, branchPlan.branchIdentity(i).settingsViewName())
                        );
                    }
                    collectNonLoadablePunks(children.get(i), childContext, observedFields, nonLoadable);
                }
                if (loads) {
                    addObservedPunks(branchPlan, observedFields, nonLoadable);
                }
                return;
            }
            if (loads) {
                addObservedPunks(plan, observedFields, nonLoadable);
            }
            for (LogicalPlan child : plan.children()) {
                collectNonLoadablePunks(child, context, observedFields, nonLoadable);
            }
        }

        private static void addObservedPunks(LogicalPlan plan, AttributeSet observedFields, Set<String> nonLoadable) {
            plan.forEachExpression(FieldAttribute.class, fa -> {
                if (observedFields.contains(fa) && fa.field() instanceof PotentiallyUnmappedSingleTypeEsField) {
                    nonLoadable.add(fa.name());
                }
            });
        }

        private static UnmappedResolution resolutionForView(AnalyzerContext context, String viewName) {
            return ViewQuerySettings.forView(viewName, context.viewSettings()).unmappedFields();
        }

        private static LogicalPlan planWithoutSyntheticAttributes(LogicalPlan plan) {
            if (plan instanceof Into into) {
                // An IN-subquery mark ($$...) must not be written as a document field.
                LogicalPlan newChild = planWithoutSyntheticAttributes(into.child());
                return newChild == into.child() ? into : into.replaceChild(newChild);
            }
            // Virtual columns on the EXTERNAL command path stay out of default output unless a Keep
            // projection lists them. A DROP also resolves to a Project that carries surviving virtual
            // columns forward via childOutput, but that is not the user keeping them, so we scan only
            // Keep nodes (resolveKeep emits a Keep; resolveDrop emits a plain Project). KEEP * keeps
            // ExternalMetadataAttribute, so a Keep from that expansion lists those columns and they
            // count as kept.
            Set<String> explicitlyKept = explicitlyKeptVirtualNames(plan);
            // External metadata is hidden from default output (and surfaced via KEEP) ONLY for the
            // EXTERNAL command. Its shim auto-injects the whole _file.* family because EXTERNAL has
            // no METADATA grammar to be selective, so KEEP is how the user picks what surfaces. On
            // the FROM <dataset> path the user names metadata explicitly in a METADATA clause, so it
            // must surface unconditionally — KEEP there is ordinary projection, not a metadata gate.
            // The two are distinguishable on the relation: a FROM <dataset> leaf carries a
            // datasetName; the EXTERNAL shim's leaf does not.
            boolean hasExternalCommandRelation = plan.anyMatch(p -> p instanceof ExternalRelation er && er.datasetName() == null);
            List<Attribute> output = plan.output();
            List<Attribute> newOutput = new ArrayList<>(output.size());
            for (Attribute attr : output) {
                // Do not let the synthetic union type field attributes end up in the final output.
                if (attr.synthetic() && attr != NO_FIELDS.getFirst()) {
                    continue;
                }
                // EXTERNAL command only: hide its shim-injected metadata from default output unless
                // KEEP'd. Strip by VirtualAttribute type OR by well-known _file.* name (a defense
                // layer: downstream rules — notably FORK's output re-derivation through
                // toReferenceAttributesPreservingIds — can drop the VirtualAttribute marker). On the
                // FROM path nothing is stripped: every metadata column there was explicitly named in
                // METADATA and must reach the output.
                if (hasExternalCommandRelation) {
                    boolean isVirtual = attr instanceof VirtualAttribute || FileMetadataColumns.NAMES.contains(attr.name());
                    if (isVirtual && explicitlyKept.contains(attr.name()) == false) {
                        continue;
                    }
                }
                newOutput.add(attr);
            }
            // NO_FIELDS should not be retained if other attributes actually exist
            if (newOutput.size() > 1) {
                newOutput.removeIf(attr -> attr == NO_FIELDS.getFirst());
            }

            return newOutput.size() == output.size() ? plan : new Project(Source.EMPTY, plan, newOutput);
        }

        /**
         * Names of every {@link VirtualAttribute} that appears in the projections of some
         * {@link Keep} node: the virtual columns a KEEP listed, including {@code KEEP *} which
         * keeps {@link ExternalMetadataAttribute}. Used to decide which virtual columns survive
         * into the final output instead of being hidden as default-output noise.
         * <p>
         * Scanning {@link Keep} specifically (not every {@link Project}) is the provenance gate: a
         * DROP resolves to a plain {@link Project} that carries surviving virtual columns forward;
         * that must not count as "the user kept it". {@code resolveKeep} emits {@link Keep};
         * {@code resolveDrop} emits {@link Project}.
         */
        private static Set<String> explicitlyKeptVirtualNames(LogicalPlan plan) {
            Set<String> names = new HashSet<>();
            plan.forEachDown(Keep.class, keep -> {
                for (NamedExpression projection : keep.projections()) {
                    // Pair with the strip: type-marker OR well-known _file.* name. KEEP _file.path on a
                    // projection whose VirtualAttribute marker was dropped downstream still counts as
                    // an explicit keep.
                    if (projection instanceof VirtualAttribute || FileMetadataColumns.NAMES.contains(projection.name())) {
                        names.add(projection.name());
                    }
                }
            });
            return names;
        }
    }

    /**
     * Cast the union typed fields in EsRelation to date_nanos if they are mixed date and date_nanos types.
     */
    private static class DateMillisToNanosInEsRelation extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            return applyScoped(plan, context.unmappedResolution().loadsUnmappedFields(), context);
        }

        /** Same view-scope split as {@link ResolveTwoLeggedPunksInEsRelation}: a view's own {@code SET} decides its relations. */
        private static LogicalPlan applyScoped(LogicalPlan plan, boolean loads, AnalyzerContext context) {
            List<LogicalPlan> children = plan.children();
            List<LogicalPlan> newChildren = new ArrayList<>(children.size());
            boolean changed = false;
            for (int i = 0; i < children.size(); i++) {
                LogicalPlan child = children.get(i);
                boolean childLoads = loads;
                if (plan instanceof BranchPlan branchPlan && branchPlan.isViewBranch(i)) {
                    childLoads = ViewQuerySettings.forView(branchPlan.branchIdentity(i).settingsViewName(), context.viewSettings())
                        .unmappedFields()
                        .loadsUnmappedFields();
                }
                LogicalPlan newChild = applyScoped(child, childLoads, context);
                changed |= newChild != child;
                newChildren.add(newChild);
            }
            LogicalPlan current = changed ? plan.replaceChildren(newChildren) : plan;
            if (current instanceof EsRelation relation) {
                return rewrite(relation, loads, context);
            }
            return current;
        }

        private static LogicalPlan rewrite(EsRelation relation, boolean loads, AnalyzerContext context) {
            if (relation.indexMode() == IndexMode.LOOKUP) {
                return relation;
            }
            return relation.transformExpressionsUp(FieldAttribute.class, f -> {
                if (f.field() instanceof TypeConflictedField tcf && allDates(loads, tcf)) {
                    return f.withField(dateNanosUnion(f, tcf, context));
                }
                if (f.field() instanceof NestedEsField collection) {
                    Map<String, EsField> children = datesAsNanos(f.source(), collection.children(), f.name(), loads, context);
                    return children == collection.children()
                        ? f
                        : f.withField(new NestedEsField(collection, children, collection.parentRuntimeFields()));
                }
                return f;
            });
        }

        /**
         * {@code fields}, the fields below {@code path} in a nested object, with each one the indices map as {@code date} and
         * {@code date_nanos} read as {@code date_nanos}, as such a field outside a nested object is. {@code NESTED_EXPAND} and
         * {@code NESTED_ANY} read the children of a collection from its field. The other forms of such a field stay below it. The
         * children of a nested object below this one are left as is, as neither reads a second nesting level, but its properties are
         * fields of this one.
         */
        private static Map<String, EsField> datesAsNanos(
            Source source,
            Map<String, EsField> fields,
            String path,
            boolean loads,
            AnalyzerContext context
        ) {
            Map<String, EsField> read = new LinkedHashMap<>();
            boolean changed = false;
            for (Map.Entry<String, EsField> entry : fields.entrySet()) {
                String childPath = path + "." + entry.getKey();
                EsField field = entry.getValue();
                Map<String, EsField> properties = datesAsNanos(source, field.getProperties(), childPath, loads, context);
                EsField readField;
                if (field instanceof TypeConflictedField tcf && allDates(loads, tcf)) {
                    FieldAttribute child = new FieldAttribute(source, path, null, childPath, tcf, true);
                    readField = dateNanosUnion(child, tcf, context).withProperties(properties);
                } else {
                    readField = properties == field.getProperties() ? field : field.withProperties(properties);
                }
                changed |= readField != field;
                read.put(entry.getKey(), readField);
            }
            return changed ? read : fields;
        }

        private static EsField dateNanosUnion(FieldAttribute f, TypeConflictedField tcf, AnalyzerContext context) {
            Map<ResolveUnionTypes.TypeResolutionKey, Expression> typeResolutions = new HashMap<>();
            var convert = new ToDateNanos(f.source(), f, context.configuration());
            tcf.types().forEach(type -> typeResolutions(convert, type, f, tcf, typeResolutions));
            // The allDates check filters out fields that are not mapped in all indices, which includes
            // potentiallyUnmapped fields. This assertion guards against future changes breaking that invariant.
            assert tcf.isPotentiallyUnmapped() == false
                : "Unexpected potentially unmapped field [" + tcf.getName() + "] in DateMillisToNanosInEsRelation";
            return ResolveUnionTypes.resolvedUnionTypeFields(f, tcf, typeResolutions, null, context);
        }

        private static boolean allDates(boolean loads, TypeConflictedField tcf) {
            if (tcf.types().stream().allMatch(DataType::isDate) == false) {
                return false;
            }
            // If the field is potentially unmapped (i.e. not mapped in all indices), we treat it as a keyword (not all dates),
            // so that it can be resolved via the union types / UnionTypeEsField mechanism instead.
            if (loads && tcf.isPotentiallyUnmapped()) {
                return false;
            }
            return true;
        }
    }

    /**
     * When {@code unmapped_fields} is a loading mode, this analyzer rule auto-casts any field in {@link EsRelation} nodes that
     * meets all the criteria below, by re-writing it as {@link UnionTypeEsField}. The mode is the caller's for relations
     * outside views, and each view definition's own {@code SET} for relations inside that view.
     * <ol>
     *     <li>Field is a PUNK (partially unmapped non-KEYWORD)</li>
     *     <li>Field's type is consistent where mapped. It can't be mapped as two different non-KEYWORD types.</li>
     *     <li>There exists a converter function to cast {@code KEYWORD} to the mapped type</li>
     * </ol>
     * PUNKs that fail the last criterion (no implicit {@code KEYWORD} converter, e.g., {@code TEXT}) are left untouched here and resolved
     * later: {@code ResolveUnionTypes} loads the unmapped leg when an explicit cast is applied directly to the field, and otherwise
     * {@code UnionTypesCleanup} replaces them with their mapped type ({@code null} where unmapped).
     */
    private static class ResolveTwoLeggedPunksInEsRelation extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            boolean callerLoads = context.unmappedResolution().loadsUnmappedFields();
            boolean anyViewLoads = context.viewSettings()
                .values()
                .stream()
                .anyMatch(settings -> settings.unmappedFields().loadsUnmappedFields());
            if (callerLoads == false && anyViewLoads == false) {
                return plan;
            }
            // A view definition's SET unmapped_fields loads only that view's relations. The caller's setting does not
            // enter a view, and a view's SET does not enter a view nested inside it — same boundary as ResolveUnmapped.
            return applyScoped(plan, callerLoads, context);
        }

        private static LogicalPlan applyScoped(LogicalPlan plan, boolean loads, AnalyzerContext context) {
            List<LogicalPlan> children = plan.children();
            List<LogicalPlan> newChildren = new ArrayList<>(children.size());
            boolean changed = false;
            for (int i = 0; i < children.size(); i++) {
                LogicalPlan child = children.get(i);
                boolean childLoads = loads;
                if (plan instanceof BranchPlan branchPlan && branchPlan.isViewBranch(i)) {
                    childLoads = ViewQuerySettings.forView(branchPlan.branchIdentity(i).settingsViewName(), context.viewSettings())
                        .unmappedFields()
                        .loadsUnmappedFields();
                }
                LogicalPlan newChild = applyScoped(child, childLoads, context);
                changed |= newChild != child;
                newChildren.add(newChild);
            }
            LogicalPlan current = changed ? plan.replaceChildren(newChildren) : plan;
            if (loads && current instanceof EsRelation esRelation) {
                return rewrite(esRelation, context);
            }
            return current;
        }

        private static LogicalPlan rewrite(EsRelation esRelation, AnalyzerContext context) {
            if (esRelation.indexMode() == IndexMode.LOOKUP) {
                return esRelation;
            }
            return esRelation.transformExpressionsOnly(FieldAttribute.class, fa -> {
                // We're looking for partially unmapped fields with exactly one mapped type, i.e.: two-legged PUNKs
                if (fa.field() instanceof PotentiallyUnmappedSingleTypeEsField punk) {
                    DataType mappedType = punk.mappedField().getDataType();

                    // DENSE_VECTOR has a KEYWORD converter, but it reads hexadecimal strings whereas an unmapped DENSE_VECTOR loads
                    // from _source as an array of numbers (#152184). Implicitly casting a partially unmapped DENSE_VECTOR from KEYWORD
                    // would therefore produce garbage, so we exclude it from auto-casting.
                    if (mappedType != DataType.DENSE_VECTOR == false) {
                        return fa;
                    }

                    // Look up the converter by the widened type so a partially unmapped short is auto-cast to integer, matching a
                    // fully mapped short. The mapped leg keeps its original type below (see typeResolutions).
                    DataType widenedType = mappedType.widenSmallNumeric();
                    var convertFactory = EsqlDataTypeConverter.converterFunctionFactory(widenedType);
                    ConvertFunction convert = convertFactory == null
                        ? null
                        : convertFactory.apply(fa.source(), fa, context.configuration());
                    // We can only load an unmapped field from _source as KEYWORD, so without a converter accepting KEYWORD input we
                    // can't auto-cast. Leave the PUNK in place: a cast applied directly to the field is resolved by ResolveUnionTypes
                    // (which loads the unmapped leg from _source), while every other use falls back to the mapped type in
                    // UnionTypesCleanup (null where unmapped). The PUNK reports its mapped type rather than UNSUPPORTED, so renames and
                    // groupings carry the real type.
                    if (convert == null || convert.supportedTypes().contains(KEYWORD) == false) {
                        return fa;
                    }

                    Map<ResolveUnionTypes.TypeResolutionKey, Expression> typeResolutions = new HashMap<>();
                    typeResolutions(convert, mappedType, fa, punk, typeResolutions);

                    Expression potentiallyUnmappedConversion = ResolveUnionTypes.typeSpecificConvert(convert, fa.source(), KEYWORD, punk);

                    EsField resolvedField = ResolveUnionTypes.resolvedUnionTypeFields(
                        fa,
                        punk,
                        typeResolutions,
                        potentiallyUnmappedConversion,
                        context
                    );

                    return new FieldAttribute(
                        fa.source(),
                        fa.parentName(),
                        fa.qualifier(),
                        fa.name(),
                        resolvedField,
                        fa.nullable(),
                        fa.id(),
                        fa.synthetic()
                    );
                }
                return fa;
            });
        }
    }

    private static void typeResolutions(
        ConvertFunction convert,
        DataType type,
        FieldAttribute fa,
        TypeConflictedField tcf,
        Map<ResolveUnionTypes.TypeResolutionKey, Expression> typeResolutions
    ) {
        ResolveUnionTypes.TypeResolutionKey key = new ResolveUnionTypes.TypeResolutionKey(fa.name(), type);
        var concreteConvert = ResolveUnionTypes.typeSpecificConvert(convert, fa.source(), type, tcf);
        typeResolutions.put(key, concreteConvert);
    }

    private static FieldAttribute fallbackToMappedType(FieldAttribute fieldAttribute, PotentiallyUnmappedSingleTypeEsField punk) {
        return fieldAttribute.withField(punk.mappedField().withWidenedSmallNumeric());
    }

    /**
     * Take TypeConflictedFields in specific aggregations (min, max, sum, count, and avg) and if all original data types
     * are aggregate metric double + any combination of numerics, implicitly cast them to the same type: aggregate metric
     * double for count, and double for min, max, and sum. Avg gets replaced with its surrogate (Div(Sum, Count))
     */
    private static class ImplicitCastAggregateMetricDoubles extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

        private boolean isTimeSeries = false;

        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            Holder<IndexMode> indexMode = new Holder<>(IndexMode.STANDARD);
            plan.forEachUp(EsRelation.class, esRelation -> { indexMode.set(esRelation.indexMode()); });
            isTimeSeries = indexMode.get().isTsdb();
            return plan.transformUp(LogicalPlan.class, p -> doRule(p, context));
        }

        private LogicalPlan doRule(LogicalPlan plan, AnalyzerContext context) {
            if (plan instanceof EsRelation || plan instanceof Project || plan.childrenResolved() == false) {
                return plan;
            }
            Map<String, FieldAttribute> unionFields = new HashMap<>();
            Holder<Boolean> aborted = new Holder<>(Boolean.FALSE);
            var newPlan = plan.transformExpressionsOnly(AggregateFunction.class, aggFunc -> {
                Expression field;
                if (aggFunc instanceof UnaryAggregateFunction uaf) {
                    field = uaf.field();
                } else if (aggFunc instanceof TimeSeriesAggregateFunction tsaf) {
                    field = tsaf.field();
                } else {
                    return aggFunc;
                }
                Expression child;
                if (field instanceof ToAggregateMetricDouble toAMD) {
                    child = tryToTransformFunction(aggFunc, toAMD.field(), aborted, unionFields, context);
                } else {
                    child = tryToTransformFunction(aggFunc, field, aborted, unionFields, context);
                }
                return child;
            }).transformExpressionsOnly(EsqlBinaryComparison.class, comparison -> {
                Expression left = comparison.left();
                Expression right = comparison.right();
                Holder<Boolean> modified = new Holder<>(Boolean.FALSE);
                left = tryToTransformBinaryComparison(comparison, left, modified, unionFields, context);
                right = tryToTransformBinaryComparison(comparison, right, modified, unionFields, context);
                if (modified.get() == false) {
                    return comparison;
                }
                return comparison.replaceChildren(List.of(left, right));
            });
            if (unionFields.isEmpty() || aborted.get()) {
                return plan;
            }
            return ResolveUnionTypes.addGeneratedFieldsToEsRelations(newPlan, unionFields.values().stream().toList());
        }

        private Expression tryToTransformBinaryComparison(
            EsqlBinaryComparison comparison,
            Expression original,
            Holder<Boolean> modified,
            Map<String, FieldAttribute> unionFields,
            AnalyzerContext context
        ) {
            if (original instanceof FieldAttribute fa
                && fa.field() instanceof TypeConflictedField tcf
                && tcf instanceof PotentiallyUnmappedSingleTypeEsField == false
                && canBeCast(tcf)) {
                Map<String, Expression> typeConverters = new HashMap<>();
                for (DataType type : tcf.types()) {
                    ConvertFunction convert = type == AGGREGATE_METRIC_DOUBLE
                        ? FromAggregateMetricDouble.withMetric(comparison.source(), fa, AggregateMetricDoubleBlockBuilder.Metric.DEFAULT)
                        : new ToDouble(fa.source(), fa);
                    Expression expression = ResolveUnionTypes.typeSpecificConvert(convert, fa.source(), type, tcf);
                    typeConverters.put(type.typeName(), expression);
                }
                var newField = unionFields.computeIfAbsent(
                    Attribute.rawTemporaryName(fa.name(), comparison.functionName(), comparison.sourceText()),
                    newName -> new FieldAttribute(
                        fa.source(),
                        fa.parentName(),
                        fa.qualifier(),
                        newName,
                        ResolveUnionTypes.buildUnionTypeField(tcf, typeConverters, null, context),
                        fa.nullable(),
                        null,
                        true
                    )
                );
                modified.set(true);
                return newField;
            }
            return original;
        }

        private static boolean canBeCast(TypeConflictedField tcf) {
            return tcf.types().contains(AGGREGATE_METRIC_DOUBLE)
                && tcf.types().stream().allMatch(f -> f == AGGREGATE_METRIC_DOUBLE || f.isNumeric());
        }

        private Expression tryToTransformFunction(
            AggregateFunction aggFunc,
            Expression field,
            Holder<Boolean> aborted,
            Map<String, FieldAttribute> unionFields,
            AnalyzerContext context
        ) {
            if (field instanceof FieldAttribute fa && fa.field() instanceof TypeConflictedField tcf) {
                // A bare PUNK is a single mapped type, not a multi-type conflict: leave it so UnionTypesCleanup replaces it with the plain
                // mapped field and native aggregation applies. (Count's AMD surrogate COALESCEs an empty group to 0, unlike the bare
                // Sum(metric.count) this rule would build, which yields null.)
                if (tcf instanceof PotentiallyUnmappedSingleTypeEsField) {
                    return aggFunc;
                }
                if (canBeCast(tcf) == false) {
                    aborted.set(Boolean.TRUE);
                    return aggFunc;
                }

                // break down Avg and AvgOverTime so we grab the correct submetrics
                if (aggFunc instanceof Avg avg) {
                    return new Div(
                        aggFunc.source(),
                        new Sum(aggFunc.source(), field, aggFunc.filter(), aggFunc.window(), avg.summationMode()),
                        new Count(aggFunc.source(), field, aggFunc.filter(), aggFunc.window())
                    );
                }
                if (aggFunc instanceof AvgOverTime avgOT) {
                    return new Div(
                        aggFunc.source(),
                        new SumOverTime(aggFunc.source(), field, avgOT.timestamp(), aggFunc.filter(), aggFunc.window()),
                        new CountOverTime(aggFunc.source(), field, avgOT.timestamp(), aggFunc.filter(), aggFunc.window())
                    );
                }

                Map<String, Expression> typeConverters = typeConverters(aggFunc, fa, tcf);
                var newField = unionFields.computeIfAbsent(
                    Attribute.rawTemporaryName(fa.name(), aggFunc.functionName(), aggFunc.sourceText()),
                    newName -> new FieldAttribute(
                        fa.source(),
                        fa.parentName(),
                        fa.qualifier(),
                        newName,
                        ResolveUnionTypes.buildUnionTypeField(tcf, typeConverters, null, context),
                        fa.nullable(),
                        null,
                        true
                    )
                );
                List<Expression> children = new ArrayList<>(aggFunc.children());
                children.set(0, newField);
                // break down Count so we compute the sum of the count submetrics, rather than the number of documents present
                if (aggFunc instanceof Count) {
                    return new Sum(aggFunc.source(), children.getFirst());
                }
                if (aggFunc instanceof CountOverTime cot) {
                    return new SumOverTime(aggFunc.source(), children.getFirst(), cot.timestamp(), aggFunc.filter(), aggFunc.window());
                }
                return aggFunc.replaceChildren(children);
            }
            return aggFunc;
        }

        private Map<String, Expression> typeConverters(AggregateFunction aggFunc, FieldAttribute fa, TypeConflictedField tcf) {
            var metric = getMetric(aggFunc, isTimeSeries);
            Map<String, Expression> typeConverter = new HashMap<>();
            for (DataType type : tcf.types()) {
                final ConvertFunction convert;
                if (type == AGGREGATE_METRIC_DOUBLE) {
                    convert = FromAggregateMetricDouble.withMetric(aggFunc.source(), fa, metric);
                } else if (metric == AggregateMetricDoubleBlockBuilder.Metric.COUNT) {
                    // we have a numeric on hand so calculate MvCount on it so we can plug it into Sum(metric.count)
                    var tempConvert = new MvCount(aggFunc.source(), fa);
                    typeConverter.put(type.typeName(), countConvert(tempConvert, fa.source(), type, tcf));
                    continue;
                } else {
                    convert = new ToDouble(fa.source(), fa);
                }
                Expression expression = ResolveUnionTypes.typeSpecificConvert(convert, fa.source(), type, tcf);
                typeConverter.put(type.typeName(), expression);
            }
            return typeConverter;
        }

        private Expression countConvert(UnaryScalarFunction convert, Source source, DataType type, TypeConflictedField tcf) {
            FieldAttribute originalFieldAttr = (FieldAttribute) convert.field();
            FieldAttribute resolvedAttr = new FieldAttribute(
                source,
                originalFieldAttr.parentName(),
                originalFieldAttr.qualifier(),
                originalFieldAttr.name(),
                typedEsField(type, tcf),
                originalFieldAttr.nullable(),
                originalFieldAttr.id(),
                true
            );
            List<Expression> children = new ArrayList<>(convert.children());
            children.set(0, resolvedAttr);
            return convert.replaceChildren(children);
        }

        private static boolean hasNativeSupport(AggregateFunction aggFunc, boolean isTimeSeries) {
            return aggFunc instanceof AggregateMetricDoubleNativeSupport
                && (isTimeSeries == false || aggFunc instanceof TimeSeriesAggregateFunction);
        }

        private static AggregateMetricDoubleBlockBuilder.Metric getMetric(AggregateFunction aggFunc, boolean isTimeSeries) {
            if (hasNativeSupport(aggFunc, isTimeSeries) == false) {
                return AggregateMetricDoubleBlockBuilder.Metric.DEFAULT;
            }
            if (aggFunc instanceof Max || aggFunc instanceof MaxOverTime) {
                return AggregateMetricDoubleBlockBuilder.Metric.MAX;
            }
            if (aggFunc instanceof Min || aggFunc instanceof MinOverTime) {
                return AggregateMetricDoubleBlockBuilder.Metric.MIN;
            }
            if (aggFunc instanceof Sum || aggFunc instanceof SumOverTime) {
                return AggregateMetricDoubleBlockBuilder.Metric.SUM;
            }
            if (aggFunc instanceof Count || aggFunc instanceof CountOverTime) {
                return AggregateMetricDoubleBlockBuilder.Metric.COUNT;
            }
            if (aggFunc instanceof Present || aggFunc instanceof PresentOverTime) {
                return AggregateMetricDoubleBlockBuilder.Metric.COUNT;
            }
            if (aggFunc instanceof Absent || aggFunc instanceof AbsentOverTime) {
                return AggregateMetricDoubleBlockBuilder.Metric.COUNT;
            }
            return AggregateMetricDoubleBlockBuilder.Metric.DEFAULT;
        }
    }

    /**
     * Create an EsField from a TypeConflictedField instance, casted to a specific type, but ignoring its sub-fields which are irrelevant
     * here and are resolved independently as their own attributes. Carrying them would serialize the field's subfield properties to
     * data nodes, which fails when a subfield is itself an un-transportable conflict field (e.g. CompactInvalidMappedField from a
     * multi-index partially-unmapped multi-field).
     */
    private static EsField typedEsField(DataType type, TypeConflictedField tcf) {
        return new EsField(tcf.getName(), type, Map.of(), tcf.isAggregatable(), tcf.getTimeSeriesFieldType());
    }

    /**
     * Takes aggregation functions that don't natively support AggregateMetricDouble (i.e. aggregations other than
     * min, max, sum, count, avg) that receive an AggregateMetricDouble as input, and inserts a call to
     * FROM_AGGREGATE_METRIC_DOUBLE to fetch the DEFAULT metric.
     */
    private static class InsertFromAggregateMetricDouble extends Rule<LogicalPlan, LogicalPlan> {
        @Override
        public LogicalPlan apply(LogicalPlan plan) {
            return plan.transformUp(Aggregate.class, p -> p.childrenResolved() ? doRule(p) : p)
                .transformExpressionsUp(EsqlBinaryComparison.class, this::doRule);
        }

        private Expression doRule(EsqlBinaryComparison comparison) {
            Expression left = comparison.left();
            Expression right = comparison.right();
            boolean modified = false;
            if (left.resolved() == false || right.resolved() == false) {
                return comparison;
            }
            if (left.dataType() == AGGREGATE_METRIC_DOUBLE) {
                left = FromAggregateMetricDouble.withMetric(left.source(), left, AggregateMetricDoubleBlockBuilder.Metric.DEFAULT);
                modified = true;
            }
            if (right.dataType() == AGGREGATE_METRIC_DOUBLE) {
                right = FromAggregateMetricDouble.withMetric(right.source(), right, AggregateMetricDoubleBlockBuilder.Metric.DEFAULT);
                modified = true;
            }
            if (modified == false) {
                return comparison;
            }
            return comparison.replaceChildren(List.of(left, right));
        }

        private LogicalPlan doRule(Aggregate plan) {
            Holder<IndexMode> indexMode = new Holder<>(IndexMode.STANDARD);
            plan.forEachUp(EsRelation.class, esRelation -> { indexMode.set(esRelation.indexMode()); });
            final boolean isTimeSeries = indexMode.get().isTsdb();
            return plan.transformExpressionsOnly(AggregateFunction.class, aggFunc -> {
                Expression field;
                if (aggFunc instanceof UnaryAggregateFunction uaf) {
                    field = uaf.field();
                } else if (aggFunc instanceof TimeSeriesAggregateFunction tsaf) {
                    field = tsaf.field();
                } else {
                    return aggFunc;
                }
                if (ImplicitCastAggregateMetricDoubles.hasNativeSupport(aggFunc, isTimeSeries)) {
                    return aggFunc;
                }
                if (field instanceof FieldAttribute fa && fa.field().getDataType() == AGGREGATE_METRIC_DOUBLE) {
                    Expression newField = FromAggregateMetricDouble.withMetric(
                        fa.source(),
                        fa,
                        AggregateMetricDoubleBlockBuilder.Metric.DEFAULT
                    );
                    List<Expression> children = new ArrayList<>(aggFunc.children());
                    children.set(0, newField);
                    return aggFunc.replaceChildren(children);
                }
                return aggFunc;
            });
        }
    }

    /**
     * Handle union types in UnionAll:
     * <ol>
     * <li>Push down explicit conversion functions into the UnionAll branches</li>
     * <li>Replace the explicit conversion functions with the corresponding attributes in the UnionAll output</li>
     * <li>Implicitly cast the outputs of the UnionAll branches to the common type, this applies to date and date_nanos types only</li>
     * <li>Update the attributes referencing the updated UnionAll output. FORK {@code datetime} null-fillers are promoted to
     * {@code date_nanos} here when a subquery UnionAll sibling was widened; FORK-only queries are not implicitly cast</li>
     * </ol>
     */
    static class ResolveUnionTypesInUnionAll extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

        @Override
        public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
            // The mapping between explicit conversion functions and the corresponding attributes in the UnionAll output,
            // if the conversion functions in the main query are pushed down into the UnionAll branches, a new ReferenceAttribute
            // is created for the corresponding output of UnionAll, the value is the new ReferenceAttribute
            Map<AbstractConvertFunction, Attribute> convertFunctionsToAttributes = new HashMap<>();

            // The list of attributes in the UnionAll output that have been updated.
            // The parent plans that reference these attributes need to be updated accordingly.
            List<Attribute> updatedUnionAllOutput = new ArrayList<>();

            // Build the child→parent map once, using identity comparison so that two structurally-equal
            // but distinct plan node instances are never collapsed into the same entry.
            Map<LogicalPlan, LogicalPlan> parentOf = new IdentityHashMap<>();
            plan.forEachDown(LogicalPlan.class, p -> {
                for (LogicalPlan child : p.children()) {
                    parentOf.put(child, p);
                }
            });

            // Pre-build a lookup from each UnionAll's output-attribute-id set to the original instance.
            // transformUp hands back a *rebuilt* outer UnionAll when an inner one changes; we need the
            // original instance to perform a valid IdentityHashMap lookup in parentOf.
            Map<Set<NameId>, UnionAll> originalUnionAllByOutputIds = new HashMap<>();
            plan.forEachDown(UnionAll.class, ua -> {
                Set<NameId> ids = ua.output().stream().map(Attribute::id).collect(Collectors.toSet());
                originalUnionAllByOutputIds.put(ids, ua);
            });

            // First push down the conversion functions into the UnionAll branches
            LogicalPlan planWithConvertFunctionsPushedDown = plan.transformUp(UnionAll.class, unionAll -> {
                if (unionAll.childrenResolved() == false) {
                    return unionAll;
                }
                // transformUp may hand us a rebuilt instance (when a nested UnionAll changed its output).
                // Find the original by matching output attribute ids to get a valid IdentityHashMap entry.
                Set<NameId> outputIds = unionAll.output().stream().map(Attribute::id).collect(Collectors.toSet());
                UnionAll originalUnionAll = originalUnionAllByOutputIds.getOrDefault(outputIds, unionAll);
                return maybePushDownConvertFunctions(unionAll, originalUnionAll, parentOf, convertFunctionsToAttributes, context);
            });

            // Carry over the synthetic convert-function attributes added to UnionAll output through Project above it.
            if (convertFunctionsToAttributes.isEmpty() == false) {
                planWithConvertFunctionsPushedDown = carryOverSyntheticAttributesThroughProjects(
                    planWithConvertFunctionsPushedDown,
                    null,
                    context.unmappedResolution().loadsAllUnmappedFields()
                );
            }

            // Then replace the conversion functions with the corresponding attributes in the UnionAll output
            LogicalPlan planWithConvertFunctionsReplaced = replaceConvertFunctions(
                planWithConvertFunctionsPushedDown,
                convertFunctionsToAttributes
            );

            // TODO: remove together with the KEYWORD null fill of UNSUPPORTED merge columns (MergeBranchAlignment#nullFillType);
            // tracked in https://github.com/elastic/elasticsearch/issues/150207.
            // A union decides its common types from its branches as they were before this pass, not as a nested union in them was
            // just rebuilt by this pass. This keeps the outcome of a type conflict in a nested union the same as when the analyzer
            // still aligned branches with Projects, which held on to the nested union's output from before the pass. A nested union's
            // conflict then only reaches the outer union after a later pass, which under unmapped_fields may first have re-derived
            // the nested union's output from its branches' KEYWORD null fills.
            Map<Set<NameId>, UnionAll> unionAllsBeforeImplicitCasting = new HashMap<>();
            planWithConvertFunctionsReplaced.forEachDown(
                UnionAll.class,
                ua -> unionAllsBeforeImplicitCasting.put(ua.output().stream().map(Attribute::id).collect(Collectors.toSet()), ua)
            );
            // Next implicitly cast the outputs of the UnionAll branches to the common type, this applies to date and date_nanos types only
            LogicalPlan planWithImplicitCasting = planWithConvertFunctionsReplaced.transformUp(
                UnionAll.class,
                unionAll -> unionAll.resolved()
                    ? implicitCastingUnionAllOutput(
                        unionAll,
                        unionAllsBeforeImplicitCasting.getOrDefault(
                            unionAll.output().stream().map(Attribute::id).collect(Collectors.toSet()),
                            unionAll
                        ),
                        planWithConvertFunctionsReplaced,
                        updatedUnionAllOutput,
                        context.configuration()
                    )
                    : unionAll
            );

            // Update attributes that reference an output changed by a cast pushed into the branches.
            return updatedUnionAllOutput.isEmpty()
                ? planWithImplicitCasting
                : updateAttributesReferencingUpdatedUnionAllOutput(planWithImplicitCasting, updatedUnionAllOutput);
        }

        /**
         * Push down the explicit conversion functions into the UnionAll branches
         */
        private static LogicalPlan maybePushDownConvertFunctions(
            UnionAll unionAll,
            UnionAll originalUnionAll,
            Map<LogicalPlan, LogicalPlan> parentOf,
            Map<AbstractConvertFunction, Attribute> convertFunctionsToAttributes,
            AnalyzerContext context
        ) {
            // Collect all conversion functions that convert the UnionAll outputs to a different type.
            // Uses the original UnionAll instance for IdentityHashMap lookup correctness.
            Map<String, Set<AbstractConvertFunction>> oldOutputToConvertFunctions = collectConvertFunctions(originalUnionAll, parentOf);

            if (oldOutputToConvertFunctions.isEmpty()) { // nothing to push down
                return unionAll;
            }

            // A conversion that only resolves on a later Resolution pass (e.g. because it sits above a command that waits for
            // ResolveUnmapped) can be equal to one pushed down on an earlier pass. The UnionAll then already exposes the converted
            // column under the same synthetic name, so pushing it again would add another same-named column on every pass and the
            // plan would never converge. Reuse the existing output attribute instead, provided every branch computes it with an
            // equal conversion; otherwise leave the conversion where it is.
            Map<String, Attribute> unionOutputByName = new HashMap<>();
            unionAll.output().forEach(a -> unionOutputByName.putIfAbsent(a.name(), a));
            Map<AbstractConvertFunction, Attribute> alreadyPushedDown = new HashMap<>();
            Set<AbstractConvertFunction> notReusable = new HashSet<>();

            // push down the conversion functions into the unionAll branches
            List<LogicalPlan> newChildren = new ArrayList<>(unionAll.children().size());
            Map<String, AbstractConvertFunction> newOutputToConvertFunctions = new HashMap<>();
            boolean outputChanged = false;
            for (LogicalPlan child : unionAll.children()) {
                List<Attribute> childOutput = child.output();
                Map<String, Attribute> childOutputByName = new HashMap<>();
                childOutput.forEach(a -> childOutputByName.putIfAbsent(a.name(), a));
                List<Alias> newAliases = new ArrayList<>();
                List<FieldAttribute> resolvedUnionFields = new ArrayList<>();
                List<Attribute.IdIgnoringWrapper> branchUnionFieldAttributes = new ArrayList<>();
                for (Attribute oldAttr : childOutput) {
                    Set<AbstractConvertFunction> converts = oldOutputToConvertFunctions.get(oldAttr.name());
                    if (converts != null) {
                        for (AbstractConvertFunction convert : converts) {
                            String convertedName = Attribute.rawTemporaryName(
                                oldAttr.name(),
                                "converted_to",
                                convert.dataType().typeName()
                            );
                            Attribute existingUnionOutput = unionOutputByName.get(convertedName);
                            if (existingUnionOutput != null) {
                                Attribute existingChildOutput = childOutputByName.get(convertedName);
                                if (existingChildOutput != null && isSameConversion(child, existingChildOutput, convert, oldAttr.name())) {
                                    alreadyPushedDown.putIfAbsent(convert, existingUnionOutput);
                                } else {
                                    notReusable.add(convert);
                                }
                                continue;
                            }
                            Expression pushedDownConvert = convert.replaceChildren(Collections.singletonList(oldAttr));
                            // If this branch's input to the convert is itself a multi-typed field, ResolveUnionTypes would resolve the
                            // pushed-down convert into a synthetic field named exactly like the alias we would create here. Having both
                            // in the same branch scope makes the merge's by-name reference ambiguous and it never resolves.
                            // Resolve it once, up front, and expose that field directly so there is no double conversion / name clash.
                            Expression resolved = ResolveUnionTypes.resolveConvertFunction(
                                (ConvertFunction) pushedDownConvert,
                                branchUnionFieldAttributes,
                                context
                            );
                            if (resolved instanceof FieldAttribute resolvedField && resolvedField.synthetic()) {
                                resolvedUnionFields.add(resolvedField);
                                newOutputToConvertFunctions.putIfAbsent(resolvedField.name(), convert);
                            } else {
                                Alias newAlias = new Alias(
                                    oldAttr.source(),
                                    convertedName, // oldAttrName$$converted_to$$targetType
                                    pushedDownConvert,
                                    null, // generate a new id
                                    true // this'll be used to Project the synthetic attributes out when finishing analysis
                                );
                                newAliases.add(newAlias);
                                newOutputToConvertFunctions.putIfAbsent(convertedName, convert);
                            }
                            outputChanged = true;
                        }
                    }
                }
                newChildren.add(maybePushDownConvertFunctionsToChild(child, newAliases, resolvedUnionFields));
            }

            alreadyPushedDown.forEach((convert, attr) -> {
                if (notReusable.contains(convert) == false) {
                    convertFunctionsToAttributes.putIfAbsent(convert, attr);
                }
            });

            // Populate convertFunctionsToAttributes. The values of convertFunctionsToAttributes are the new ReferenceAttributes
            // in the new UnionAll outputs created for the updated unionAll output after pushing down the conversion functions.
            return outputChanged
                ? rebuildUnionAll(unionAll, newChildren, newOutputToConvertFunctions, convertFunctionsToAttributes)
                : unionAll;
        }

        /**
         * Whether {@code existing}, a column of {@code branch}'s output, was produced by {@code convert} applied to the branch column
         * named {@code inputName}: either an {@link Alias} of the pushed-down conversion, or a synthetic multi-typed field whose
         * per-type conversions all use it. The input is matched by name rather than by attribute, because a later pass can see the
         * branch column already replaced, e.g. by a null filler when its type conflicts with the other branches.
         */
        private static boolean isSameConversion(LogicalPlan branch, Attribute existing, AbstractConvertFunction convert, String inputName) {
            if (existing instanceof FieldAttribute existingField && existingField.field() instanceof UnionTypeEsField unionTypeEsField) {
                Collection<Expression> conversions = unionTypeEsField.getConversionExpressions();
                return conversions.isEmpty() == false && conversions.stream().allMatch(e -> isConversionOf(e, convert, inputName));
            }
            return branch.forEachDownMayReturnEarly((plan, breakEarly) -> {
                if (plan instanceof Eval eval) {
                    for (Alias alias : eval.fields()) {
                        if (alias.id().equals(existing.id()) && isConversionOf(alias.child(), convert, inputName)) {
                            breakEarly.set(true);
                            return;
                        }
                    }
                }
            });
        }

        /**
         * Whether {@code expression} is {@code convert}, with the same function and parameters, applied to an attribute named
         * {@code inputName}.
         */
        private static boolean isConversionOf(Expression expression, AbstractConvertFunction convert, String inputName) {
            return expression instanceof AbstractConvertFunction existing
                && existing.field() instanceof Attribute input
                && input.name().equals(inputName)
                && convert.replaceChildren(Collections.singletonList(input)).equals(existing);
        }

        /**
         * Collect all conversion functions in the plan that convert the unionAll outputs to a different type,
         * the keys are the name of the old/existing attributes in the unionAll output, the values are all the conversion functions.
         * Preserve encounter order for each field's conversions because it determines the synthetic column order in the branches and union.
         * <p>
         * Walks <em>upward</em> from the {@code UnionAll} using a pre-built child→parent map (identity-keyed),
         * visiting only nodes on the direct path from the {@code UnionAll} to the root. Stops after visiting
         * the first {@link Aggregate}: grouping keys preserve their identifiers through an aggregation, so a
         * conversion sitting above the aggregation would falsely match a union output attribute by name and id
         * even though it reads aggregate output rather than a union branch column. The sibling rule
         * {@link ResolveUnionTypes} carries the same guard via its {@code isAfterAggregate} flag.
         * <p>
         * Expressions inside the {@code Aggregate} itself (e.g. aggregate arguments) are collected before the
         * walk stops — those DO reference union branch columns and are valid to push down.
         *
         * @param unionAll   the original {@code UnionAll} instance (identity key in {@code parentOf})
         * @param parentOf   child→parent map built from the original plan with {@link IdentityHashMap}
         */
        private static Map<String, Set<AbstractConvertFunction>> collectConvertFunctions(
            UnionAll unionAll,
            Map<LogicalPlan, LogicalPlan> parentOf
        ) {
            Map<String, Set<AbstractConvertFunction>> convertFunctions = new HashMap<>();
            Set<String> alwaysNullInDedup = new HashSet<>();
            LogicalPlan current = parentOf.get(unionAll);
            while (current != null) {
                current.forEachExpression(AbstractConvertFunction.class, f -> {
                    if (f.field() instanceof Attribute attr && alwaysNullInDedup.contains(attr.name()) == false) {
                        // get the attribute from the UnionAll output by name and id
                        unionAll.output()
                            .stream()
                            .filter(a -> a.name().equals(attr.name()) && a.id() == attr.id())
                            .findFirst()
                            .ifPresent(unionAllAttr -> convertFunctions.computeIfAbsent(attr.name(), k -> new LinkedHashSet<>()).add(f));
                    }
                });
                if (current instanceof Aggregate) {
                    // Parent plans see aggregate output, not union branch columns, even when a grouping key
                    // preserves the same name and id. Stop here, as ResolveUnionTypes does for its isAfterAggregate guard.
                    break;
                }
                if (current instanceof Dedup dedup) {
                    // DEDUP doesn't compare a column that is always null, so a conversion above it must not read its values below it
                    dedup.output().stream().filter(Attribute::isAlwaysNull).forEach(a -> alwaysNullInDedup.add(a.name()));
                }
                current = parentOf.get(current);
            }
            return convertFunctions;
        }

        /**
         * Push down the conversion functions into the child plan. Single-type inputs are converted by adding an Eval with the new
         * aliases on top of the child plan, where every conversion input is available: they are all drawn from the branch's output.
         * Multi-typed inputs were already resolved to synthetic union-type fields (see {@link #maybePushDownConvertFunctions}) which
         * are instead injected into the branch's {@link EsRelation}, and carried through the branch's projections by
         * {@link #carryOverSyntheticAttributesThroughProjects}.
         */
        private static LogicalPlan maybePushDownConvertFunctionsToChild(
            LogicalPlan child,
            List<Alias> aliases,
            List<FieldAttribute> resolvedUnionFields
        ) {
            LogicalPlan branch = resolvedUnionFields.isEmpty()
                ? child
                : ResolveUnionTypes.addGeneratedFieldsToEsRelations(child, resolvedUnionFields);
            return aliases.isEmpty() ? branch : new Eval(child.source(), branch, aliases);
        }

        /**
         * Rebuild the UnionAll with the new children and the new output after pushing down the conversion functions,
         * and populate convertFunctionsToAttributes with the mapping between conversion functions and the
         * new ReferenceAttributes in the new UnionAll output.
         */
        private static LogicalPlan rebuildUnionAll(
            UnionAll unionAll,
            List<LogicalPlan> newChildren,
            Map<String, AbstractConvertFunction> newOutputToConvertFunctions,
            Map<AbstractConvertFunction, Attribute> convertFunctionsToAttributes
        ) {
            // Each converted column follows the column it was converted from, in the order the conversions were pushed down. A
            // branch that lacks the converted-from column lacks the converted columns too, and contributes nulls to them.
            Map<String, List<String>> convertedNamesBySource = new HashMap<>();
            for (LogicalPlan child : newChildren) {
                for (Attribute attr : child.output()) {
                    AbstractConvertFunction convert = newOutputToConvertFunctions.get(attr.name());
                    if (convert != null && convert.field() instanceof Attribute converted) {
                        List<String> names = convertedNamesBySource.computeIfAbsent(converted.name(), k -> new ArrayList<>());
                        if (names.contains(attr.name()) == false) {
                            names.add(attr.name());
                        }
                    }
                }
            }
            List<Attribute> newOutput = new ArrayList<>(unionAll.output().size() + newOutputToConvertFunctions.size());
            for (Attribute oldAttr : unionAll.output()) {
                newOutput.add(oldAttr); // keep the old UnionAll output unchanged
                for (String convertedName : convertedNamesBySource.getOrDefault(oldAttr.name(), List.of())) {
                    AbstractConvertFunction convert = newOutputToConvertFunctions.get(convertedName);
                    ReferenceAttribute newAttr = new ReferenceAttribute(
                        convert.source(),
                        null,
                        convertedName,
                        convert.dataType(),
                        convert.nullable(),
                        null,
                        true
                    );
                    newOutput.add(newAttr);
                    convertFunctionsToAttributes.putIfAbsent(convert, newAttr);
                }
            }
            return unionAll.replaceSubPlansAndOutput(newChildren, newOutput);
        }

        /**
         * Carry synthetic {@code $$<field>$converted_to$<type>} attributes through {@link Project} nodes that were resolved before those
         * attributes existed (typically {@code KEEP}, {@code RENAME}, or {@code DROP}), without widening a {@link MergePlan} branch that
         * does not already own them. Callers start at the root with {@code null}. Conversions that belong on a merge are added to both its
         * output and its branch projections by {@link #rebuildUnionAll} before this method runs.
         * <p>
         * Conversion inside a nested union stays on that union:
         * <pre>{@code
         * FROM
         *   (FROM
         *      (ROW client_ip = "172.21.0.5"),
         *      (ROW client_ip = "172.21.3.15")
         *    | EVAL client_ip = client_ip::ip),
         *   (ROW client_ip = TO_IP("172.21.2.162"))
         * }</pre>
         * The inner {@code ::ip} produces {@code $$client_ip$converted_to$ip} on the inner {@link UnionAll}. A {@link Project} that is a
         * direct child of the outer merge must not append that column: the outer output is only {@code client_ip}.
         * <p>
         * Conversion above nested unions must still pass through {@code KEEP}:
         * <pre>{@code
         * FROM
         *   (FROM (ROW client_ip = "a"), (ROW client_ip = "b") | KEEP client_ip ),
         *   (ROW client_ip = "c")
         * | EVAL client_ip = client_ip::ip
         * }</pre>
         * {@link #rebuildUnionAll} adds {@code $$client_ip$converted_to$ip} to the outer {@link UnionAll}. The {@code KEEP}
         * {@link Project} is a direct child of the outer merge, but the name is already in that merge's output, so it is allowed
         * through.
         * <p>
         * When {@code preserveResolvingProject} is true ({@code LOAD_ALL}), appended synthetics use {@link Project#withProjections} so a
         * {@link ResolvingProject} keeps its original KEEP/DROP/RENAME command.
         */
        private static LogicalPlan carryOverSyntheticAttributesThroughProjects(
            LogicalPlan plan,
            @Nullable Set<String> mergeOutputNames,
            boolean preserveResolvingProject
        ) {
            Set<String> childMergeOutputNames = plan instanceof MergePlan ? plan.outputSet().names() : null;
            List<LogicalPlan> children = null;
            for (int i = 0; i < plan.children().size(); i++) {
                LogicalPlan child = plan.children().get(i);
                LogicalPlan updated = carryOverSyntheticAttributesThroughProjects(child, childMergeOutputNames, preserveResolvingProject);
                if (child.equals(updated) == false) {
                    if (children == null) {
                        children = new ArrayList<>(plan.children());
                    }
                    children.set(i, updated);
                }
            }
            LogicalPlan result = children == null ? plan : plan.replaceChildren(children);
            if (result instanceof Project project && project.expressionsResolved()) {
                List<NamedExpression> projections = new ArrayList<>(project.projections());
                for (Attribute attr : project.inputSet()) {
                    if (attr.synthetic()
                        && project.outputSet().contains(attr) == false
                        && (mergeOutputNames == null || mergeOutputNames.contains(attr.name()))) {
                        projections.add(attr);
                    }
                }
                if (projections.size() != project.projections().size()) {
                    // LOAD_ALL KEEP/DROP is a ResolvingProject whose original pattern must survive. Default KEEP is a plain Project.
                    return preserveResolvingProject
                        ? project.withProjections(projections)
                        : new Project(project.source(), project.child(), projections);
                }
            }
            return result;
        }

        /**
         * Replace the conversion functions with the corresponding attributes in the UnionAll output
         */
        private static LogicalPlan replaceConvertFunctions(
            LogicalPlan plan,
            Map<AbstractConvertFunction, Attribute> convertFunctionsToAttributes
        ) {
            if (convertFunctionsToAttributes.isEmpty()) {
                return plan;
            }
            // Process each plan node separately so we can gate replacement on whether the synthetic
            // attribute is actually produced by the node's direct children. This prevents replacing a
            // conversion that sits *above* an Aggregate (e.g. EVAL g = TO_STRING(gender) above STATS):
            // the replacement attribute lives in the UnionAll output but is not propagated through the
            // Aggregate output, so replacing above the Aggregate would introduce an unreachable reference.
            //
            // Match by equality, not identity: the same conversion can occur several times in the plan
            // (e.g. twice in one WHERE), while collectConvertFunctions dedupes them into a single pushed-down
            // entry. An occurrence that's left unreplaced would be re-pushed-down on every pass, preventing
            // the Resolution batch from converging.
            return plan.transformUp(LogicalPlan.class, node -> {
                Set<NameId> childOutputIds = node.children()
                    .stream()
                    .flatMap(c -> c.output().stream())
                    .map(Attribute::id)
                    .collect(Collectors.toSet());
                return node.transformExpressionsOnlyUp(AbstractConvertFunction.class, convertFunction -> {
                    if (convertFunction.field() instanceof Attribute attr) {
                        for (Map.Entry<AbstractConvertFunction, Attribute> entry : convertFunctionsToAttributes.entrySet()) {
                            AbstractConvertFunction candidate = entry.getKey();
                            Attribute replacement = entry.getValue();
                            if (candidate.equals(convertFunction)
                                && candidate.field() instanceof Attribute candidateAttr
                                && candidateAttr.id() == attr.id()
                            // Make sure to match by attribute id, as ReferenceAttribute with the same
                            // name but a different id might be considered equal.
                            // Only replace when the replacement attribute flows from a direct child:
                            // it is in the UnionAll output, so it must have been carried to this level.
                                && childOutputIds.contains(replacement.id())) {
                                return replacement;
                            }
                        }
                    }
                    return convertFunction;
                });
            });
        }

        /**
         * Implicitly cast the outputs of the UnionAll branches to the common type, this applies to date and date_nanos types only.
         * The common types are decided from {@code typesFrom}, {@code unionAll} as it was before this pass; see the caller.
         */
        private static LogicalPlan implicitCastingUnionAllOutput(
            UnionAll unionAll,
            UnionAll typesFrom,
            LogicalPlan plan,
            List<Attribute> updatedUnionAllOutput,
            Configuration configuration
        ) {
            // Each branch's columns, by position in the UnionAll output, matched by name.
            List<List<Attribute>> outputs = typesFrom.children()
                .stream()
                .map(child -> MergeBranchAlignment.alignedColumns(typesFrom.output(), child))
                .toList();
            // only do implicit casting for date and date_nanos types for now, to be consistent with queries without subqueries
            List<DataType> commonTypes = commonTypes(outputs);
            // build a map of UnionAll output to a list of LogicalPlan that reference this output
            Map<Attribute, List<LogicalPlan>> outputToPlans = outputToPlans(unionAll, plan, commonTypes);

            // Collect UnsupportedAttributes by column index so that rebuildUnionAllOutput
            // can use them for the UnionAll output, preserving original_types metadata.
            // Also doubles as the common type override: any column in this map has common type UNSUPPORTED.
            Map<Integer, UnsupportedAttribute> unsupportedAttributes = new HashMap<>();

            // Cast each branch's output to the common type
            List<LogicalPlan> newChildren = new ArrayList<>(unionAll.children().size());
            boolean outputChanged = false;
            for (int childIndex = 0; childIndex < unionAll.children().size(); childIndex++) {
                LogicalPlan child = unionAll.children().get(childIndex);
                List<Attribute> columns = outputs.get(childIndex);
                Set<Attribute> produced = new HashSet<>(typesFrom.children().get(childIndex).output());
                List<Alias> newAliases = new ArrayList<>();
                for (int i = 0; i < columns.size(); i++) {
                    Attribute oldOutput = columns.get(i);
                    // A column the branch lacks is aligned as a null fill typed like the UnionAll output column, which follows
                    // whatever this rule makes of the output. It takes part in deciding the common type, as the fill does once
                    // materialized, but there is nothing in the branch to cast.
                    boolean isProduced = produced.contains(oldOutput);
                    Attribute resolved = resolveAttribute(
                        oldOutput,
                        commonTypes.get(i),
                        i,
                        outputs,
                        unionAll,
                        outputToPlans,
                        isProduced ? newAliases : new ArrayList<>(),
                        unsupportedAttributes,
                        configuration
                    );
                    if (resolved != oldOutput) {
                        outputChanged = true;
                    }
                }
                // create a new eval for the casting expressions on top of the branch
                newChildren.add(maybePushDownConvertFunctionsToChild(child, newAliases, List.of()));
            }

            // Update common types: any column with unsupported attributes gets UNSUPPORTED
            unsupportedAttributes.keySet().forEach(i -> commonTypes.set(i, UNSUPPORTED));

            return outputChanged
                ? rebuildUnionAllOutput(unionAll, newChildren, commonTypes, updatedUnionAllOutput, unsupportedAttributes)
                : unionAll;
        }

        /**
         * Build a map of UnionAll output to a list of LogicalPlan that reference this output
         */
        static Map<Attribute, List<LogicalPlan>> outputToPlans(UnionAll unionAll, LogicalPlan plan, List<DataType> commonTypes) {
            if (commonTypes.stream().noneMatch(type -> type == null)) {
                return Map.of();
            }
            Map<NameId, List<Attribute>> unionOutputById = new HashMap<>();
            for (Attribute output : unionAll.output()) {
                unionOutputById.computeIfAbsent(output.id(), k -> new ArrayList<>(1)).add(output);
            }
            Map<Attribute, List<LogicalPlan>> outputToPlans = new HashMap<>();
            plan.forEachDown(p -> {
                if (p instanceof UnionAll == false && p instanceof Project == false) {
                    p.forEachExpression(Attribute.class, attr -> {
                        // get the attribute from the UnionAll output by name and id
                        for (Attribute unionAllAttr : unionOutputById.getOrDefault(attr.id(), List.of())) {
                            if (unionAllAttr.name().equals(attr.name()) && unionAllAttr.id() == attr.id()) {
                                outputToPlans.computeIfAbsent(attr, k -> new ArrayList<>()).add(p);
                                break;
                            }
                        }
                    });
                }
            });
            return outputToPlans;
        }

        private static List<DataType> commonTypes(List<List<Attribute>> outputs) {
            int columnCount = outputs.get(0).size();
            List<DataType> commonTypes = new ArrayList<>(columnCount);
            for (int i = 0; i < columnCount; i++) {
                List<Attribute> column = column(i, outputs);
                boolean nestedAsUnsupported = MergeBranchAlignment.nestedMergesAsUnsupported(column);
                DataType type = mergeType(column.get(0), nestedAsUnsupported);
                for (Attribute attr : column) {
                    type = commonType(type, mergeType(attr, nestedAsUnsupported));
                }
                commonTypes.add(type);
            }
            return commonTypes;
        }

        private static List<Attribute> column(int columnIndex, List<List<Attribute>> outputs) {
            return outputs.stream().map(out -> out.get(columnIndex)).toList();
        }

        /**
         * A nested column merges as an unsupported one beside a column of another type, see
         * {@link MergeBranchAlignment#nestedMergesAsUnsupported}.
         */
        private static DataType mergeType(Attribute attr, boolean nestedAsUnsupported) {
            return nestedAsUnsupported && attr.dataType() == DataType.NESTED ? UNSUPPORTED : MergeBranchAlignment.alignmentDataType(attr);
        }

        private static DataType commonType(DataType t1, DataType t2) {
            if (t1 == null || t2 == null) {
                return null;
            }
            t1 = t1.isCounter() ? t1.noCounter() : t1;
            t2 = t2.isCounter() ? t2.noCounter() : t2;
            if (t1 == t2) {
                return t1;
            }
            if (t1.isDate() && t2.isDate()) {
                return DATE_NANOS;
            }
            return null;
        }

        /**
         * Resolve the attribute to the target type, if target type is null, create:
         * an UnsupportedAttribute if the attribute is referenced in the parent plans (returned directly, causes verification error),
         * a Null alias with keyword type if the attribute is not referenced (returned for child output),
         * with UnsupportedAttribute stored in the side-channel map for the UnionAll output in both cases.
         */
        private static Attribute resolveAttribute(
            Attribute oldAttr,
            DataType targetType,
            int columnIndex,
            List<List<Attribute>> outputs,
            UnionAll unionAll,
            Map<Attribute, List<LogicalPlan>> outputToPlans,
            List<Alias> newAliases,
            Map<Integer, UnsupportedAttribute> unsupportedAttributes,
            Configuration configuration
        ) {
            if (targetType == null) {
                return createUnsupportedOrNull(oldAttr, columnIndex, outputs, unionAll, outputToPlans, newAliases, unsupportedAttributes);
            }

            if (MergeBranchAlignment.alignmentDataType(oldAttr) != oldAttr.dataType()) {
                return oldAttr;
            }

            if (targetType != NULL && oldAttr.dataType() != targetType) {
                var converterFactory = EsqlDataTypeConverter.converterFunctionFactory(targetType);
                if (converterFactory != null) {
                    var converter = converterFactory.apply(oldAttr.source(), oldAttr, configuration);
                    if (converter != null) {
                        Alias alias = new Alias(oldAttr.source(), oldAttr.name(), converter);
                        newAliases.add(alias);
                        return alias.toAttribute();
                    }
                }
            }
            return oldAttr;
        }

        private static Attribute createUnsupportedOrNull(
            Attribute oldAttr,
            int columnIndex,
            List<List<Attribute>> outputs,
            UnionAll unionAll,
            Map<Attribute, List<LogicalPlan>> outputToPlans,
            List<Alias> newAliases,
            Map<Integer, UnsupportedAttribute> unsupportedAttributes
        ) {
            Attribute unionAttr = unionAll.output().get(columnIndex);
            // Create the UnsupportedAttribute once — used in both branches.
            // Its presence in unsupportedAttributes also signals that commonType should be UNSUPPORTED.
            UnsupportedAttribute unsupported = unsupportedAttributes.computeIfAbsent(columnIndex, k -> {
                List<String> dataTypes = collectIncompatibleTypes(k, outputs);
                return new UnsupportedAttribute(
                    oldAttr.source(),
                    oldAttr.name(),
                    new UnsupportedEsField(oldAttr.name(), dataTypes),
                    "Column [" + oldAttr.name() + "] has conflicting data types in subqueries: " + dataTypes,
                    oldAttr.id()
                );
            });

            if (outputToPlans.containsKey(unionAttr)) {
                // Referenced by downstream plans — return UnsupportedAttribute directly (causes verification error)
                newAliases.add(new Alias(oldAttr.source(), oldAttr.name(), unsupported));
                return unsupported;
            } else {
                // Not referenced by downstream plans:
                // Return a null KEYWORD alias for the child output (so child plans work correctly).
                // The UnsupportedAttribute is already stored in the side-channel map above
                // for rebuildUnionAllOutput to use in the UnionAll output, preserving original_types metadata.
                Alias nullAlias = new Alias(oldAttr.source(), oldAttr.name(), new Literal(oldAttr.source(), null, KEYWORD));
                newAliases.add(nullAlias);
                return nullAlias.toAttribute();
            }
        }

        private static List<String> collectIncompatibleTypes(int columnIndex, List<List<Attribute>> outputs) {
            List<String> dataTypes = new ArrayList<>();
            List<Attribute> column = column(columnIndex, outputs);
            boolean nestedAsUnsupported = MergeBranchAlignment.nestedMergesAsUnsupported(column);
            for (Attribute attr : column) {
                if (attr instanceof FieldAttribute fa && fa.field() instanceof TypeConflictedField tcf) {
                    dataTypes.addAll(tcf.types().stream().map(DataType::typeName).toList());
                } else if (nestedAsUnsupported && attr.dataType() == DataType.NESTED) {
                    dataTypes.add(UNSUPPORTED.typeName());
                } else {
                    dataTypes.add(attr.dataType().typeName());
                }
            }
            return dataTypes;
        }

        /**
         * Rebuild the UnionAll with the new children and the new output after implicit casting date and date_nanos types,
         * and populate updatedUnionAllOutput with the list of attributes in the UnionAll output that have been updated.
         */
        private static UnionAll rebuildUnionAllOutput(
            UnionAll unionAll,
            List<LogicalPlan> newChildren,
            List<DataType> commonTypes,
            List<Attribute> updatedUnionAllOutput,
            Map<Integer, UnsupportedAttribute> unsupportedAttributes
        ) {
            // Rebuild the newUnionAll's output to ensure the correct attributes are used
            List<Attribute> oldOutput = unionAll.output();
            List<Attribute> newOutput = new ArrayList<>(oldOutput.size());

            for (int i = 0; i < oldOutput.size(); i++) {
                Attribute oldAttr = oldOutput.get(i);
                DataType commonType = commonTypes.get(i);

                if (oldAttr.dataType() != commonType) {
                    Attribute newAttr;
                    UnsupportedAttribute ua = unsupportedAttributes.get(i);
                    if (commonType == UNSUPPORTED && ua != null) {
                        // Use the UnsupportedAttribute directly so that original_types metadata
                        // is preserved and flows through to the response output.
                        // Keep the id unchanged, otherwise the downstream operators won't recognize the attribute.
                        newAttr = new UnsupportedAttribute(
                            oldAttr.source(),
                            ua.qualifier(),
                            oldAttr.name(),
                            ua.field(),
                            ua.hasCustomMessage() ? ua.unresolvedMessage() : null,
                            oldAttr.id()
                        );
                    } else {
                        // keep the id unchanged, otherwise the downstream operators won't recognize the attribute
                        newAttr = new ReferenceAttribute(
                            oldAttr.source(),
                            null,
                            oldAttr.name(),
                            commonType,
                            oldAttr.nullable(),
                            oldAttr.id(),
                            oldAttr.synthetic()
                        );
                    }
                    newOutput.add(newAttr);
                    updatedUnionAllOutput.add(newAttr);
                } else {
                    newOutput.add(oldAttr);
                }
            }
            return unionAll.replaceSubPlansAndOutput(newChildren, newOutput);
        }

        /**
         * Update the attributes referencing the updated UnionAll output.
         * <p>
         * {@link #collectAliasesNeedingTypeUpdate} only <em>collects</em>: it records {@code aliasOutput.id() →}
         * {@code aliasOutput.withDataType(newType)} so the map value already has the consumer's name and {@link NameId}.
         * That covers {@code RENAME} / {@code EVAL ts = @timestamp} and function aliases whose type follows a widened field
         * ({@code MAX}, {@code BUCKET}, {@code DATE_TRUNC}, \ldots). It does not rewrite the plan. Bottom-up visit order registers
         * {@code x = DATE_TRUNC(..., @timestamp)} before {@code y = DATE_TRUNC(..., x)}.
         * <p>
         * {@link #updateAttributesInExpressions} then replaces each consumer with the mapped attribute. That repairs stale
         * {@link Alias#toAttribute()} snapshots, including {@code KEEP m} after {@code STATS m = MAX(...)} and the grouping-key
         * attribute stored in {@link org.elasticsearch.xpack.esql.plan.logical.Aggregate#aggregates()}.
         * <p>
         * A {@link MergePlan} caches its output outside its branch expressions and assigns that output its own {@link NameId NameIds}.
         * Consequently, neither the inner union output map nor the first expression walk can update it directly.
         * {@link #alignMergeOutputTypes} installs a reconciled type on the merge output only when every child that has the name already
         * has that type for it, preserving the merge output id. A child without it contributes nulls of the merge output's type.
         * <p>
         * Finally, cascade the newly registered output ids through aliases above the merge and run a second expression walk. This updates
         * downstream consumers, including the final projection and response metadata, to the same reconciled types seen by the branches.
         */
        private static LogicalPlan updateAttributesReferencingUpdatedUnionAllOutput(
            LogicalPlan plan,
            List<Attribute> updatedUnionAllOutput
        ) {
            Map<NameId, Attribute> idToUpdatedAttr = new HashMap<>();
            updatedUnionAllOutput.forEach(attr -> idToUpdatedAttr.put(attr.id(), attr));
            // Collect Alias nodes above the UnionAll whose child directly references a changed attribute.
            collectAliasesNeedingTypeUpdate(plan, idToUpdatedAttr);
            LogicalPlan updatedPlan = updateAttributesInExpressions(plan, idToUpdatedAttr);
            // MergePlan cache output under their own ids, so the expression walk above cannot update them.
            LogicalPlan planWithUpdatedMergeOutputs = alignMergeOutputTypes(updatedPlan, idToUpdatedAttr);
            // Those output ids were not in the map during the first walk. Collect them through aliases, then update consumers.
            collectAliasesNeedingTypeUpdate(planWithUpdatedMergeOutputs, idToUpdatedAttr);
            return updateAttributesInExpressions(planWithUpdatedMergeOutputs, idToUpdatedAttr);
        }

        /**
         * Walks the plan and, for each resolved {@link MergePlan}, aligns cached output types with the children.
         */
        private static LogicalPlan alignMergeOutputTypes(LogicalPlan plan, Map<NameId, Attribute> idToUpdatedAttr) {
            List<LogicalPlan> children = plan.children();
            List<LogicalPlan> newChildren = null;
            for (int i = 0; i < children.size(); i++) {
                LogicalPlan updated = alignMergeOutputTypes(children.get(i), idToUpdatedAttr);
                if (updated != children.get(i)) {
                    if (newChildren == null) {
                        newChildren = new ArrayList<>(children);
                    }
                    newChildren.set(i, updated);
                }
            }
            LogicalPlan current = newChildren == null ? plan : plan.replaceChildren(newChildren);
            if (current instanceof MergePlan merge && merge.resolved()) {
                return alignMergeOutputToChildren(merge, idToUpdatedAttr);
            }
            return current;
        }

        /**
         * For each output attribute whose name matches a branch attribute that was widened, installs that type under the output's own id
         * unless the children disagree on that name's type.
         * If every child output for that name is an {@link UnsupportedAttribute}, the merge output is replaced with that unsupported
         * attribute (same id) so a stale supported type is not left on the merge.
         * An {@link UnsupportedAttribute} output is kept: its branch value is a null filler with a different id, not the widened attribute.
         */
        private static MergePlan alignMergeOutputToChildren(MergePlan merge, Map<NameId, Attribute> idToUpdatedAttr) {
            Map<String, Attribute> updatedBranchOutputByName = new HashMap<>();
            for (LogicalPlan child : merge.children()) {
                for (Attribute attr : child.output()) {
                    Attribute updated = idToUpdatedAttr.get(attr.id());
                    if (updated != null) {
                        updatedBranchOutputByName.putIfAbsent(attr.name(), updated);
                    }
                }
            }
            if (updatedBranchOutputByName.isEmpty()) {
                return merge;
            }
            boolean changed = false;
            List<Attribute> updatedOutput = new ArrayList<>(merge.output().size());
            for (Attribute attr : merge.output()) {
                UnsupportedAttribute childUa = unsupportedIfAllChildrenUnsupported(merge, attr.name());
                if (childUa != null) {
                    if (attr instanceof UnsupportedAttribute) {
                        updatedOutput.add(attr);
                        continue;
                    }
                    Attribute updatedMergeOutput = childUa.withId(attr.id());
                    idToUpdatedAttr.put(updatedMergeOutput.id(), updatedMergeOutput);
                    updatedOutput.add(updatedMergeOutput);
                    changed = true;
                    continue;
                }
                Attribute updated = updatedBranchOutputByName.get(attr.name());
                if (updated == null
                    || attr instanceof UnsupportedAttribute
                    || attr.resolved() == false
                    || attr.dataType() == updated.dataType()
                    || childrenDisagreeOnType(merge, attr.name(), idToUpdatedAttr)) {
                    updatedOutput.add(attr);
                    continue;
                }
                Attribute updatedMergeOutput = updated.withId(attr.id());
                idToUpdatedAttr.put(updatedMergeOutput.id(), updatedMergeOutput);
                updatedOutput.add(updatedMergeOutput);
                changed = true;
            }
            return changed ? merge.replaceSubPlansAndOutput(merge.children(), updatedOutput) : merge;
        }

        /**
         * The first child's {@link UnsupportedAttribute} when every child has {@code name} and each is unsupported; otherwise
         * {@code null}. It is {@link UnsupportedAttribute#isAlwaysNull() always null} only if every child's is.
         */
        private static UnsupportedAttribute unsupportedIfAllChildrenUnsupported(MergePlan merge, String name) {
            UnsupportedAttribute first = null;
            boolean alwaysNull = true;
            for (LogicalPlan child : merge.children()) {
                Attribute childAttr = null;
                for (Attribute attr : child.output()) {
                    if (attr.name().equals(name)) {
                        childAttr = attr;
                        break;
                    }
                }
                if (childAttr instanceof UnsupportedAttribute ua) {
                    if (first == null) {
                        first = ua;
                    }
                    alwaysNull &= ua.isAlwaysNull();
                } else {
                    return null;
                }
            }
            return first == null ? null : first.withAlwaysNull(alwaysNull);
        }

        /**
         * {@code true} if a child's attribute named {@code name} is unresolved, or the children's effective types for that name
         * differ. A child without the column is aligned with a null fill typed like the merge's column, so it never disagrees.
         */
        private static boolean childrenDisagreeOnType(MergePlan merge, String name, Map<NameId, Attribute> idToUpdatedAttr) {
            DataType common = null;
            for (LogicalPlan child : merge.children()) {
                Attribute childAttr = null;
                for (Attribute attr : child.output()) {
                    if (attr.name().equals(name)) {
                        childAttr = attr;
                        break;
                    }
                }
                if (childAttr == null) {
                    continue;
                }
                if (childAttr.resolved() == false) {
                    return true;
                }
                Attribute effective = idToUpdatedAttr.getOrDefault(childAttr.id(), childAttr);
                if (common == null) {
                    common = effective.dataType();
                } else if (common != effective.dataType()) {
                    return true;
                }
            }
            return false;
        }

        private static void collectAliasesNeedingTypeUpdate(LogicalPlan plan, Map<NameId, Attribute> idToUpdatedAttr) {
            plan.forEachExpressionUp(Alias.class, alias -> {
                if (alias.child() instanceof Attribute childAttr) {
                    Attribute updatedChild = idToUpdatedAttr.get(childAttr.id());
                    if (updatedChild != null) {
                        Attribute aliasOutput = alias.toAttribute();
                        // An unresolved alias (e.g. a RENAME over a cross-branch-conflicting UnionAll column) yields an
                        // UnresolvedAttribute whose dataType() throws; skip it — there is no type to cascade and the verifier rejects it.
                        if (aliasOutput.resolved()) {
                            idToUpdatedAttr.put(aliasOutput.id(), aliasOutput.withDataType(updatedChild.dataType()));
                        }
                    }
                    return;
                }
                // the alias child can be an expression/function, check each attribute in the expression to see if it has been updated,
                // and if so, update the alias output attribute to the new data type
                if (alias.resolved() == false) {
                    return;
                }
                Attribute aliasOutput = alias.toAttribute();
                if (aliasOutput.resolved() == false) {
                    return;
                }
                Holder<Attribute> substituted = new Holder<>();
                Expression rewritten = alias.child().transformUp(Attribute.class, attr -> {
                    Attribute updated = idToUpdatedAttr.get(attr.id());
                    if (updated != null && attr.resolved() && attr.dataType() != updated.dataType()) {
                        substituted.set(updated);
                        return updated;
                    }
                    return attr;
                });
                if (substituted.get() != null
                    && rewritten.resolved()
                    && rewritten.dataType() != aliasOutput.dataType()
                    && rewritten.dataType() == substituted.get().dataType()) {
                    idToUpdatedAttr.put(aliasOutput.id(), aliasOutput.withDataType(rewritten.dataType()));
                }
            });
        }

        private static LogicalPlan updateAttributesInExpressions(LogicalPlan plan, Map<NameId, Attribute> idToUpdatedAttr) {
            return plan.transformExpressionsUp(Attribute.class, expr -> {
                Attribute updated = idToUpdatedAttr.get(expr.id());
                return (updated != null && expr.resolved() && expr.dataType() != updated.dataType()) ? updated : expr;
            });
        }
    }

    /**
     * Prune branches of a UnionAll that resolve to empty subqueries.
     * For example, given the following plan, the index resolution of 'remote:missingIndex' is EMPTY_SUBQUERY:
     * <pre>
     * UnionAll[[]]
     * |_EsRelation[test][...]
     * |_Subquery[]
     * | \_UnresolvedRelation[remote:missingIndex]
     * \_Subquery[]
     *   \_EsRelation[sample_data][...]
     * </pre>
     *
     * The branch with EMPTY_SUBQUERY index resolution is pruned in the plan after the rule is applied:
     * <pre>
     * UnionAll[[]]
     * |_EsRelation[test][...]
     * \_Subquery[]
     *   \_EsRelation[sample_data][...]
     * </pre>
     */
    private static class PruneEmptyUnionAllBranch extends ParameterizedAnalyzerRule<UnionAll, AnalyzerContext> {

        @Override
        protected LogicalPlan rule(UnionAll unionAll, AnalyzerContext context) {
            // Delegate to UnionAll#pruneEmptyBranches — BranchPlan overrides it to preserve
            // its named-subqueries map so this rule works correctly when an EMPTY_SUBQUERY
            // branch lives next to a CPS shadow inside a BranchPlan.
            Map<IndexPattern, IndexResolution> indexResolutions = context.indexResolution();
            return unionAll.pruneEmptyBranches(child -> resolvesToEmptySubquery(child, indexResolutions));
        }

        private static boolean resolvesToEmptySubquery(LogicalPlan branch, Map<IndexPattern, IndexResolution> indexResolutions) {
            Holder<Boolean> isEmpty = new Holder<>(Boolean.FALSE);
            branch.forEachUp(UnresolvedRelation.class, ur -> {
                IndexResolution resolution = indexResolutions.get(ur.indexPattern());
                if (resolution == IndexResolution.EMPTY_SUBQUERY) {
                    isEmpty.set(Boolean.TRUE);
                }
            });
            return isEmpty.get();
        }
    }

    /**
     * Carry over synthetic attributes that are present in a {@link Project}'s input set but missing from its
     * projections, by appending them to the projection list. Used by the union-types resolution rules to
     * propagate newly introduced synthetic {@code $$<field>$converted_to$<type>} attributes (from either
     * multi-typed {@link EsRelation} fields or {@link UnionAll} branches) through intermediate
     * {@link Project} nodes that were resolved before the synthetic existed (typically those produced by
     * {@code RENAME}, {@code KEEP}, or {@code DROP}). Without this, downstream references inserted above
     * the {@link Project} would have no binding and the optimizer's plan consistency check would later
     * fail with missing references.
     *
     * <p>Used by {@code ResolveUnionTypes} for multi-typed EsRelation fields. {@code ResolveUnionTypesInUnionAll} uses a merge-aware
     * overload that also gates synthetics against the enclosing {@link MergePlan} output.
     */
    private static LogicalPlan carryOverSyntheticAttributesThroughProjects(LogicalPlan plan, boolean preserveResolvingProject) {
        return carryOverSyntheticAttributesThroughProjects(plan, Attribute::synthetic, preserveResolvingProject);
    }

    /**
     * As {@link #carryOverSyntheticAttributesThroughProjects(LogicalPlan, boolean)}, but carrying over only the synthetic attributes
     * that {@code carried} accepts.
     */
    private static LogicalPlan carryOverSyntheticAttributesThroughProjects(
        LogicalPlan plan,
        Predicate<Attribute> carried,
        boolean preserveResolvingProject
    ) {
        // The right side of an IndependentSubqueryJoin is a separate query: synthetics of the main query are not its to carry.
        return plan.transformUpSkipBranch(IndependentSubqueryJoin::isSubqueryBranch, node -> {
            if (node instanceof Project == false) {
                return node;
            }
            Project p = (Project) node;
            // Skip Projects whose projections are not yet resolved (e.g. an unexpanded KEEP wildcard sitting above a still-unresolved
            // union-typed field reference). Their output cannot be computed yet — calling p.output() would throw UnresolvedException.
            // Such Projects are revisited in a later analyzer iteration once they resolve.
            if (p.expressionsResolved() == false) {
                return p;
            }
            List<Attribute> syntheticAttributesToCarryOver = new ArrayList<>();
            for (Attribute attr : p.inputSet()) {
                if (attr.synthetic() && carried.test(attr) && p.outputSet().contains(attr) == false) {
                    syntheticAttributesToCarryOver.add(attr);
                }
            }
            if (syntheticAttributesToCarryOver.isEmpty()) {
                return p;
            }
            List<NamedExpression> newProjections = new ArrayList<>(p.projections());
            newProjections.addAll(syntheticAttributesToCarryOver);
            // LOAD_ALL KEEP/DROP is a ResolvingProject whose original pattern must survive. Default KEEP is a plain Project.
            return preserveResolvingProject ? p.withProjections(newProjections) : new Project(p.source(), p.child(), newProjections);
        });
    }
}
