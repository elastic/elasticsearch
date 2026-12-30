/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.query.LuceneQueryEvaluator;
import org.elasticsearch.compute.lucene.query.LuceneQueryEvaluator.ShardConfig;
import org.elasticsearch.compute.lucene.query.LuceneQueryExpressionEvaluator;
import org.elasticsearch.compute.lucene.query.LuceneQueryScoreEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisPlanVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.PostOptimizationPlanVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.PostOptimizationVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.RewriteableAware;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.TypeResolutions;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.AbstractConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedChildSearchVerifier;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.BinaryLogic;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.ParameterizedQuery;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.querydsl.query.TranslationAwareExpressionQuery;
import org.elasticsearch.xpack.esql.score.ExpressionScoreMapper;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.DEFAULT;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isNotNull;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isString;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;
import static org.elasticsearch.xpack.esql.expression.Foldables.TypeResolutionValidator.forPostOptimizationValidation;
import static org.elasticsearch.xpack.esql.expression.Foldables.TypeResolutionValidator.forPreOptimizationValidation;
import static org.elasticsearch.xpack.esql.expression.Foldables.resolveTypeQuery;

/**
 * Base class for full-text functions that use ES queries to match documents.
 * These functions needs to be pushed down to Lucene queries to be executed - there’s no Evaluator for them, but depend on
 * {@link org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer} to rewrite them into Lucene queries.
 */
public abstract class FullTextFunction extends Function
    implements
        TranslationAware,
        PostAnalysisPlanVerificationAware,
        EvaluatorMapper,
        ExpressionScoreMapper,
        PostOptimizationVerificationAware,
        RewriteableAware,
        PostOptimizationPlanVerificationAware {

    public static final TransportVersion ESQL_OPTIONS_FOR_SEARCH_FUNCTIONS = TransportVersion.fromName("esql_options_for_search_functions");

    // TODO: This message omits HIGHLIGHT, which supports MATCH, MATCH_PHRASE, QSTR, and KQL (see
    // HighlightQueryBuilders#verifyQueryStructure). We cannot simply append it because KNN also shares this message but
    // remains unsupported in HIGHLIGHT, and many tests assert the exact wording.
    private static final String UNSUPPORTED_LOCATION_FAILURE =
        "[{}] {} is only supported in WHERE and STATS commands or in EVAL within score(.) function";

    private final Expression query;
    private final QueryBuilder queryBuilder;

    protected FullTextFunction(Source source, Expression query, List<Expression> children, QueryBuilder queryBuilder) {
        super(source, children);
        this.query = query;
        this.queryBuilder = queryBuilder;
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    @Override
    protected final TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }

        return resolveParams();
    }

    /**
     * Resolves the type for the function parameters, as part of the type resolution for the function
     *
     * @return type resolution for the function parameters
     */
    protected TypeResolution resolveParams() {
        return resolveQuery(DEFAULT);
    }

    /**
     * Resolves the type for the query parameter, as part of the type resolution for the function
     *
     * @return type resolution for the query parameter
     */
    protected TypeResolution resolveQuery(TypeResolutions.ParamOrdinal queryOrdinal) {
        TypeResolution result = isString(query(), sourceText(), queryOrdinal).and(isNotNull(query(), sourceText(), queryOrdinal));
        if (result.unresolved()) {
            return result;
        }
        result = resolveTypeQuery(query(), sourceText(), forPreOptimizationValidation(query()));
        if (result.equals(TypeResolution.TYPE_RESOLVED) == false) {
            return result;
        }
        return TypeResolution.TYPE_RESOLVED;
    }

    public Expression query() {
        return query;
    }

    @Override
    public Nullability nullable() {
        return Nullability.FALSE;
    }

    /**
     * Used to differentiate error messages between functions and operators
     *
     * @return function type for error messages
     */
    public String functionType() {
        return "function";
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), query, System.identityHashCode(queryBuilder));
    }

    @Override
    public boolean equals(Object obj) {
        if (false == super.equals(obj)) {
            return false;
        }

        // Compare query builders using identity because that's how they are compared during query rewriting
        FullTextFunction other = (FullTextFunction) obj;
        return queryBuilder == other.queryBuilder && Objects.equals(query, other.query);
    }

    @Override
    public Translatable translatable(LucenePushdownPredicates pushdownPredicates) {
        return Translatable.YES;
    }

    @Override
    public Query asQuery(LucenePushdownPredicates pushdownPredicates, TranslatorHandler handler) {
        return queryBuilder != null ? new TranslationAwareExpressionQuery(source(), queryBuilder) : translate(pushdownPredicates, handler);
    }

    @Override
    public QueryBuilder queryBuilder() {
        return queryBuilder;
    }

    protected abstract Query translate(LucenePushdownPredicates pushdownPredicates, TranslatorHandler handler);

    @Override
    public BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification() {
        return (plan, failures) -> {
            checkFullTextQueryFunctions(plan, failures);
            checkRuntimeSearchAfterFuse(plan, failures);
        };
    }

    /**
     * Rejects a runtime search of the rows {@code FUSE} returns. {@code FUSE} replaces the metadata {@code _score} with
     * a fused score that a later search does not add to, so the search would only filter the rows, and a {@code KNN}
     * with no similarity threshold would do nothing at all. Whether a search should add to a fused score is undecided:
     * a runtime match adds a whole number per term, which would swamp the small scores of a rank-based fusion.
     * <p>
     * The score is the problem whatever column is searched, so the rule goes by the position of the search and not by
     * the column it reads. {@code HIGHLIGHT} is left alone: it marks matches up in the rows it is given and neither
     * filters nor scores them. The functions without runtime search are already rejected after {@code FUSE} by
     * {@link #checkCommandsBeforeExpression}.
     */
    private void checkRuntimeSearchAfterFuse(LogicalPlan plan, Failures failures) {
        if (isRuntimeSearch() == false || plan instanceof Highlight || isInCurrentNode(plan, this) == false) {
            return;
        }
        // FUSE is replaced when the plan is analyzed, this is the command that is left to tell it was there
        if (IndependentSubqueryJoin.anyMatchInMainScope(plan, p -> p instanceof FuseScoreEval)) {
            failures.add(fail(this, "[{}] {} cannot be used after FUSE. Search before FUSE instead.", functionName(), functionType()));
        }
    }

    public boolean isRuntimeSearch() {
        return false;
    }

    /**
     * Whether this function can search an expression at all, as opposed to {@link #isRuntimeSearch()}, which says
     * whether the call in hand does. A function that cannot has no alternative to offer when it is rejected for
     * needing the index, so error messages naming that restriction only qualify it for functions that can.
     */
    public abstract boolean supportsRuntimeSearch();

    /**
     * Checks full text query functions for invalid usage.
     *
     * @param plan root plan to check
     * @param failures failures found
     */
    private static void checkFullTextQueryFunctions(LogicalPlan plan, Failures failures) {
        if (plan instanceof Filter f) {
            checkFullTextFunctionsInFilter(f, failures, false);
        } else if (plan instanceof Aggregate agg) {
            checkFullTextFunctionsInAggs(agg, failures);
        } else if (plan instanceof LookupJoin lookupJoin) {
            checkFullTextQueryFunctionForCondition(plan, failures, lookupJoin.config().joinOnConditions(), true, true);
        } else if (plan instanceof Highlight highlight) {
            checkFullTextFunctionsInHighlight(plan, highlight, failures);
        } else {
            List<FullTextFunction> scoredFTFs = new ArrayList<>();
            plan.forEachExpression(Score.class, scoreFunction -> {
                checkScoreFunction(plan, failures, scoreFunction);
                plan.forEachExpression(FullTextFunction.class, scoredFTFs::add);
            });
            // The body of a NESTED_ANY searches the child documents of the parents it reads, wherever it is.
            plan.forEachExpression(
                AbstractNestedPredicate.class,
                predicate -> predicate.body().forEachDown(FullTextFunction.class, scoredFTFs::add)
            );
            failFullTextFunctionsOutside(plan, failures, scoredFTFs);
        }
    }

    private static void checkFullTextFunctionsInHighlight(LogicalPlan plan, Highlight highlight, Failures failures) {
        List<FullTextFunction> allowedFTFs = new ArrayList<>();
        if (highlight.query() != null) {
            highlight.query().forEachDown(FullTextFunction.class, allowedFTFs::add);
        }
        failFullTextFunctionsOutside(plan, failures, allowedFTFs);
    }

    private static void failFullTextFunctionsOutside(LogicalPlan plan, Failures failures, List<FullTextFunction> allowedFTFs) {
        plan.forEachExpression(FullTextFunction.class, ftf -> {
            if (allowedFTFs.remove(ftf) == false) {
                failures.add(fail(ftf, UNSUPPORTED_LOCATION_FAILURE, ftf.functionName(), ftf.functionType()));
            }
        });
    }

    private static void checkFullTextFunctionsInFilter(Filter filter, Failures failures, boolean checkFullTextFunctionsAboveSubqueries) {
        Expression condition = filter.condition();
        checkFullTextQueryFunctionForCondition(filter, failures, condition, false, checkFullTextFunctionsAboveSubqueries);
    }

    private static void checkFullTextQueryFunctionForCondition(
        LogicalPlan plan,
        Failures failures,
        Expression condition,
        boolean isLookupJoinOnCondition,
        boolean checkFullTextFunctionsAboveSubqueries
    ) {
        if (condition == null) {
            return;
        }
        if (condition instanceof Score) {
            failures.add(fail(condition, "[SCORE] function can't be used in WHERE or LOOKUP JOIN ON conditions"));
        }
        // A NESTED_ANY body searches the child documents of each row the predicate reads, so where a search of the index may
        // run, and what may wrap it, only constrains the searches outside it.
        Expression outsideNestedAny = condition.transformDown(AbstractNestedPredicate.class, predicate -> Literal.TRUE);
        // If the full text functions are used in WHERE command, defer the check to full text function's children commands to
        // post optimization plan verification, after the candidate predicates are pushed down into subqueries,
        // as the predicate can be pushed down into subqueries.
        // However, if the plan is a LookupJoin, don't skip the check if there is a subquery in children plans,
        // because join is not pushed down into subqueries yet.
        boolean checkCommandsBeforeExpression = isLookupJoinOnCondition
            || checkFullTextFunctionsAboveSubqueries
            || hasFilterPushdownTarget(plan) == false;
        if (checkCommandsBeforeExpression) {
            if (isLookupJoinOnCondition == false) {
                List.of(QueryString.class, Kql.class).forEach(functionClass -> {
                    // Check for limitations of QSTR and KQL function.
                    checkCommandsBeforeExpression(
                        plan,
                        plan,
                        outsideNestedAny,
                        functionClass,
                        lp -> (lp instanceof Filter
                            || lp instanceof OrderBy
                            || lp instanceof EsRelation
                            || lp instanceof ParameterizedQuery
                            || lp instanceof Sample),
                        fullTextFunction -> "[" + fullTextFunction.functionName() + "] " + fullTextFunction.functionType(),
                        failures
                    );
                });
            }

            Set<Aggregate> inlineStatsAggregates = inlineStatsAggregates(plan);
            checkCommandsBeforeExpression(
                plan,
                plan,
                outsideNestedAny,
                FullTextFunction.class,
                lp -> readsLuceneDocuments(lp, inlineStatsAggregates)
                    && (lp instanceof MvExpand == false)
                    && (lp instanceof Highlight == false)
                    // A filter right above CHANGE_POINT must name it. The TopN of its surrogate plan below it would be reported as
                    // SORT and LIMIT, which the user did not write.
                    && (lp instanceof ChangePoint == false),
                m -> "[" + m.functionName() + "] " + m.functionType(),
                failures
            );
        }
        checkFullTextFunctionsParents(outsideNestedAny, failures);
    }

    /**
     * Collect the Aggregate nodes that belong to an INLINE STATS. Unlike a plain STATS, INLINE STATS keeps every input
     * row (it is the sub-query side of a left join), so it does not block pushing the full-text function down to Lucene.
     * <p>
     * The two walks below cover the two shapes INLINE STATS takes: this verifier runs once on the
     * analyzed plan, which always contains InlineStats, and again on the optimized plan, where SubstituteSurrogatePlans
     * has replaced every InlineStats with an InlineJoin.
     * <p>
     * On the InlineJoin side, look anywhere in the right-hand subtree rather than just at its root: an aggregate
     * expression (e.g. MAX(id) + 1) leaves the Aggregate wrapped in a Project/Eval once ReplaceAggregateAggExpressionWithEval
     * has run. Restricting the walk to right() keeps unrelated aggregates on the left branch (a preceding STATS) failing,
     * and nothing else can appear there because stubSource() cuts the aggregate's input down to a StubRelation.
     */
    private static Set<Aggregate> inlineStatsAggregates(LogicalPlan plan) {
        Set<Aggregate> inlineStatsAggregates = Collections.newSetFromMap(new IdentityHashMap<>());
        plan.forEachDown(InlineStats.class, is -> inlineStatsAggregates.add(is.aggregate()));
        plan.forEachDown(InlineJoin.class, ij -> ij.right().forEachDown(Aggregate.class, inlineStatsAggregates::add));
        return inlineStatsAggregates;
    }

    /**
     * Whether the rows a command emits are still the Lucene documents they were read from, on the node that holds them.
     * The commands rejected here cut the plan off from the shards: what follows them runs on the coordinator, on rows that
     * no longer carry a document reference, so a Lucene query cannot be evaluated against them.
     */
    private static boolean readsLuceneDocuments(LogicalPlan lp, Set<Aggregate> inlineStatsAggregates) {
        return (lp instanceof Limit == false)
            && (lp instanceof Aggregate == false || inlineStatsAggregates.contains(lp))
            && (lp instanceof MergePlan == false)
            && (lp instanceof LimitBy == false)
            && (lp instanceof TopNBy == false)
            && (lp instanceof Dedup == false)
            && (lp instanceof TopN == false)
            // these return a row per metric or time series, built from the documents
            && (lp instanceof MetricsInfo == false)
            && (lp instanceof TsInfo == false)
            // the rows of an EQL source are built on the coordinator from the EQL response
            && (lp instanceof EqlRelation == false);
    }

    /**
     * Whether a command only runs on the coordinator, like {@code CHANGE_POINT} or an {@code ENRICH} in coordinator mode, taking
     * what follows it there too. {@code INLINE STATS} is not such a command, the rows it adds its results to stay on the shards.
     * Its aggregation is left to {@link #readsLuceneDocuments}, that tells it from the one of a {@code STATS}.
     */
    private static boolean executesOnCoordinator(LogicalPlan lp) {
        if (lp instanceof Aggregate || lp instanceof InlineStats || lp instanceof InlineJoin) {
            return false;
        }
        return lp instanceof ExecutesOn executesOn && executesOn.executesOn() == ExecutesOn.ExecuteLocation.COORDINATOR;
    }

    private static void checkScoreFunction(LogicalPlan plan, Failures failures, Score scoreFunction) {
        checkCommandsBeforeExpression(
            plan,
            plan,
            scoreFunction.canonical(),
            Score.class,
            lp -> (lp instanceof Limit == false) && (lp instanceof Aggregate == false),
            m -> "[" + m.functionName() + "] function",
            failures
        );
    }

    private static void checkFullTextFunctionsInAggs(Aggregate agg, Failures failures) {
        agg.groupings().forEach(exp -> {
            exp.forEachDown(e -> {
                if (e instanceof FullTextFunction ftf) {
                    failures.add(
                        fail(ftf, "[{}] {} is only supported in WHERE and STATS commands", ftf.functionName(), ftf.functionType())
                    );
                }
            });
        });
        checkFullTextFunctionsInAggFilters(agg, failures, true);
    }

    /**
     * Checks that the full-text functions in the {@code WHERE} filters of the aggregate functions of a {@code STATS} can be
     * evaluated. Such a filter is evaluated by the aggregation itself, against the Lucene document of each row, so it requires
     * the aggregation to run where the documents are. This is not the case after a command like {@code LIMIT} or another
     * {@code STATS}, where the aggregation runs on the coordinator and the query fails instead of returning results.
     * <p>
     * The commands that only stop a {@code WHERE} from being pushed to Lucene, like {@code MV_EXPAND} or {@code EVAL} before
     * {@code QSTR}, are not rejected here because the filter of an aggregate function doesn't need to be pushed down.
     * <p>
     * This runs on the analyzed plan, to fail early, and again on the optimized plan, which has the final say: the optimizer
     * turns a filter shared by every aggregate function into a {@code WHERE} that it can push into the branches of a
     * {@code FORK} or into subqueries, it replaces a column with the indexed field it is an alias of, making the search of a
     * column one of the index, and it expands commands like {@code CHANGE_POINT} to the ones that implement them.
     *
     * @param analyzed whether this is the analyzed plan. Only there, {@code QSTR} and {@code KQL} are rejected over a source
     *                 that is not an index, as the optimizer may replace an index with local data. The commands below a
     *                 {@code FORK} or subqueries are left for the optimized plan.
     */
    private static void checkFullTextFunctionsInAggFilters(Aggregate agg, Failures failures, boolean analyzed) {
        List<Expression> filters = new ArrayList<>();
        for (NamedExpression aggregate : agg.aggregates()) {
            // the analyzed plan wraps a filtered aggregate function, the optimized one stores the filter in the function
            aggregate.forEachDown(FilteredExpression.class, fe -> filters.add(fe.filter()));
            aggregate.forEachDown(AggregateFunction.class, af -> {
                if (af.hasFilter()) {
                    filters.add(af.filter());
                }
            });
        }
        if (filters.isEmpty()) {
            return;
        }
        LogicalPlan input = agg.child();
        Set<Aggregate> inlineStatsAggregates = inlineStatsAggregates(input);
        boolean checkCommands = analyzed == false || input.anyMatch(p -> p instanceof MergePlan) == false;
        for (Expression filter : filters) {
            if (checkCommands) {
                checkCommandsBeforeExpression(
                    agg,
                    input,
                    filter,
                    FullTextFunction.class,
                    // A filter shared by all the aggregate functions becomes a WHERE that the optimizer can push below a command
                    // that runs on the coordinator, like a LOOKUP JOIN or an ENRICH in that mode: the optimized plan tells.
                    lp -> readsLuceneDocuments(lp, inlineStatsAggregates) && (analyzed || executesOnCoordinator(lp) == false),
                    m -> "[" + m.functionName() + "] " + m.functionType(),
                    failures
                );
            }
            if (analyzed) {
                for (Class<? extends FullTextFunction> functionClass : List.of(QueryString.class, Kql.class)) {
                    // These search the whole index instead of a field, so there is no field to tell them it is missing.
                    checkCommandsBeforeExpression(
                        agg,
                        input,
                        filter,
                        functionClass,
                        lp -> lp instanceof LeafPlan == false || lp instanceof EsRelation,
                        m -> "[" + m.functionName() + "] " + m.functionType(),
                        failures
                    );
                }
            }
        }
    }

    /**
     * Checks all commands that exist before a specific type satisfy conditions.
     *
     * @param plan plan that contains the condition
     * @param commands plan holding the commands to check: {@code plan} itself, or its input when {@code plan} is not
     *                 to be checked against {@code commandCheck}
     * @param condition condition to check
     * @param typeToken type to check for. When a type is found in the condition, all plans before the root plan are checked
     * @param commandCheck check to perform on each command that precedes the plan that contains the typeToken
     * @param typeErrorMsgProvider provider for the type name in the error message
     * @param failures failures to add errors to
     * @param <E> class of the type to look for
     */
    private static <E extends Expression> void checkCommandsBeforeExpression(
        LogicalPlan plan,
        LogicalPlan commands,
        Expression condition,
        Class<E> typeToken,
        Predicate<LogicalPlan> commandCheck,
        java.util.function.Function<E, String> typeErrorMsgProvider,
        Failures failures
    ) {
        Set<String> inheritedSourceTexts = new HashSet<>();
        plan.forEachDown(UnionAll.class, unionAll -> inheritedSourceTexts.add(unionAll.sourceText()));
        // A filter pushed into a UnionAll branch is checked independently after optimization, when its ancestor
        // UnionAll is no longer visible from this subtree. Such a filter inherits the UnionAll branch source.
        inheritedSourceTexts.add(plan.sourceText());
        condition.forEachDown(typeToken, exp -> {
            // A runtime search is evaluated row by row over the values already in the page (see RuntimeSearch) instead
            // of querying a Lucene index, so it doesn't need a shard context or push-down to a data node.
            if (exp instanceof FullTextFunction ftf && ftf.isRuntimeSearch()) {
                return;
            }
            IndependentSubqueryJoin.forEachDownInMainScope(commands, LogicalPlan.class, lp -> {
                if (commandCheck.test(lp) == false) {
                    if (lp instanceof ExternalRelation externalRelation) {
                        // Federated sources are never Lucene-backed, so functions gated to Lucene-only relations (e.g. KQL/QSTR)
                        // fail here regardless of position. Name the actual limitation instead of the generic positional
                        // message below, which reads like the function is misplaced rather than unsupported on this source.
                        failures.add(
                            fail(
                                plan,
                                "{} is not supported on federated data sources [{}]; it requires an index. Use "
                                    + "MATCH(field, \"term\") for full-text search on non-indexed data.",
                                typeErrorMsgProvider.apply(exp),
                                externalRelation.datasetName() != null ? externalRelation.datasetName() : lp.sourceText()
                            )
                        );
                        return;
                    }
                    String sourceText = lp.sourceText();
                    String errorMessage;
                    if (lp instanceof TopN) {
                        // TopN is the optimized SORT + LIMIT. Its source is the SORT command, so the first
                        // token would be "SORT", which is misleading: SORT alone is allowed before full-text.
                        errorMessage = "SORT and LIMIT";
                    } else if (lp instanceof SubqueryJoin subqueryJoin) {
                        // The first token, LEFT or INNER, doesn't name the command.
                        errorMessage = subqueryJoin.config().type().joinName() + " JOIN";
                    } else if (inheritedSourceTexts.contains(sourceText)) {
                        // UnionAll and analyzer-generated nodes around it can inherit the complete multi-source FROM clause. Report that
                        // clause instead of its misleading first token.
                        errorMessage = sourceText.length() > Node.TO_STRING_MAX_WIDTH
                            ? sourceText.substring(0, Node.TO_STRING_MAX_WIDTH) + "..."
                            : sourceText;
                    } else {
                        errorMessage = sourceText.strip().split("\\s+")[0].toUpperCase(Locale.ROOT);
                    }
                    // Name the reason for functions that could have searched an expression instead, since for them the
                    // restriction is not about the command at all. For the rest there is no alternative to point at.
                    String qualifier = exp instanceof FullTextFunction ftf && ftf.supportsRuntimeSearch()
                        ? " when it targets an indexed field"
                        : "";
                    failures.add(fail(plan, "{} cannot be used after {}{}", typeErrorMsgProvider.apply(exp), errorMessage, qualifier));
                }
            });
        });
    }

    /**
     * Checks parents of a full text function to ensure they are allowed
     * @param condition condition that contains the full text function
     * @param failures failures to add errors to
     */
    private static void checkFullTextFunctionsParents(Expression condition, Failures failures) {
        forEachFullTextFunctionParent(condition, (ftf, parent) -> {
            if ((parent instanceof FullTextFunction == false)
                && (parent instanceof BinaryLogic == false)
                && (parent instanceof EsqlBinaryComparison == false)
                && (parent instanceof Not == false)) {
                failures.add(
                    fail(
                        condition,
                        "Invalid condition [{}]. [{}] {} can't be used with {}",
                        condition.sourceText(),
                        ftf.functionName(),
                        ftf.functionType(),
                        ((Function) parent).functionName()
                    )
                );
            }
        });
    }

    /**
     * Executes the action on every parent of a FullTextFunction in the condition if it is found
     *
     * @param action the action to execute for each parent of a FullTextFunction
     */
    private static FullTextFunction forEachFullTextFunctionParent(Expression condition, BiConsumer<FullTextFunction, Expression> action) {
        if (condition instanceof FullTextFunction ftf) {
            return ftf;
        }
        for (Expression child : condition.children()) {
            FullTextFunction foundMatchingChild = forEachFullTextFunctionParent(child, action);
            if (foundMatchingChild != null) {
                action.accept(foundMatchingChild, condition);
                return foundMatchingChild;
            }
        }
        return null;
    }

    /**
     * The {@code analysisRegistry} is only available in the post-analysis pass; the post-optimization re-run passes
     * {@code null}, so registry-backed checks must be skipped when it is absent.
     */
    protected void fieldVerifier(
        LogicalPlan plan,
        FullTextFunction function,
        Expression field,
        @Nullable AnalysisRegistry analysisRegistry,
        Failures failures
    ) {
        // Only run the check if the current node contains the full-text function
        // This is to avoid running the check multiple times in the same plan
        // Field can be null when the field does not exist in the mapping
        if (isInCurrentNode(plan, function) == false || ((field instanceof Literal literal) && literal.value() == null)) {
            return;
        }
        // Accept null as a field
        if (Expressions.isGuaranteedNull(field)) {
            return;
        }
        var searched = resolveSearchedColumn(plan, field);
        if (searched.subqueryJoin() != null) {
            // As for a LOOKUP JOIN field below, HIGHLIGHT analyzes the values of each row and doesn't search an index.
            if (plan instanceof Highlight == false) {
                failures.add(
                    fail(
                        field,
                        "[{}] {} cannot operate on [{}], supplied by a JOIN on a subquery [{}]",
                        function.functionName(),
                        function.functionType(),
                        field.sourceText(),
                        searched.subqueryJoin().sourceText()
                    )
                );
            }
            return;
        }
        var fieldAttribute = searched.field();
        if (fieldAttribute == null) {
            if (function.isRuntimeSearch()) {
                return;
            }
            // TODO: Can be removed. QSTR and KQL are the only functions with no runtime support, but they do not reach this method.
            plan.forEachExpression(function.getClass(), m -> {
                if (function.children().contains(field) && hasSubqueryInChildrenPlans(plan) == false) {
                    String fieldName = field.sourceText().isEmpty() && field instanceof Attribute attr ? attr.name() : field.sourceText();
                    String federatedSourceClause = isFieldFromFederatedSource(plan, field)
                        ? " (the source is a federated data source, not an index)"
                        : "";
                    failures.add(
                        fail(
                            field,
                            "[{}] {} cannot operate on [{}], which is not a field from an index mapping{}",
                            m.functionName(),
                            m.functionType(),
                            fieldName,
                            federatedSourceClause
                        )
                    );
                }
            });
        } else {
            if (plan instanceof Join && plan instanceof InlineJoin == false) {
                // Full Text Functions are allowed in LOOKUP JOIN ON conditions
                // We are only running this code for the node containing the Full Text Function
                // So if it is a Lookup Join we know the function is in the join on condition
                // When LogicalVerifier checks the plan, LookupJoin becomes Join.
                return;
            }
            // Full-text functions inside a HIGHLIGHT query expression are used to define highlighting
            // terms, not as Lucene filter predicates, so the LOOKUP JOIN restriction does not apply here.
            if (plan instanceof Highlight) {
                return;
            }
            // A Lucene query runs on the document each row was read from, which is the parent of an expanded child. The field is
            // resolved through renames, which the optimizer removes, turning a search of the alias into one of the child.
            if (NestedExpand.isExpandedChild(plan, fieldAttribute)) {
                Failure failure = NestedChildSearchVerifier.failure(plan, function, field, fieldAttribute);
                if (failure != null) {
                    failures.add(failure);
                    return;
                }
            }
            // Fields from the right-hand side of a LOOKUP JOIN are not in the main index. A Lucene query on them
            // runs against the main index shards and silently matches nothing.
            // Traverse the plan to find the EsRelation outputting the field
            plan.forEachDown(p -> {
                if (p instanceof EsRelation esRelation && esRelation.indexMode() == IndexMode.LOOKUP) {
                    // Check if this EsRelation supplies the field
                    if (esRelation.outputSet().contains(fieldAttribute)) {
                        failures.add(
                            fail(
                                field,
                                "[{}] {} cannot operate on [{}], supplied by an index [{}] in non-STANDARD mode [{}]",
                                function.functionName(),
                                function.functionType(),
                                field.sourceText(),
                                esRelation.indexPattern(),
                                esRelation.indexMode()
                            )
                        );
                    }
                }
            });
        }
    }

    /**
     * Returns {@code plan} as a {@link Join} when it adds {@code column} from a query of its own: a {@code JOIN} on a subquery,
     * or the {@link HashJoin} the optimizer replaces it with, whose build side is that query. A PromQL vector match is a
     * {@link HashJoin} too, but its build side is an operand of the same expression, so the labels it adds are searched as the
     * operand outputs them. Returns {@code null} otherwise.
     */
    @Nullable
    private static Join subqueryJoinSupplying(LogicalPlan plan, Attribute column) {
        Join join;
        List<Attribute> subqueryColumns;
        if (plan instanceof SubqueryJoin subqueryJoin) {
            join = subqueryJoin;
            subqueryColumns = subqueryJoin.rightOutputFields();
        } else if (plan instanceof HashJoin hashJoin && hashJoin.buildSideIsSeparateQuery()) {
            join = hashJoin;
            subqueryColumns = hashJoin.addedFields();
        } else {
            return null;
        }
        return subqueryColumns.stream().anyMatch(subqueryColumn -> subqueryColumn.id().equals(column.id())) ? join : null;
    }

    final void verifyExpandedChildReachable(LogicalPlan plan, Expression field, Failures failures) {
        if (plan instanceof Filter == false || isRuntimeSearch() || isInCurrentNode(plan, this) == false) {
            return;
        }
        FieldAttribute child = resolveSearchedColumn(plan, field).field();
        if (child != null) {
            NestedChildSearchVerifier.verifyReachable(plan, this, field, child, failures);
        }
    }

    /**
     * Where the column that a full-text function searches comes from: a {@code field} of an index the query reads, or the
     * {@code subqueryJoin} whose subquery supplies it. Neither is set when the column is computed.
     */
    private record SearchedColumn(@Nullable FieldAttribute field, @Nullable Join subqueryJoin) {}

    /**
     * Resolves the given field expression to a {@link SearchedColumn} (either a {@link FieldAttribute} or the supplying subquery
     * {@link Join}) by following rename alias chains through {@link Project} nodes in the plan. A column that a {@code JOIN} on a
     * subquery outputs from its subquery holds the subquery's result, not a field of the indices the main query reads, so the chain
     * ends at that join.
     */
    private SearchedColumn resolveSearchedColumn(LogicalPlan plan, Expression field) {
        FieldAttribute fa = fieldAsFieldAttribute(field);
        if (fa != null) {
            return new SearchedColumn(fa, null);
        }

        Expression fieldExpression = field;
        if (fieldExpression instanceof AbstractConvertFunction convertFunction) {
            fieldExpression = convertFunction.field();
        }
        if (fieldExpression instanceof Attribute == false) {
            return new SearchedColumn(null, null);
        }
        // A conversion that changes how the values match, like TO_TEXT of a keyword, searches the converted values of each row.
        boolean searchesConvertedValues = field instanceof AbstractConvertFunction convert
            && isUnsafeAnalysisConversion(convert.dataType(), convert.field());

        Holder<Attribute> current = new Holder<>((Attribute) fieldExpression);
        Holder<FieldAttribute> resolved = new Holder<>();
        Holder<Join> subqueryJoin = new Holder<>();
        plan.forEachDownMayReturnEarly((p, breakEarly) -> {
            Join suppliedBy = subqueryJoinSupplying(p, current.get());
            if (suppliedBy != null) {
                if (searchesConvertedValues == false) {
                    subqueryJoin.set(suppliedBy);
                }
                breakEarly.set(true);
                return;
            }
            // FILLNULL keeps the id of a column it fills until the optimizer expands it, but the column is no longer the field below.
            if (p instanceof FillNull fillNull && fillNull.fills(current.get())) {
                breakEarly.set(true);
                return;
            }
            if (p instanceof Project project) {
                for (NamedExpression ne : project.projections()) {
                    if (ne instanceof Alias alias && alias.toAttribute().id().equals(current.get().id())) {
                        FieldAttribute candidate = fieldAsFieldAttribute(alias.child());
                        if (candidate != null) {
                            resolved.set(candidate);
                            breakEarly.set(true);
                        } else if (alias.child() instanceof Attribute next) {
                            current.set(next);
                        } else {
                            breakEarly.set(true);
                        }
                        return;
                    }
                }
            }

            // MergePlan's own output exposes ReferenceAttributes, so to reach the underlying
            // FieldAttribute we look inside each branch's output and match by name.
            if (p instanceof MergePlan mergePlan) {
                String currentName = current.get().name();
                // resolve when current field is part of the merge output
                boolean inMergeOutput = mergePlan.output().stream().anyMatch(a -> a.id().equals(current.get().id()));
                if (inMergeOutput == false) {
                    breakEarly.set(true);
                    return;
                }

                // Every branch must contain this field, or a column that a JOIN on a subquery adds, not just one. The column of the
                // last branch decides.
                FieldAttribute candidate = null;
                Join candidateJoin = null;
                for (LogicalPlan branch : mergePlan.children()) {
                    Attribute match = branch.output().stream().filter(a -> a.name().equals(currentName)).findFirst().orElse(null);
                    candidate = match instanceof FieldAttribute fieldAttribute ? fieldAttribute : null;
                    candidateJoin = match == null || candidate != null ? null : joinSupplying(branch, match);
                    if (candidate == null && candidateJoin == null) {
                        break;
                    }
                }
                if (candidate != null) {
                    resolved.set(candidate);
                } else if (candidateJoin != null && searchesConvertedValues == false) {
                    subqueryJoin.set(candidateJoin);
                }
                breakEarly.set(true);
                return;
            }

            // Resolve the underlying FieldAttribute by stepping through MvExpand
            // from its `expanded` output back to its `target`.
            if (p instanceof MvExpand mvExpand && mvExpand.expanded().id().equals(current.get().id())) {
                FieldAttribute candidate = fieldAsFieldAttribute(mvExpand.target());
                if (candidate != null) {
                    resolved.set(candidate);
                    breakEarly.set(true);
                } else if (mvExpand.target() instanceof Attribute next) {
                    current.set(next);
                } else {
                    breakEarly.set(true);
                }
                return;
            }

        });
        return new SearchedColumn(resolved.get(), subqueryJoin.get());
    }

    /**
     * The join in {@code plan} that adds {@code column} from a query of its own, or {@code null} if none does or a {@code FILLNULL}
     * fills the column after the join.
     */
    @Nullable
    private static Join joinSupplying(LogicalPlan plan, Attribute column) {
        Holder<Join> join = new Holder<>();
        plan.forEachDownMayReturnEarly((p, breakEarly) -> {
            if (p instanceof FillNull fillNull && fillNull.fills(column)) {
                breakEarly.set(true);
            } else {
                Join suppliedBy = subqueryJoinSupplying(p, column);
                if (suppliedBy != null) {
                    join.set(suppliedBy);
                    breakEarly.set(true);
                }
            }
        });
        return join.get();
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts = toEvaluator.shardContexts();
        if (shardContexts.isEmpty()) {
            return new NoDocumentsEvaluator.Factory(functionName(), false);
        }
        return new LuceneQueryExpressionEvaluator.Factory(toShardConfigs(shardContexts));
    }

    /**
     * Stands for the Lucene query of a full-text function on a node that has no shards to run it against. The verifier
     * rejects the queries that take rows away from their documents before such a function, so this only gets to run when
     * there are no rows either: the source of the query turned out to be empty while planning, e.g. for
     * {@code WHERE x IN (FROM ...)} when the subquery returns nothing. It fails on any row it is given.
     *
     * @param scores whether it stands for the scores of the query, or for whether the rows match it
     */
    private record NoDocumentsEvaluator(String functionName, boolean scores, DriverContext context) implements ExpressionEvaluator {
        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(NoDocumentsEvaluator.class);

        @Override
        public Block eval(Page page) {
            if (page.getPositionCount() > 0) {
                throw new IllegalStateException("[" + functionName + "] requires the documents of an index, but this node has no shards");
            }
            return scores
                ? context.blockFactory().newConstantDoubleBlockWith(0.0, 0)
                : context.blockFactory().newConstantBooleanBlockWith(false, 0);
        }

        @Override
        public void close() {}

        @Override
        public long baseRamBytesUsed() {
            return BASE_RAM_BYTES_USED;
        }

        @Override
        public String toString() {
            return "NoDocuments[" + functionName + "]";
        }

        record Factory(String functionName, boolean scores) implements ExpressionEvaluator.Factory {
            @Override
            public ExpressionEvaluator get(DriverContext context) {
                return new NoDocumentsEvaluator(functionName, scores, context);
            }

            @Override
            public String toString() {
                return "NoDocuments[" + functionName + "]";
            }
        }
    }

    /**
     * Returns the query builder to be used when the function cannot be pushed down to Lucene, but uses a
     * {@link LuceneQueryEvaluator} instead
     *
     * @return the query builder to be used in the {@link LuceneQueryEvaluator}
     */
    protected QueryBuilder evaluatorQueryBuilder() {
        QueryBuilder builder = queryBuilder();
        if (builder != null) {
            return builder;
        }
        // Coordinator-side query-builder rewrite is skipped for runtime search (see requiresQueryBuilderRewrite).
        // A data node can find the field pushable once its shards resolve it, without a rewritten QueryBuilder attached to the
        // expression, so build it here when needed.
        assert isRuntimeSearch() == false : "runtime search must not use LuceneQueryEvaluator";
        return asQuery(LucenePushdownPredicates.DEFAULT, TranslatorHandler.TRANSLATOR_HANDLER).toQueryBuilder();
    }

    @Override
    public ExpressionEvaluator.Factory toScorer(ToScorer toScorer) {
        IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts = toScorer.shardContexts();
        if (shardContexts.isEmpty()) {
            return new NoDocumentsEvaluator.Factory(functionName(), true);
        }
        return new LuceneQueryScoreEvaluator.Factory(toShardConfigs(shardContexts));
    }

    @Override
    public boolean contributesToScore() {
        // Runtime search is evaluated per row rather than through a Lucene query, and does not contribute to the
        // score (yet).
        return isRuntimeSearch() == false;
    }

    /**
     * Whether {@code expression} holds a search that adds to {@code _score}. A filter adds its searches' scores after
     * it has filtered, so a predicate on {@code _score} has to run after that to see them. The searches in the body of a
     * {@code NESTED_ANY} add nothing.
     */
    public static boolean containsScoringSearch(Expression expression) {
        if (expression instanceof AbstractNestedPredicate) {
            return false;
        }
        if (expression instanceof FullTextFunction ftf && ftf.contributesToScore()) {
            return true;
        }
        for (Expression child : expression.children()) {
            if (containsScoringSearch(child)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Inside an {@code OR} or {@code NOT}, rewrites a {@code _score} that is ANDed with searches to {@code _score} plus
     * their scores, which the filter would otherwise add only after it has run. Takes a top level conjunct and no
     * {@code searches}, which it collects from each {@code AND} on the way down.
     */
    public static Expression withBranchScores(Expression expression, List<Expression> searches, Configuration configuration) {
        if (expression.anyMatch(MetadataAttribute::isScoreAttribute) == false) {
            return expression;
        }
        if (MetadataAttribute.isScoreAttribute(expression)) {
            return searches.isEmpty()
                ? expression
                : new Add(expression.source(), expression, new Score(expression.source(), Predicates.combineAnd(searches)), configuration);
        }
        if (expression instanceof And and) {
            // Each side of an AND sees the searches of the other side
            List<Expression> searchesForLeft = includingSearchesOf(and.right(), searches);
            List<Expression> searchesForRight = includingSearchesOf(and.left(), searches);
            Expression left = withBranchScores(and.left(), searchesForLeft, configuration);
            Expression right = withBranchScores(and.right(), searchesForRight, configuration);
            return new And(and.source(), left, right);
        }
        return expression.replaceChildrenSameSize(
            expression.children().stream().map(child -> withBranchScores(child, searches, configuration)).toList()
        );
    }

    private static List<Expression> includingSearchesOf(Expression sibling, List<Expression> searches) {
        return containsScoringSearch(sibling) ? CollectionUtils.combine(searches, sibling) : searches;
    }

    private IndexedByShardId<ShardConfig> toShardConfigs(IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> contexts) {
        return contexts.map(sc -> new ShardConfig(sc.toEvaluatorQuery(evaluatorQueryBuilder()), sc.searcher()));
    }

    // TODO: this should likely be replaced by calls to FieldAttribute#fieldName; the UnionTypeEsField case looks
    // wrong if `fieldAttribute` is a subfield, e.g. `parent.child` - EsField#getName will just return `child`.
    protected String getNameFromFieldAttribute(FieldAttribute fieldAttribute) {
        String fieldName = fieldAttribute.name();
        if (fieldAttribute.field() instanceof UnionTypeEsField unionTypeEsField) {
            // If we have multiple field types, we allow the query to be done, but get the underlying field name
            fieldName = unionTypeEsField.getName();
        }
        return fieldName;
    }

    protected FieldAttribute fieldAsFieldAttribute(Expression field) {
        Expression fieldExpression = field;
        // Field may be converted to other data type (field_name :: data_type), so we need to check the original field
        if (fieldExpression instanceof AbstractConvertFunction convertFunction) {
            fieldExpression = convertFunction.field();
        }

        if (fieldExpression instanceof FieldAttribute == false) {
            return null;
        }

        FieldAttribute fieldAttribute = (FieldAttribute) fieldExpression;

        if (isUnsafeAnalysisConversion(field.dataType(), fieldAttribute)) {
            return null;
        }

        return fieldAttribute;
    }

    /**
     * Whether wrapping {@code converted} in a conversion to {@code targetType} (TEXT via {@code TO_TEXT},
     * KEYWORD via {@code TO_STRING}, or DENSE_VECTOR via {@code TO_DENSE_VECTOR}) changes its matching semantics from what a Lucene
     * pushdown on the raw field would do. Only TEXT, KEYWORD and DENSE_VECTOR targets can differ this way
     * (analyzed vs. exact matching for TEXT/KEYWORD, DENSE_VECTOR supports very different kinds of operations), so any other
     * target is treated as safe without further checks. For these targets, safe (a no-op) only when the
     * field is already {@code targetType} everywhere it's mapped; unsafe for an ordinary field of a different type,
     * or a union-typed field whose per-branch conversions aren't uniformly a {@code targetType} - covering both
     * {@link UnionTypeEsField} representations (the modern {@code CompactMultiTypeEsField} and the legacy
     * {@code MultiTypeEsField}, the  latter still produced by cross-cluster searches against a remote cluster whose
     * minimum transport version predates {@code compact_multi_type_es_field}). Only a field can be union-typed, so any other
     * expression is safe when it already is {@code targetType}.
     */
    private static boolean isUnsafeAnalysisConversion(DataType targetType, Expression converted) {
        if (targetType != TEXT && targetType != KEYWORD && targetType != DENSE_VECTOR) {
            return false;
        }
        if (converted.dataType() != targetType) {
            return true;
        }
        return converted instanceof FieldAttribute fieldAttribute
            && fieldAttribute.field() instanceof UnionTypeEsField unionTypeEsField
            && unionTypeEsField.getConversionExpressions()
                .stream()
                .anyMatch(e -> e instanceof AbstractConvertFunction convertFunction && convertFunction.field().dataType() != targetType);
    }

    @Override
    public void postOptimizationVerification(Failures failures) {
        resolveTypeQuery(query(), sourceText(), forPostOptimizationValidation(query(), failures));
    }

    @Override
    public BiConsumer<LogicalPlan, Failures> postOptimizationPlanVerification() {
        // Check plan again after filters/predicates are pushed down into subqueries.
        // Apply this check to filters only, as only filters are pushed down into subqueries for now.
        // checkFullTextQueryFunctions is not re-applied as not all the checks are necessary for subqueries,
        // LookupJoin becomes Join after logical planner, so the checks to LookupJoin in checkFullTextQueryFunctions
        // does not apply after logical planner. Also limit is pushed down further(below Join) by PushDownAndCombineLimits,
        // the check for LookupJoin or the score function may fail at LogicalVerifier.
        return (logicalPlan, failures) -> {
            if (logicalPlan instanceof Aggregate agg) {
                // the filters left in the aggregate functions are the ones the aggregation evaluates
                checkFullTextFunctionsInAggFilters(agg, failures, false);
            }
            // Checked here and not on the analyzed plan, where a renamed column hides the field the optimizer then searches.
            if (isRuntimeSearch() == false
                && isInScoreInCurrentNode(logicalPlan, this)
                && IndependentSubqueryJoin.anyMatchInMainScope(logicalPlan, p -> p instanceof EqlRelation)) {
                failures.add(
                    fail(
                        this,
                        "[{}] {} cannot be used after EQL{}",
                        functionName(),
                        functionType(),
                        supportsRuntimeSearch() ? " when it targets an indexed field" : ""
                    )
                );
            }
            if (logicalPlan instanceof Filter f) {
                checkFullTextFunctionsInFilter(f, failures, true);
                // After optimization, if a coordinator-executed join still sits anywhere beneath this filter
                // (not just as a direct child), the push-down optimizer could not move the filter to the data
                // nodes. An index-backed search requires a Lucene shard context that the coordinator does not have;
                // a runtime search scans the values already in the page, so it runs there just as well. This check
                // sees the final answer from isRuntimeSearch(), running after push-down has settled it. A join in an IN
                // subquery doesn't count, that runs on its own.
                if (isRuntimeSearch() == false
                    && IndependentSubqueryJoin.anyMatchInMainScope(
                        f,
                        p -> p instanceof Join join && join.executesOn() == ExecutesOn.ExecuteLocation.COORDINATOR
                    )) {
                    failures.add(
                        fail(
                            this,
                            "[{}] {} cannot be used in a WHERE clause that references both data-side and lookup-side "
                                + "fields after LOOKUP JOIN _coordinator:",
                            functionName(),
                            functionType()
                        )
                    );
                }
                // The same goes for an ENRICH that runs on the coordinator, e.g. when the filter also needs the fields it adds.
                // This is also where the filter shared by all the aggregate functions of a STATS ends up. An ENRICH in an IN
                // subquery doesn't count, that runs on its own.
                if (isRuntimeSearch() == false
                    && IndependentSubqueryJoin.anyMatchInMainScope(
                        f,
                        p -> p instanceof Enrich enrich && enrich.executesOn() == ExecutesOn.ExecuteLocation.COORDINATOR
                    )) {
                    failures.add(
                        fail(
                            this,
                            "[{}] {} cannot be used in a filter that stays after ENRICH _coordinator:, it would search the index on "
                                + "the coordinator",
                            functionName(),
                            functionType()
                        )
                    );
                }
            }
        };
    }

    @Override
    public boolean requiresQueryBuilderRewrite() {
        return false == isRuntimeSearch();
    }

    /**
     * Check if the full-text function exists only in the current node (not in child nodes)
     */
    private static boolean isInCurrentNode(LogicalPlan plan, FullTextFunction function) {
        return plan.expressions().stream().anyMatch(e -> e.anyMatch(c -> c == function));
    }

    private static boolean isInScoreInCurrentNode(LogicalPlan plan, FullTextFunction function) {
        return plan.expressions().stream().anyMatch(e -> e.anyMatch(s -> s instanceof Score score && score.anyMatch(c -> c == function)));
    }

    /**
     * Checks if there is a subquery in the children plans.
     */
    private static boolean hasSubqueryInChildrenPlans(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof UnionAll);
    }

    private static boolean hasFilterPushdownTarget(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof UnionAll || p instanceof Highlight);
    }

    /**
     * Whether {@code field} originates - possibly through one or more {@code RENAME}/{@code Project} aliases -
     * from an output attribute of an {@link ExternalRelation} in {@code plan}, i.e. the field is backed by a
     * federated (non-Lucene) data source rather than a genuinely unmapped/computed expression on a real index.
     * <p>
     * This is only reachable for {@link MatchPhrase} and {@link org.elasticsearch.xpack.esql.expression.function.vector.Knn}
     * - the {@link SingleFieldFullTextFunction}s whose {@link #isRuntimeSearch()} is {@code false}; {@link Match} returns
     * from {@link #fieldVerifier} before this is ever called.
     * <p>
     * Only {@code RENAME}/{@code Project} chains are followed here; {@code MV_EXPAND} and {@code FORK} are deliberately
     * not chased. For {@code MatchPhrase}/{@code Knn}, both commands are already unconditionally rejected by the
     * general position check in {@link #checkCommandsBeforeExpression} - neither function overrides
     * {@link #isRuntimeSearch()}, so no exemption applies to either. A query that reaches this method through an
     * intervening {@code MV_EXPAND} or {@code FORK} is therefore already guaranteed to fail on that unrelated,
     * always-present error; chasing through them would only cosmetically enrich an already-doomed second message,
     * never change whether the query is accepted. {@code RENAME} is different: it's allowed to precede these
     * functions, so it's the only chain that determines whether the sole failure message correctly names the
     * federation limitation on an otherwise-valid query.
     */
    private static boolean isFieldFromFederatedSource(LogicalPlan plan, Expression field) {
        Expression fieldExpression = field;
        if (fieldExpression instanceof AbstractConvertFunction convertFunction) {
            fieldExpression = convertFunction.field();
        }
        if (fieldExpression instanceof Attribute == false) {
            return false;
        }

        AttributeMap.Builder<Attribute> aliases = AttributeMap.builder();
        List<ExternalRelation> externalRelations = new ArrayList<>();
        plan.forEachDown(p -> {
            if (p instanceof ExternalRelation externalRelation) {
                externalRelations.add(externalRelation);
            } else if (p instanceof Project project) {
                for (NamedExpression ne : project.projections()) {
                    // Projections are just aliases for attributes, so casting is safe.
                    aliases.put(ne.toAttribute(), (Attribute) Alias.unwrap(ne));
                }
            }
        });

        Attribute resolved = aliases.build().resolve(fieldExpression, (Attribute) fieldExpression);
        return externalRelations.stream().anyMatch(er -> er.output().stream().anyMatch(a -> a.id().equals(resolved.id())));
    }
}
