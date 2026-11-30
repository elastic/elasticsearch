/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Kql;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Score;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.OptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Moves the filter that {@link PushFiltersToSource} could not hand to Lucene into the source, so the whole {@code WHERE} of a source
 * runs inside it: what {@link PushFiltersToSource} translated is the source's Lucene query, which the pass reads as its native leaf,
 * and the rest is evaluated on the docs that query matches, one batch at a time. The source reads the columns the filter needs for
 * the docs of the batch, evaluates the expression and passes on only the docs that pass. This says nothing about how Lucene scans the
 * shard.
 * <p>
 * The filter moves when it is directly above the source, or above an {@code EVAL} directly above the source. In the second case the
 * definitions of the columns the {@code EVAL} computes are put in place of those columns in the filter the source evaluates, and the
 * {@code EVAL} stays above the source to compute its columns for the docs that pass.
 * <p>
 * The source must be able to take it: no sort, limit, scores, tags or time series, and every column the filter reads must be one the
 * source can load the way a field extraction would. A full-text function runs through its Lucene evaluator, on the docs of the batch,
 * where its field is indexed. What it refuses, and why:
 * <ul>
 *     <li>a sort, tags or a time series, which a source that runs a pass does not do;</li>
 *     <li>a limit already in the source: it counts the docs the query matches, before the filter after it;</li>
 *     <li>scores: a source that runs a pass does not compute them;</li>
 *     <li>{@code NESTED_ANY}: it runs over the child docs of each parent, which a pass over the parents does not read;</li>
 *     <li>a full-text function that searches the values of a row rather than the index, or a field that is not indexed: there is
 *     no index query to run for the docs of the batch;</li>
 *     <li>{@code KNN} and {@code SCORE}: {@code KNN} keeps the nearest docs of the whole shard and {@code SCORE} reads scores, and
 *     neither is decided one batch at a time;</li>
 *     <li>a field some indices may not map, and the {@code _unmapped_fields} column: field extraction reads them with one walk over
 *     {@code _source} shared by every such field it loads, which the pass, loading one field at a time, does not set up;</li>
 *     <li>{@code _class} and {@code _name}: the relation answers them, and there is no field to load;</li>
 *     <li>a function the field load computes, such as {@code FIELD_EXTRACT}: without the pass the loader computes it, with its own
 *     nulls and warnings, so it stays on that path;</li>
 *     <li>a column of an unsupported or internal type, which has no values to load.</li>
 * </ul>
 */
public final class PushResidualToSourcePass extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    FilterExec,
    LocalPhysicalOptimizerContext> {
    private static final Set<DataType> UNLOADABLE_TYPES = EnumSet.of(
        DataType.UNSUPPORTED,
        DataType.NULL,
        DataType.DOC_DATA_TYPE,
        DataType.TSID_DATA_TYPE,
        DataType.TIME_SERIES_METADATA_DATA_TYPE,
        DataType.PARTIAL_AGG
    );

    /**
     * Bottom up, so a filter right above the source moves before a filter above an {@code EVAL} on top of it is looked at: that one
     * can then move too.
     */
    public PushResidualToSourcePass() {
        super(OptimizerRules.TransformDirection.UP);
    }

    @Override
    protected PhysicalPlan rule(FilterExec filter, LocalPhysicalOptimizerContext context) {
        if (context.configuration().pragmas().sourcePass() == false) {
            return filter;
        }
        if (filter.child() instanceof EsQueryExec source && canTake(source, filter, filter.condition(), context)) {
            return withResidual(source, filter.condition());
        }
        if (filter.child() instanceof EvalExec eval && eval.child() instanceof EsQueryExec source) {
            Expression condition = inlineComputedColumns(filter.condition(), eval);
            if (canTake(source, filter, condition, context)) {
                return eval.replaceChild(withResidual(source, condition));
            }
        }
        return filter;
    }

    private static EsQueryExec withResidual(EsQueryExec source, Expression condition) {
        return source.withResidualFilter(
            source.residualFilter() == null ? condition : Predicates.combineAnd(List.of(source.residualFilter(), condition))
        );
    }

    /**
     * {@code condition} with each column {@code eval} computes replaced by its definition, so it reads only the columns below the
     * {@code EVAL}. A definition can read a column an earlier one of the same {@code EVAL} computes, which is replaced in turn.
     */
    static Expression inlineComputedColumns(Expression condition, EvalExec eval) {
        AttributeMap.Builder<Expression> definitions = AttributeMap.builder();
        for (Alias alias : eval.fields()) {
            AttributeMap<Expression> earlier = definitions.build();
            Expression definition = alias.child().transformUp(Attribute.class, a -> earlier.resolve(a, a));
            definitions.put(alias.toAttribute(), definition);
        }
        AttributeMap<Expression> all = definitions.build();
        return condition.transformUp(Attribute.class, a -> all.resolve(a, a));
    }

    /** Whether the source is one that can run a pass: no time series, limit, sort, scores or tags, and a single query. */
    static boolean canRunPass(EsQueryExec source) {
        if (source.indexMode().isTsdb() || source.limit() != null || (source.sorts() != null && source.sorts().isEmpty() == false)) {
            return false;
        }
        if (source.hasScoring()) {
            return false;
        }
        return source.queryBuilderAndTags().size() <= 1 && source.queryBuilderAndTags().stream().allMatch(q -> q.tags().isEmpty());
    }

    private static boolean canTake(EsQueryExec source, FilterExec filter, Expression condition, LocalPhysicalOptimizerContext context) {
        if (canRunPass(source) == false || PlannerUtils.usesScoring(filter)) {
            return false;
        }
        if (condition.anyMatch(e -> e instanceof NestedPredicate || e instanceof Score)) {
            return false;
        }
        LucenePushdownPredicates predicates = LucenePushdownPredicates.from(context.searchStats(), context.flags());
        if (condition.anyMatch(e -> e instanceof FullTextFunction function && searchesTheIndex(function, predicates) == false)) {
            return false;
        }
        if (condition.anyMatch(e -> e instanceof BlockLoaderExpression function && loadedByTheField(function, context))) {
            return false;
        }
        for (Attribute attribute : condition.references()) {
            if (loadable(attribute) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code function} matches docs by running its Lucene query against the index, which a pass can do for the docs of a
     * batch with the same evaluator a filter after the source uses.
     */
    static boolean searchesTheIndex(FullTextFunction function, LucenePushdownPredicates predicates) {
        if (function.isRuntimeSearch()) {
            return false;
        }
        if (function instanceof Match || function instanceof MatchPhrase) {
            return ((SingleFieldFullTextFunction) function).field() instanceof FieldAttribute field && predicates.isIndexed(field);
        }
        return function instanceof QueryString || function instanceof Kql;
    }

    /** Whether {@link PushExpressionsToFieldLoad} can have the field load compute {@code function}. */
    static boolean loadedByTheField(BlockLoaderExpression function, LocalPhysicalOptimizerContext context) {
        BlockLoaderExpression.PushedBlockLoaderExpression pushed = function.tryPushToFieldLoading(context.searchStats());
        return pushed != null
            && context.searchStats()
                .supportsLoaderConfig(
                    pushed.field().fieldName(),
                    pushed.config(),
                    context.configuration().pragmas().fieldExtractPreference()
                );
    }

    /** Whether a pass can load {@code attribute} for its docs, the way a field extraction after the source would. */
    static boolean loadable(Attribute attribute) {
        if (UNLOADABLE_TYPES.contains(attribute.dataType())) {
            return false;
        }
        if (attribute instanceof FieldAttribute field) {
            return field.isPotentiallyUnmapped() == false;
        }
        return attribute instanceof MetadataAttribute
            && MetadataAttribute.isScoreAttribute(attribute) == false
            && MetadataAttribute.isRelationColumn(attribute.name()) == false;
    }
}
