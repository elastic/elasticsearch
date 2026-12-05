/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.evaluator;

import org.apache.lucene.analysis.Analyzer;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.expression.LoadFromPageEvaluator;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.ShardContext;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

public final class EvalMapper {
    private EvalMapper() {}

    public static ExpressionEvaluator.Factory toEvaluator(FoldContext foldCtx, Expression exp, Layout layout) {
        return toEvaluator(foldCtx, exp, layout, EmptyIndexedByShardId.instance());
    }

    /**
     * Provides an ExpressionEvaluator factory to evaluate an expression that does not require shard contexts
     * but may reference functions (e.g. {@code TOP_SNIPPETS}) that need the node-level {@link AnalysisRegistry}.
     */
    public static ExpressionEvaluator.Factory toEvaluator(
        FoldContext foldCtx,
        Expression exp,
        Layout layout,
        @Nullable AnalysisRegistry analysisRegistry
    ) {
        return toEvaluator(foldCtx, exp, layout, EmptyIndexedByShardId.instance(), analysisRegistry);
    }

    /**
     * Provides an ExpressionEvaluator factory to evaluate an expression.
     *
     * @param foldCtx the fold context for folding expressions
     * @param exp the expression to generate an evaluator for
     * @param layout the mapping from attributes to channels
     * @param shardContexts the shard contexts, needed to generate queries for expressions that couldn't be pushed down to Lucene
     */
    public static ExpressionEvaluator.Factory toEvaluator(
        FoldContext foldCtx,
        Expression exp,
        Layout layout,
        IndexedByShardId<? extends ShardContext> shardContexts
    ) {
        return toEvaluator(foldCtx, exp, layout, shardContexts, null);
    }

    /**
     * Provides an ExpressionEvaluator factory to evaluate an expression.
     *
     * @param foldCtx the fold context for folding expressions
     * @param exp the expression to generate an evaluator for
     * @param layout the mapping from attributes to channels
     * @param shardContexts the shard contexts, needed to generate queries for expressions that couldn't be pushed down to Lucene
     * @param analysisRegistry the node-level analysis registry for resolving analyzers by name, may be {@code null}
     */
    public static ExpressionEvaluator.Factory toEvaluator(
        FoldContext foldCtx,
        Expression exp,
        Layout layout,
        IndexedByShardId<? extends ShardContext> shardContexts,
        @Nullable AnalysisRegistry analysisRegistry
    ) {
        return toEvaluator(foldCtx, exp, layout, shardContexts, analysisRegistry, null);
    }

    /**
     * As above, with the planner settings that an expression reading from the index sizes its reads by. Without them an
     * expression that asks for the settings fails.
     */
    public static ExpressionEvaluator.Factory toEvaluator(
        FoldContext foldCtx,
        Expression exp,
        Layout layout,
        IndexedByShardId<? extends ShardContext> shardContexts,
        @Nullable AnalysisRegistry analysisRegistry,
        @Nullable PlannerSettings plannerSettings
    ) {
        return toEvaluator(foldCtx, exp, layout, shardContexts, analysisRegistry, plannerSettings, false);
    }

    /**
     * As above, for an expression that runs below a time-series aggregation if {@code timeSeries}, see
     * {@link EvaluatorMapper.ToEvaluator#timeSeries}.
     */
    public static ExpressionEvaluator.Factory toEvaluator(
        FoldContext foldCtx,
        Expression exp,
        Layout layout,
        IndexedByShardId<? extends ShardContext> shardContexts,
        @Nullable AnalysisRegistry analysisRegistry,
        @Nullable PlannerSettings plannerSettings,
        boolean timeSeries
    ) {
        EvaluatorMapper.ToEvaluator ctx = toEvaluatorContext(foldCtx, layout, shardContexts, analysisRegistry, plannerSettings, timeSeries);
        ExpressionEvaluator.Factory wrapped = DictionaryEvaluation.maybeWrap(exp, layout, ctx);
        if (wrapped != null) {
            return wrapped;
        }
        wrapped = RunEvaluation.maybeWrap(exp, layout, ctx);
        if (wrapped != null) {
            return wrapped;
        }
        if (exp instanceof EvaluatorMapper m) {
            return m.toEvaluator(ctx);
        }
        if (exp instanceof Attribute attr) {
            return new LoadFromPageEvaluator.Factory(layout.get(attr.id()).channel());
        }
        throw new QlIllegalArgumentException("Unsupported expression [{}]", exp);
    }

    /**
     * The {@link EvaluatorMapper.ToEvaluator} context that {@link #toEvaluator} hands to expressions, exposed
     * for callers that need the context itself rather than an evaluator for a specific expression (e.g. building
     * scorers through {@code ScoreMapper}).
     */
    public static EvaluatorMapper.ToEvaluator toEvaluatorContext(
        FoldContext foldCtx,
        Layout layout,
        IndexedByShardId<? extends ShardContext> shardContexts,
        @Nullable AnalysisRegistry analysisRegistry
    ) {
        return toEvaluatorContext(foldCtx, layout, shardContexts, analysisRegistry, null);
    }

    /** As above, with the planner settings the context hands to expressions that ask for them. */
    public static EvaluatorMapper.ToEvaluator toEvaluatorContext(
        FoldContext foldCtx,
        Layout layout,
        IndexedByShardId<? extends ShardContext> shardContexts,
        @Nullable AnalysisRegistry analysisRegistry,
        @Nullable PlannerSettings plannerSettings
    ) {
        return toEvaluatorContext(foldCtx, layout, shardContexts, analysisRegistry, plannerSettings, false);
    }

    /** As above, for expressions that run below a time-series aggregation if {@code timeSeries}. */
    public static EvaluatorMapper.ToEvaluator toEvaluatorContext(
        FoldContext foldCtx,
        Layout layout,
        IndexedByShardId<? extends ShardContext> shardContexts,
        @Nullable AnalysisRegistry analysisRegistry,
        @Nullable PlannerSettings plannerSettings,
        boolean timeSeries
    ) {
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return toEvaluator(foldCtx, expression, layout, shardContexts, analysisRegistry, plannerSettings, timeSeries);
            }

            @Override
            public boolean timeSeries() {
                return timeSeries;
            }

            @Override
            public PlannerSettings plannerSettings() {
                if (plannerSettings == null) {
                    return EvaluatorMapper.ToEvaluator.super.plannerSettings();
                }
                return plannerSettings;
            }

            @Override
            public FoldContext foldCtx() {
                return foldCtx;
            }

            @Override
            public IndexedByShardId<? extends ShardContext> shardContexts() {
                return shardContexts;
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return PlannerUtils.resolveAnalyzer(name, analysisRegistry);
            }
        };
    }

    /**
     * Context for evaluating an expression over {@code layout} when the body uses different channels
     * than {@code parent}. Everything but the layout comes from {@code parent}.
     * <p>
     * Does not re-enter {@link #toEvaluator}, so dictionary-predicate wrapping is not applied to the
     * inner tree. {@link DictionaryEvaluation#maybeWrap} uses this so the wrapper is not nested.
     */
    public static EvaluatorMapper.ToEvaluator toEvaluatorContext(Layout layout, EvaluatorMapper.ToEvaluator parent) {
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                if (expression instanceof EvaluatorMapper m) {
                    return m.toEvaluator(this);
                }
                if (expression instanceof Attribute attr) {
                    return new LoadFromPageEvaluator.Factory(layout.get(attr.id()).channel());
                }
                throw new QlIllegalArgumentException("Unsupported expression [{}]", expression);
            }

            @Override
            public FoldContext foldCtx() {
                return parent.foldCtx();
            }

            @Override
            public boolean timeSeries() {
                return parent.timeSeries();
            }

            @Override
            public IndexedByShardId<? extends ShardContext> shardContexts() {
                return parent.shardContexts();
            }

            @Override
            public PlannerSettings plannerSettings() {
                return parent.plannerSettings();
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return parent.getAnalyzer(name);
            }
        };
    }
}
