/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware.FinishedTranslatable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;

import java.util.List;

import static org.elasticsearch.xpack.esql.planner.TranslatorHandler.TRANSLATOR_HANDLER;

/**
 * How a conjunct of the residual filter of a source runs in its pass. A conjunct that is not an {@code OR} is evaluated as it is. An
 * {@code OR} with a branch that Lucene can query exactly is split: that branch becomes a native query, and the others stay
 * expressions that only see the docs the branches before them rejected. A branch that is an {@code AND} is split the same way. Only an
 * exact translation can be a native branch, because a doc it matches must be a doc the expression would keep.
 */
sealed interface ResidualNode {
    /** The expression this node stands for. */
    Expression expression();

    /** A branch that Lucene queries exactly. */
    record Native(Expression expression, QueryBuilder query) implements ResidualNode {}

    /** An expression the pass evaluates. */
    record Evaluated(Expression expression) implements ResidualNode {}

    /** Keeps the docs any branch keeps. */
    record Disjunction(List<ResidualNode> branches) implements ResidualNode {
        @Override
        public Expression expression() {
            return Predicates.combineOr(branches.stream().map(ResidualNode::expression).toList());
        }
    }

    /** Keeps the docs every conjunct keeps. */
    record Conjunction(List<ResidualNode> conjuncts) implements ResidualNode {
        @Override
        public Expression expression() {
            return Predicates.combineAnd(conjuncts.stream().map(ResidualNode::expression).toList());
        }
    }

    /** The node of {@code conjunct} for the docs of {@code shard}, decided by what that shard can query. */
    static ResidualNode of(Expression conjunct, EsPhysicalOperationProviders.DefaultShardContext shard, EsqlFlags flags) {
        return of(conjunct, LucenePushdownPredicates.from(SearchContextStats.fromShards(List.of(shard)), flags));
    }

    static ResidualNode of(Expression conjunct, LucenePushdownPredicates predicates) {
        return conjunct instanceof Or ? split(conjunct, predicates) : new Evaluated(conjunct);
    }

    private static ResidualNode split(Expression expression, LucenePushdownPredicates predicates) {
        if (expression instanceof Or) {
            List<ResidualNode> branches = Predicates.splitOr(expression).stream().map(e -> split(e, predicates)).toList();
            return branches.stream().anyMatch(ResidualNode::hasNative) ? new Disjunction(branches) : new Evaluated(expression);
        }
        if (expression instanceof And) {
            List<ResidualNode> conjuncts = Predicates.splitAnd(expression).stream().map(e -> split(e, predicates)).toList();
            return conjuncts.stream().anyMatch(ResidualNode::hasNative) ? new Conjunction(conjuncts) : new Evaluated(expression);
        }
        if (TranslationAware.translatable(expression, predicates).finish() == FinishedTranslatable.YES) {
            return new Native(expression, TRANSLATOR_HANDLER.asQuery(predicates, expression).toQueryBuilder());
        }
        return new Evaluated(expression);
    }

    private static boolean hasNative(ResidualNode node) {
        return switch (node) {
            case Native ignored -> true;
            case Evaluated ignored -> false;
            case Disjunction or -> or.branches().stream().anyMatch(ResidualNode::hasNative);
            case Conjunction and -> and.conjuncts().stream().anyMatch(ResidualNode::hasNative);
        };
    }
}
