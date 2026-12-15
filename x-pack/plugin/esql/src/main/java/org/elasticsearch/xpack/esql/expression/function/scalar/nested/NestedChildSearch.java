/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.analysis.Analyzer;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.score.ExpressionScoreMapper;
import org.elasticsearch.xpack.esql.score.ScoreMapper;

import java.util.HashMap;
import java.util.Map;

/**
 * Runs the full-text functions of a condition over the children of an expanded nested field as a search of the child documents the
 * rows were read from, with the mapping of the field, the way a {@code NESTED_ANY} body runs them.
 */
public final class NestedChildSearch {
    private NestedChildSearch() {}

    /**
     * The mapped field of each column of {@code expand} that reads one, rebuilt from the column's name and type: a search of the
     * child documents takes the rest of the mapping from the shard. A column of a field mapped as different types holds converted
     * values, which no field of the child documents holds.
     */
    public static Map<NameId, Attribute> sources(NestedExpandExec expand) {
        Map<NameId, Attribute> sources = new HashMap<>();
        for (Attribute column : expand.expanded()) {
            if (column instanceof ReferenceAttribute == false || column.name().startsWith("$$")) {
                continue;
            }
            EsField field = column.dataType() == DataType.TEXT
                ? new TextEsField(column.name(), Map.of(), false, false, EsField.TimeSeriesFieldType.NONE)
                : new EsField(column.name(), column.dataType(), Map.of(), true, EsField.TimeSeriesFieldType.NONE);
            sources.put(column.id(), new FieldAttribute(column.source(), column.name(), field));
        }
        return sources;
    }

    /** Whether {@code expression} is a full-text function that searches a column named by {@code sources}. */
    public static boolean searchesChild(Expression expression, Map<NameId, Attribute> sources) {
        return expression instanceof SingleFieldFullTextFunction function
            && function instanceof Knn == false
            && function.field() instanceof Attribute field
            && sources.containsKey(field.id());
    }

    /** Whether {@code condition} holds a full-text function that searches a column named by {@code sources}. */
    public static boolean searchesChildren(Expression condition, Map<NameId, Attribute> sources) {
        return condition.anyMatch(expression -> searchesChild(expression, sources));
    }

    /**
     * An evaluator of {@code condition} over {@code layout}, in which a full-text function over a column named by {@code sources}
     * searches the child document each row holds in {@code childDocChannel}, and the rest of the condition reads the page as usual.
     */
    public static ExpressionEvaluator.Factory evaluator(
        Expression condition,
        Map<NameId, Attribute> sources,
        int childDocChannel,
        Layout layout,
        EvaluatorMapper.ToEvaluator parents
    ) {
        checkSearchesIndexedChildren(condition, sources, parents);
        return childAware(sources, childDocChannel, layout, parents).apply(condition);
    }

    /**
     * The scorer of {@code condition} over {@code layout}, in which a full-text function over a column named by {@code sources}
     * scores the child document each row holds in {@code childDocChannel}, and the rest of the condition scores as usual.
     */
    public static ExpressionEvaluator.Factory scorer(
        Expression condition,
        Map<NameId, Attribute> sources,
        int childDocChannel,
        Layout layout,
        EvaluatorMapper.ToEvaluator parents
    ) {
        checkSearchesIndexedChildren(condition, sources, parents);
        return scorer(condition, sources, childDocChannel, childAware(sources, childDocChannel, layout, parents), parents);
    }

    private static ExpressionEvaluator.Factory scorer(
        Expression expression,
        Map<NameId, Attribute> sources,
        int childDocChannel,
        EvaluatorMapper.ToEvaluator childAware,
        EvaluatorMapper.ToEvaluator parents
    ) {
        if (searchesChild(expression, sources)) {
            ExpressionScoreMapper function = (ExpressionScoreMapper) onSources(expression, sources);
            EvaluatorMapper.ToEvaluator onChildren = NestedPredicate.onChildDocuments(parents);
            return searchingChildDocs(function.toScorer(new ExpressionScoreMapper.ToScorer() {
                @Override
                public ExpressionEvaluator.Factory toScorer(Expression expression) {
                    throw new UnsupportedOperationException("a full-text function over a child scores no other expression");
                }

                @Override
                public EvaluatorMapper.ToEvaluator toEvaluator() {
                    return onChildren;
                }

                @Override
                public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                    return onChildren.shardContexts();
                }
            }), childDocChannel);
        }
        if (expression instanceof ExpressionScoreMapper mapper && mapper.contributesToScore()) {
            return mapper.toScorer(new ExpressionScoreMapper.ToScorer() {
                @Override
                public ExpressionEvaluator.Factory toScorer(Expression nested) {
                    return scorer(nested, sources, childDocChannel, childAware, parents);
                }

                @Override
                public EvaluatorMapper.ToEvaluator toEvaluator() {
                    return childAware;
                }

                @Override
                public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                    return parents.shardContexts();
                }
            });
        }
        return new ScoreMapper.DefaultScoreMapper();
    }

    private static Expression onSources(Expression expression, Map<NameId, Attribute> sources) {
        return expression.transformUp(Attribute.class, a -> sources.getOrDefault(a.id(), a));
    }

    private static void checkSearchesIndexedChildren(
        Expression condition,
        Map<NameId, Attribute> sources,
        EvaluatorMapper.ToEvaluator parents
    ) {
        condition.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (searchesChild(function, sources)) {
                NestedPredicate.checkSearchesIndexedChildren("NESTED_EXPAND", onSources(function, sources), parents.shardContexts());
            }
        });
    }

    private static EvaluatorMapper.ToEvaluator childAware(
        Map<NameId, Attribute> sources,
        int childDocChannel,
        Layout layout,
        EvaluatorMapper.ToEvaluator parents
    ) {
        EvaluatorMapper.ToEvaluator onPage = EvalMapper.toEvaluatorContext(layout, parents);
        EvaluatorMapper.ToEvaluator onChildren = NestedPredicate.onChildDocuments(parents);
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                if (searchesChild(expression, sources)) {
                    return searchingChildDocs(((EvaluatorMapper) onSources(expression, sources)).toEvaluator(onChildren), childDocChannel);
                }
                if (expression instanceof EvaluatorMapper mapper) {
                    return mapper.toEvaluator(this);
                }
                return onPage.apply(expression);
            }

            @Override
            public FoldContext foldCtx() {
                return onPage.foldCtx();
            }

            @Override
            public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                return onPage.shardContexts();
            }

            @Override
            public PlannerSettings plannerSettings() {
                return onPage.plannerSettings();
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return onPage.getAnalyzer(name);
            }
        };
    }

    /**
     * Runs {@code search} over a page that holds only the child documents of the rows of the page it is given: a Lucene query
     * evaluator reads the first document block of its page, which in the page of an expansion holds the parents.
     */
    private static ExpressionEvaluator.Factory searchingChildDocs(ExpressionEvaluator.Factory search, int childDocChannel) {
        return new ExpressionEvaluator.Factory() {
            @Override
            public ExpressionEvaluator get(DriverContext context) {
                ExpressionEvaluator inner = search.get(context);
                return new ExpressionEvaluator() {
                    @Override
                    public Block eval(Page page) {
                        Block docs = page.getBlock(childDocChannel);
                        docs.incRef();
                        Page children = new Page(docs);
                        try {
                            return inner.eval(children);
                        } finally {
                            children.releaseBlocks();
                        }
                    }

                    @Override
                    public long baseRamBytesUsed() {
                        return inner.baseRamBytesUsed();
                    }

                    @Override
                    public void close() {
                        Releasables.closeExpectNoException(inner);
                    }
                };
            }
        };
    }
}
