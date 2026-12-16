/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.analysis.Analyzer;
import org.elasticsearch.common.Strings;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.score.ExpressionScoreMapper;
import org.elasticsearch.xpack.esql.score.ScoreMapper;

import java.util.HashSet;
import java.util.Set;

/**
 * Runs the full-text functions of a condition over the children of an expanded nested field as a search of the child documents the
 * rows were read from, with the mapping of the field, the way a {@code NESTED_ANY} body runs them.
 */
public final class NestedChildSearch {
    private NestedChildSearch() {}

    /**
     * The columns of {@code expand} that a search of the child documents can read: the children of the nested field as mapped. A
     * column that holds converted values, because the field is mapped as different types, or is not supported, is not a field of
     * the child documents.
     */
    public static Set<NameId> childDocumentColumnIds(NestedExpandExec expand) {
        Set<NameId> ids = new HashSet<>();
        for (Attribute column : expand.expanded()) {
            if (column instanceof FieldAttribute field
                && field.field() instanceof UnionTypeEsField == false
                && field.dataType() != DataType.UNSUPPORTED
                && field.name().startsWith("$$") == false) {
                ids.add(column.id());
            }
        }
        return ids;
    }

    /** Whether {@code expression} is a full-text function that searches one of {@code columns}. */
    public static boolean isSearchOfChildColumn(Expression expression, Set<NameId> columns) {
        return expression instanceof SingleFieldFullTextFunction function
            && function instanceof Knn == false
            && function.field() instanceof Attribute field
            && columns.contains(field.id());
    }

    /** Whether {@code condition} holds a full-text function that searches one of {@code columns}. */
    public static boolean hasSearchOfChildColumn(Expression condition, Set<NameId> columns) {
        return condition.anyMatch(expression -> isSearchOfChildColumn(expression, columns));
    }

    /** The expansion a filter's searches of child columns read, and the columns of it that the child documents hold. */
    public record Search(NestedExpandExec expand, Set<NameId> columns) {}

    /**
     * The expansion that {@code filter} searches the child documents of, or {@code null} when it searches none. A search of an
     * expanded column that the child documents cannot give is refused.
     */
    @Nullable
    public static Search of(FilterExec filter) {
        if (filter.condition().anyMatch(NestedChildSearch::isIndexSearch) == false) {
            return null;
        }
        NestedExpandExec expand = expansionBelow(filter.child());
        Set<NameId> columns = expand == null ? Set.of() : childDocumentColumnIds(expand);
        rejectSearchOfUnreadableColumns(filter, columns);
        return hasSearchOfChildColumn(filter.condition(), columns) ? new Search(expand, columns) : null;
    }

    private static boolean isIndexSearch(Expression expression) {
        return expression instanceof SingleFieldFullTextFunction function && function.isRuntimeSearch() == false;
    }

    /**
     * Only the expansion that directly precedes a filter gives the child documents its rows read, and only for the fields it
     * maps as one type, so a search of any other column of an expansion would search the parents of its rows.
     */
    private static void rejectSearchOfUnreadableColumns(FilterExec filter, Set<NameId> childDocumentColumns) {
        Set<NameId> unreadable = new HashSet<>();
        filter.forEachDown(NestedExpandExec.class, other -> other.expanded().forEach(column -> unreadable.add(column.id())));
        unreadable.removeAll(childDocumentColumns);
        filter.condition().forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (isIndexSearch(function)
                && function instanceof Knn == false
                && function.field().anyMatch(e -> e instanceof Attribute column && unreadable.contains(column.id()))) {
                throw NestedPredicate.cannotSearch(
                    "NESTED_EXPAND",
                    function,
                    Expressions.name(function.field()),
                    "only the fields of the NESTED_EXPAND that directly precedes the WHERE, mapped as one type, can be searched"
                );
            }
        });
    }

    /** The expansion {@code node} reads its rows from, when only field extractions and evaluations separate them. */
    @Nullable
    private static NestedExpandExec expansionBelow(PhysicalPlan node) {
        while (true) {
            if (node instanceof FieldExtractExec extract) {
                node = extract.child();
            } else if (node instanceof EvalExec eval) {
                node = eval.child();
            } else {
                return node instanceof NestedExpandExec expand ? expand : null;
            }
        }
    }

    /**
     * An evaluator of {@code condition} over {@code layout}, in which a full-text function over a column named by {@code columns}
     * searches the child document each row holds in {@code childDocChannel}, and the rest of the condition reads the page as usual.
     */
    public static ExpressionEvaluator.Factory evaluatorFactory(
        Expression condition,
        Set<NameId> columns,
        int childDocChannel,
        String path,
        Layout layout,
        EvaluatorMapper.ToEvaluator parents
    ) {
        checkSearchesIndexedChildren(condition, columns, parents);
        return childDocAwareToEvaluator(columns, childDocChannel, path, layout, parents).apply(condition);
    }

    /**
     * The scorer of {@code condition} over {@code layout}, in which a full-text function over a column named by {@code columns}
     * scores the child document each row holds in {@code childDocChannel}, and the rest of the condition scores as usual.
     */
    public static ExpressionEvaluator.Factory scorerFactory(
        Expression condition,
        Set<NameId> columns,
        int childDocChannel,
        String path,
        Layout layout,
        EvaluatorMapper.ToEvaluator parents
    ) {
        checkSearchesIndexedChildren(condition, columns, parents);
        return scorerFactory(
            condition,
            columns,
            childDocChannel,
            path,
            childDocAwareToEvaluator(columns, childDocChannel, path, layout, parents),
            parents
        );
    }

    private static ExpressionEvaluator.Factory scorerFactory(
        Expression expression,
        Set<NameId> columns,
        int childDocChannel,
        String path,
        EvaluatorMapper.ToEvaluator childDocAware,
        EvaluatorMapper.ToEvaluator parents
    ) {
        if (isSearchOfChildColumn(expression, columns)) {
            ExpressionScoreMapper function = (ExpressionScoreMapper) expression;
            EvaluatorMapper.ToEvaluator onChildren = NestedPredicate.onChildDocuments(parents, path);
            return onChildDocs(function.toScorer(new ExpressionScoreMapper.ToScorer() {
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
                    return scorerFactory(nested, columns, childDocChannel, path, childDocAware, parents);
                }

                @Override
                public EvaluatorMapper.ToEvaluator toEvaluator() {
                    return childDocAware;
                }

                @Override
                public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                    return parents.shardContexts();
                }
            });
        }
        return new ScoreMapper.DefaultScoreMapper();
    }

    private static void checkSearchesIndexedChildren(Expression condition, Set<NameId> columns, EvaluatorMapper.ToEvaluator parents) {
        condition.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (isSearchOfChildColumn(function, columns)) {
                NestedPredicate.checkSearchesIndexedChildren("NESTED_EXPAND", function, parents.shardContexts());
                String name = ((FieldAttribute) function.field()).fieldName().string();
                for (EsPhysicalOperationProviders.ShardContext shard : parents.shardContexts().iterable()) {
                    if (shard instanceof EsPhysicalOperationProviders.DefaultShardContext context && context.readsKey(name)) {
                        throw NestedPredicate.cannotSearch(
                            "NESTED_EXPAND",
                            function,
                            name,
                            Strings.format(
                                "it is a key of a flattened field in [%s], which the expansion reads as a converted value",
                                shard.shardIdentifier()
                            )
                        );
                    }
                }
            }
        });
    }

    private static EvaluatorMapper.ToEvaluator childDocAwareToEvaluator(
        Set<NameId> columns,
        int childDocChannel,
        String path,
        Layout layout,
        EvaluatorMapper.ToEvaluator parents
    ) {
        EvaluatorMapper.ToEvaluator onPage = EvalMapper.toEvaluatorContext(layout, parents);
        EvaluatorMapper.ToEvaluator onChildren = NestedPredicate.onChildDocuments(parents, path);
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                if (isSearchOfChildColumn(expression, columns)) {
                    return onChildDocs(((EvaluatorMapper) expression).toEvaluator(onChildren), childDocChannel);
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
    private static ExpressionEvaluator.Factory onChildDocs(ExpressionEvaluator.Factory search, int childDocChannel) {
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
