/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamOutput;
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
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.fulltext.ChildQueryString;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.score.ExpressionScoreMapper;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Runs the full-text functions of a condition over the children of an expanded nested field as a search of the child documents the
 * rows were read from, with the mapping of the field, the way a {@code NESTED_ANY} body runs them.
 */
public final class NestedChildSearch {
    private static final String UNREADABLE_COLUMN =
        "only the fields of the NESTED_EXPAND that directly precedes the WHERE, mapped as one type, can be searched";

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
        return searchedColumns(expression).stream().anyMatch(column -> columns.contains(column.id()));
    }

    /** The columns {@code expression} searches when it is a full-text function of expanded children, or none. */
    private static List<Attribute> searchedColumns(Expression expression) {
        if (expression instanceof ChildQueryString search) {
            return search.columns().stream().filter(Attribute.class::isInstance).map(Attribute.class::cast).toList();
        }
        if (expression instanceof SingleFieldFullTextFunction function && function instanceof Knn == false) {
            return function.field() instanceof Attribute field ? List.of(field) : List.of();
        }
        return List.of();
    }

    /** The expansion a filter's searches of child columns read, and the columns of it that the child documents hold. */
    public record Search(NestedExpandExec expand, Set<NameId> columns) {
        /**
         * {@code condition} with each search of a child column replaced by one over the child document that {@code childDocs} holds
         * for each row, so the rest of the filter plans as it does for any other condition.
         */
        public Expression wrap(Expression condition, Attribute childDocs) {
            return condition.transformUp(
                FullTextFunction.class,
                function -> isSearchOfChildColumn(function, columns)
                    ? new ChildDocSearch(function.source(), function, childDocs, expand.path())
                    : function
            );
        }
    }

    /**
     * The expansion that {@code filter} searches the child documents of, or {@code null} when it searches none. A search of an
     * expanded column that the child documents cannot give is refused.
     */
    @Nullable
    public static Search of(FilterExec filter) {
        if (anyUnwrapped(filter.condition(), NestedChildSearch::isIndexSearch) == false) {
            return null;
        }
        NestedExpandExec expand = expansionBelow(filter.child());
        Set<NameId> columns = expand == null ? Set.of() : childDocumentColumnIds(expand);
        rejectSearchOfUnreadableColumns(filter, columns);
        return anyUnwrapped(filter.condition(), expression -> isSearchOfChildColumn(expression, columns))
            ? new Search(expand, columns)
            : null;
    }

    /** Whether {@code test} holds for an expression of {@code condition}, not looking into a search that is already of child documents. */
    private static boolean anyUnwrapped(Expression condition, Predicate<Expression> test) {
        if (condition instanceof ChildDocSearch) {
            return false;
        }
        return test.test(condition) || condition.children().stream().anyMatch(child -> anyUnwrapped(child, test));
    }

    private static boolean isIndexSearch(Expression expression) {
        return expression instanceof ChildQueryString
            || (expression instanceof SingleFieldFullTextFunction function && function.isRuntimeSearch() == false);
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
                throw NestedPredicate.cannotSearch("NESTED_EXPAND", function, Expressions.name(function.field()), UNREADABLE_COLUMN);
            }
        });
        filter.condition().forEachDown(ChildQueryString.class, search -> {
            for (Attribute column : searchedColumns(search)) {
                if (unreadable.contains(column.id())) {
                    throw NestedPredicate.cannotSearch("NESTED_EXPAND", search.functionName(), column.name(), UNREADABLE_COLUMN);
                }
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
     * A full-text function that searches the child document each row holds in {@code childDocs}, with the mapping of the field,
     * rather than the document the row was read from. It exists only while a filter is planned.
     */
    public static final class ChildDocSearch extends Function implements EvaluatorMapper, ExpressionScoreMapper {
        private final String path;

        public ChildDocSearch(Source source, FullTextFunction search, Attribute childDocs, String path) {
            super(source, List.of(search, childDocs));
            this.path = path;
        }

        private FullTextFunction search() {
            return (FullTextFunction) children().get(0);
        }

        private Attribute childDocs() {
            return (Attribute) children().get(1);
        }

        @Override
        public DataType dataType() {
            return DataType.BOOLEAN;
        }

        @Override
        public Nullability nullable() {
            return search().nullable();
        }

        @Override
        protected NodeInfo<ChildDocSearch> info() {
            return NodeInfo.create(this, ChildDocSearch::new, search(), childDocs(), path);
        }

        @Override
        public ChildDocSearch replaceChildren(List<Expression> newChildren) {
            return new ChildDocSearch(source(), (FullTextFunction) newChildren.get(0), (Attribute) newChildren.get(1), path);
        }

        @Override
        public String getWriteableName() {
            throw new UnsupportedOperationException("a search of child documents is not sent between nodes");
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("a search of child documents is not sent between nodes");
        }

        @Override
        public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
            return onChildDocs(search().toEvaluator(onChildDocuments(toEvaluator)), toEvaluator.apply(childDocs()));
        }

        @Override
        public ExpressionEvaluator.Factory toScorer(ToScorer toScorer) {
            ToEvaluator onChildren = onChildDocuments(toScorer.toEvaluator());
            ExpressionEvaluator.Factory scorer = search().toScorer(new ToScorer() {
                @Override
                public ExpressionEvaluator.Factory toScorer(Expression expression) {
                    throw new UnsupportedOperationException("a full-text function over a child scores no other expression");
                }

                @Override
                public ToEvaluator toEvaluator() {
                    return onChildren;
                }

                @Override
                public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                    return onChildren.shardContexts();
                }
            });
            return onChildDocs(scorer, toScorer.toEvaluator().apply(childDocs()));
        }

        @Override
        public boolean contributesToScore() {
            return search().contributesToScore();
        }

        private ToEvaluator onChildDocuments(ToEvaluator parents) {
            FullTextFunction search = search();
            NestedPredicate.checkSearchesIndexedChildren("NESTED_EXPAND", search, parents.shardContexts());
            for (String name : searchedFields(search)) {
                for (EsPhysicalOperationProviders.ShardContext shard : parents.shardContexts().iterable()) {
                    if (shard instanceof EsPhysicalOperationProviders.DefaultShardContext context && context.readsKey(name)) {
                        throw NestedPredicate.cannotSearch(
                            "NESTED_EXPAND",
                            search.functionName(),
                            name,
                            Strings.format(
                                "it is a key of a flattened field in [%s], which the expansion reads as a converted value",
                                shard.shardIdentifier()
                            )
                        );
                    }
                }
            }
            return NestedPredicate.onChildDocuments(parents, path);
        }

        /** The fields of the child documents {@code search} reads. */
        private static List<String> searchedFields(FullTextFunction search) {
            if (search instanceof ChildQueryString query) {
                return List.copyOf(QueryStringFields.of("NESTED_EXPAND", query));
            }
            return List.of(((FieldAttribute) ((SingleFieldFullTextFunction) search).field()).fieldName().string());
        }
    }

    /**
     * Runs {@code search} over a page that holds only the child documents that {@code childDocs} gives for the rows of the page it
     * is given: a Lucene query evaluator reads the first document block of its page, which in the page of an expansion holds the
     * parents.
     */
    private static ExpressionEvaluator.Factory onChildDocs(ExpressionEvaluator.Factory search, ExpressionEvaluator.Factory childDocs) {
        return new ExpressionEvaluator.Factory() {
            @Override
            public ExpressionEvaluator get(DriverContext context) {
                ExpressionEvaluator inner = search.get(context);
                ExpressionEvaluator docs = childDocs.get(context);
                return new ExpressionEvaluator() {
                    @Override
                    public Block eval(Page page) {
                        Page children = new Page(docs.eval(page));
                        try {
                            return inner.eval(children);
                        } finally {
                            children.releaseBlocks();
                        }
                    }

                    @Override
                    public long baseRamBytesUsed() {
                        return inner.baseRamBytesUsed() + docs.baseRamBytesUsed();
                    }

                    @Override
                    public void close() {
                        Releasables.closeExpectNoException(inner, docs);
                    }
                };
            }
        };
    }
}
