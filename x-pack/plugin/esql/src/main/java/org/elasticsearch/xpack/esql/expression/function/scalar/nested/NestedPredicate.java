/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.analysis.Analyzer;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.query.LuceneQueryEvaluator.ShardConfig;
import org.elasticsearch.compute.lucene.query.LuceneQueryExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.AbstractScriptFieldType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;

/**
 * A {@link NestedAny} over an index's nested objects, lowered to one boolean per parent, {@code null} where no child is
 * {@code true} and one is {@code null}. Its only child is the predicate body, whose child fields are loaded from the child
 * documents. The parent {@code _doc} stays on the page through
 * {@link org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LoadNestedFromIndex} rather than as a column the query
 * names.
 */
public final class NestedPredicate extends AbstractNestedPredicate {
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_any");
    /** Nodes that search the child documents with the full-text functions of a body. */
    public static final TransportVersion FULL_TEXT = TransportVersion.fromName("esql_nested_any_full_text");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "NestedPredicate",
        NestedPredicate::new
    );

    /**
     * The nested query this predicate is exactly equivalent to on the shards of the node that plans it, or {@code null}.
     * With it the predicate is evaluated by Lucene, which stops at a parent's first matching child, instead of reading the
     * children. Lucene cannot tell a parent whose children are all {@code false} from one with a {@code null} child, so it is only
     * set where that makes no difference to the result. It is not serialized: each node decides from its own shards.
     */
    @Nullable
    private final QueryBuilder queryBuilder;

    public NestedPredicate(
        Source source,
        String path,
        Expression body,
        List<Attribute> inputs,
        List<String> relativePaths,
        @Nullable QueryBuilder queryBuilder,
        Configuration configuration
    ) {
        this(source, path, body, inputs, relativePaths, queryBuilder, null, configuration);
    }

    public NestedPredicate(
        Source source,
        String path,
        Expression body,
        List<Attribute> inputs,
        List<String> relativePaths,
        @Nullable QueryBuilder queryBuilder,
        @Nullable Attribute container,
        Configuration configuration
    ) {
        super(source, path, container == null ? List.of(body) : List.of(body, container), inputs, relativePaths, configuration);
        this.queryBuilder = queryBuilder;
    }

    private NestedPredicate(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readString(),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList(),
            null,
            NestedExpand.readContainer(in),
            ((PlanStreamInput) in).configuration()
        );
    }

    /** Whether an expression of this node, not of its children, reads child documents through the row's {@code _doc}. */
    public static boolean readsDocs(QueryPlan<?> plan) {
        boolean[] found = { false };
        plan.forEachExpression(NestedPredicate.class, predicate -> found[0] |= predicate.container() == null);
        return found[0];
    }

    /**
     * Whether {@code expression} has a nested predicate that reads the nested objects from the value of a column. That column is no
     * child of the predicate, so a rule that moves the expression where the column has another id, such as into the branches of a
     * merge, would leave it reading a column that is not there.
     */
    public static boolean readsAValue(Expression expression) {
        return expression.anyMatch(e -> e instanceof NestedPredicate predicate && predicate.container() != null);
    }

    public static void checkVersion(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(VERSION) == false) {
            throw new IOException("NESTED_ANY requires nested predicate transport support");
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        checkVersion(out);
        source().writeTo(out);
        out.writeString(path());
        out.writeNamedWriteable(body());
        out.writeNamedWriteableCollection(inputs());
        out.writeStringCollection(relativePaths());
        NestedExpand.writeContainer(out, container(), "NESTED_ANY");
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Nullable
    public QueryBuilder queryBuilder() {
        return queryBuilder;
    }

    /**
     * The column whose value holds the nested objects when they are not child documents of the rows the plan reads, or {@code null}
     * when they are read through the row's {@code _doc}. It is the second child, so a rule that moves the predicate past a rename or
     * an {@code EVAL} rewrites it like any column the predicate reads.
     */
    @Nullable
    public Attribute container() {
        return children().size() > 1 ? (Attribute) children().get(1) : null;
    }

    /**
     * The container a rewrite of the children gives. The nested objects are read from a column, so a rewrite that gives no column,
     * such as one that replaces every attribute with {@code null} to see whether the predicate folds, which it never does, keeps the
     * current one.
     */
    private Attribute container(Expression child) {
        return child instanceof Attribute attribute ? attribute : container();
    }

    public NestedPredicate withQueryBuilder(QueryBuilder queryBuilder) {
        return new NestedPredicate(source(), path(), body(), inputs(), relativePaths(), queryBuilder, container(), configuration());
    }

    /**
     * Conjuncts of the predicate over the child fields themselves.
     *
     * @param complete whether no conjunct was left out, so matching all of {@code conjuncts} is matching the predicate
     */
    public record ChildConjuncts(List<Expression> conjuncts, boolean complete) {}

    /**
     * The top-level conjuncts of the predicate that read only child fields, for Lucene to match within each child document. A
     * conjunct that reads anything else, or a child that a cast reads per index, is left out. An input that is not a field, as a
     * coordinator that binds the children as references sends it, is matched as the field of the child's name.
     */
    public ChildConjuncts childConjuncts() {
        List<Attribute> inputs = inputs();
        Map<NameId, FieldAttribute> fields = new HashMap<>();
        for (int i = 0; i < inputs.size(); i++) {
            Attribute input = inputs.get(i);
            if (EsPhysicalOperationProviders.findUnionTypes(input) != null) {
                continue;
            }
            fields.put(
                input.id(),
                input instanceof FieldAttribute field ? field : childField(input, path() + "." + relativePaths().get(i))
            );
        }
        List<Expression> all = Predicates.splitAnd(body());
        List<Expression> conjuncts = new ArrayList<>();
        for (Expression conjunct : all) {
            if (conjunct.references().stream().allMatch(attribute -> fields.containsKey(attribute.id()))) {
                conjuncts.add(conjunct.transformUp(Attribute.class, attribute -> fields.get(attribute.id())));
            }
        }
        return new ChildConjuncts(conjuncts, conjuncts.size() == all.size());
    }

    private static FieldAttribute childField(Attribute input, String name) {
        EsField field = new EsField(name, input.dataType(), Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        return new FieldAttribute(input.source(), name, field);
    }

    @Override
    protected NodeInfo<NestedPredicate> info() {
        return NodeInfo.create(
            this,
            NestedPredicate::new,
            path(),
            body(),
            inputs(),
            relativePaths(),
            queryBuilder,
            container(),
            configuration()
        );
    }

    @Override
    public NestedPredicate replaceChildren(List<Expression> newChildren) {
        return new NestedPredicate(
            source(),
            path(),
            newChildren.getFirst(),
            inputs(),
            relativePaths(),
            queryBuilder,
            newChildren.size() > 1 ? container(newChildren.get(1)) : null,
            configuration()
        );
    }

    /**
     * The inputs are loaded from the child documents by {@link NestedChildren}, or from the value of the {@link #container}, so they
     * are not columns of the parent row. The container is.
     */
    @Override
    public AttributeSet references() {
        AttributeSet read = super.references();
        Attribute container = container();
        return container == null ? read : read.combine(AttributeSet.of(container));
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && Objects.equals(queryBuilder, ((NestedPredicate) obj).queryBuilder);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), queryBuilder);
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator) {
        if (container() != null) {
            return fromContainer(toEvaluator);
        }
        if (queryBuilder != null) {
            return new LuceneQueryExpressionEvaluator.Factory(
                toEvaluator.shardContexts().map(shard -> new ShardConfig(shard.toQuery(queryBuilder), shard.searcher()))
            );
        }
        checkSearchesIndexedChildren(toEvaluator.shardContexts());
        List<Attribute> inputs = inputs();
        Layout layout = new Layout.Builder().append(inputs).build();
        ExpressionEvaluator.Factory predicate = EvalMapper.toEvaluatorContext(layout, onChildDocuments(toEvaluator)).apply(body());
        List<DataType> types = inputs.stream().map(Attribute::dataType).toList();
        NestedChildren.Factory children = NestedChildren.factory(
            toEvaluator.shardContexts(),
            path(),
            relativePaths(),
            types,
            inputs.stream().map(EsPhysicalOperationProviders::findUnionTypes).toList(),
            toEvaluator.plannerSettings(),
            configuration()
        );
        // The child documents follow the fields in the pages NestedChildren reads, and a body with no fields is constant.
        int[] fieldChannels = new int[inputs.isEmpty() ? 0 : inputs.size() + 1];
        for (int i = 0; i < fieldChannels.length; i++) {
            fieldChannels[i] = i + 1;
        }
        return new ExpressionEvaluator.Factory() {
            @Override
            public ExpressionEvaluator get(DriverContext context) {
                ChildPages read = new SourceChildPages(children.get(context));
                ExpressionEvaluator eval = predicate.get(context);
                return new NestedPredicateEvaluator(context, read, eval, fieldChannels);
            }
        };
    }

    /** Evaluates the body over the nested objects the value of the {@link #container} holds, which no shard has documents for. */
    private ExpressionEvaluator.Factory fromContainer(EvaluatorMapper.ToEvaluator toEvaluator) {
        Layout layout = new Layout.Builder().append(inputs()).build();
        ExpressionEvaluator.Factory predicate = EvalMapper.toEvaluatorContext(layout, toEvaluator).apply(body());
        ExpressionEvaluator.Factory carried = toEvaluator.apply(container());
        List<DataType> types = inputs().stream().map(Attribute::dataType).toList();
        // The nested objects' fields follow the position of their parent in the pages the container gives.
        int[] fieldChannels = IntStream.rangeClosed(1, inputs().size()).toArray();
        return new ExpressionEvaluator.Factory() {
            @Override
            public ExpressionEvaluator get(DriverContext context) {
                ChildPages read = new ContainerChildPages(
                    context,
                    carried.get(context),
                    relativePaths(),
                    types,
                    ContainerChildPages.DEFAULT_PAGE_SIZE
                );
                return new NestedPredicateEvaluator(context, read, predicate.get(context), fieldChannels);
            }
        };
    }

    /**
     * A full-text function of the body runs its query on the child documents, which a runtime field under the nested path is not
     * computed for: it is computed from the parent document. Searching one is refused rather than matching nothing. Analysis refuses
     * the runtime fields it resolves, so this refuses one that a shard defines after the query is planned.
     */
    private void checkSearchesIndexedChildren(IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards) {
        checkSearchesIndexedChildren("NESTED_ANY", path(), body(), shards);
    }

    /** The error for a search the child documents cannot serve, named after the {@code command} that expands them. */
    public static IllegalArgumentException cannotSearch(String command, SingleFieldFullTextFunction function, String field, String reason) {
        return new IllegalArgumentException(
            Strings.format("%s cannot search [%s] with [%s]: %s", command, field, function.functionName(), reason)
        );
    }

    /**
     * A full-text function of {@code body} runs its query on the child documents of the nested field {@code path}, which a runtime
     * field under the path is not computed for: it is computed from the parent document. Searching one is refused rather than
     * matching nothing. Analysis refuses the runtime fields it resolves, so this refuses one that a shard defines after the query
     * is planned.
     * <p>
     * A shard with children must also hold the child as the type of its column, as {@link SearchContextStats#dataType} reads it. A
     * shard that holds a {@code long} child as a {@code keyword}, say as a key of a {@code flattened} field, indexes text that the
     * children read converted, so a search of that text would match values the column does not hold. A string column searches any
     * string field with the field's own analysis, as it does outside a nested field.
     */
    static void checkSearchesIndexedChildren(
        String command,
        String path,
        Expression body,
        IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards
    ) {
        body.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (function.field() instanceof FieldAttribute child) {
                String field = child.fieldName().string();
                for (EsPhysicalOperationProviders.ShardContext shard : shards.iterable()) {
                    MappedFieldType fieldType = shard.fieldType(field);
                    if (fieldType instanceof AbstractScriptFieldType) {
                        throw cannotSearch(
                            command,
                            function,
                            field,
                            Strings.format("it is a runtime field in [%s]", shard.shardIdentifier())
                        );
                    }
                    if (fieldType != null
                        && shard instanceof EsPhysicalOperationProviders.DefaultShardContext context
                        && context.executionContext().nestedLookup().getNestedMappers().containsKey(path)) {
                        DataType held = SearchContextStats.dataType(fieldType);
                        if (held != child.dataType() && (DataType.isString(held) && DataType.isString(child.dataType())) == false) {
                            throw cannotSearch(
                                command,
                                function,
                                field,
                                Strings.format(
                                    "it is a [%s] field in [%s] rather than [%s]",
                                    held.typeName(),
                                    shard.shardIdentifier(),
                                    child.dataType().typeName()
                                )
                            );
                        }
                    }
                }
            }
        });
    }

    /**
     * The context {@link EvalMapper#toEvaluatorContext(Layout, EvaluatorMapper.ToEvaluator)} evaluates the body in, which takes
     * everything but the layout from it: a full-text function of the body runs its query on the child documents of each page, so
     * the shards build it as a query of those documents rather than of the parents.
     */
    static EvaluatorMapper.ToEvaluator onChildDocuments(EvaluatorMapper.ToEvaluator parents) {
        return onChildDocuments(parents, null);
    }

    /** As above, and a query only matches the child documents of the nested field at {@code path} when it is not {@code null}. */
    static EvaluatorMapper.ToEvaluator onChildDocuments(EvaluatorMapper.ToEvaluator parents, @Nullable String path) {
        IndexedByShardId<EsPhysicalOperationProviders.ShardContext> children = parents.shardContexts()
            .map(
                shard -> shard instanceof EsPhysicalOperationProviders.DefaultShardContext context
                    ? (path == null ? context.childDocuments() : context.childDocuments(path))
                    : shard
            );
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                throw new UnsupportedOperationException("only the shard contexts of the children are taken from this context");
            }

            @Override
            public FoldContext foldCtx() {
                return parents.foldCtx();
            }

            @Override
            public IndexedByShardId<EsPhysicalOperationProviders.ShardContext> shardContexts() {
                return children;
            }

            @Override
            public PlannerSettings plannerSettings() {
                return parents.plannerSettings();
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                return parents.getAnalyzer(name);
            }
        };
    }
}
