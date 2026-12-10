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
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.AbstractScriptFieldType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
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
     * children. Lucene cannot tell a parent whose children are all {@code false} from one with a {@code null} child, so without
     * {@link #unknownQueryBuilder} it is only set where that makes no difference to the result. It is not serialized: each node
     * decides from its own shards.
     */
    @Nullable
    private final QueryBuilder queryBuilder;
    /**
     * The nested query that matches exactly the parents with an unknown child, where {@link #queryBuilder} does not match, or
     * {@code null}. With both queries Lucene gives the {@code null} results too, so the predicate can be evaluated by Lucene where
     * {@code false} and {@code null} differ. Not serialized, like {@link #queryBuilder}.
     */
    @Nullable
    private final QueryBuilder unknownQueryBuilder;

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
        @Nullable QueryBuilder unknownQueryBuilder,
        Configuration configuration
    ) {
        super(source, path, body, inputs, relativePaths, configuration);
        this.queryBuilder = queryBuilder;
        this.unknownQueryBuilder = unknownQueryBuilder;
    }

    private NestedPredicate(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readString(),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList(),
            null,
            ((PlanStreamInput) in).configuration()
        );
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
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Nullable
    public QueryBuilder queryBuilder() {
        return queryBuilder;
    }

    @Nullable
    public QueryBuilder unknownQueryBuilder() {
        return unknownQueryBuilder;
    }

    public NestedPredicate withQueryBuilder(QueryBuilder queryBuilder) {
        return withQueryBuilders(queryBuilder, null);
    }

    public NestedPredicate withQueryBuilders(QueryBuilder queryBuilder, @Nullable QueryBuilder unknownQueryBuilder) {
        return new NestedPredicate(source(), path(), body(), inputs(), relativePaths(), queryBuilder, unknownQueryBuilder, configuration());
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
            unknownQueryBuilder,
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
            unknownQueryBuilder,
            configuration()
        );
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj)
            && Objects.equals(queryBuilder, ((NestedPredicate) obj).queryBuilder)
            && Objects.equals(unknownQueryBuilder, ((NestedPredicate) obj).unknownQueryBuilder);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), queryBuilder, unknownQueryBuilder);
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator) {
        if (queryBuilder != null) {
            ExpressionEvaluator.Factory matching = luceneEvaluator(toEvaluator, queryBuilder);
            if (unknownQueryBuilder == null) {
                return matching;
            }
            ExpressionEvaluator.Factory unknown = luceneEvaluator(toEvaluator, unknownQueryBuilder);
            return new ExpressionEvaluator.Factory() {
                @Override
                public ExpressionEvaluator get(DriverContext context) {
                    ExpressionEvaluator matches = matching.get(context);
                    boolean success = false;
                    try {
                        ExpressionEvaluator evaluator = new NestedPredicateLuceneEvaluator(
                            context.blockFactory(),
                            matches,
                            unknown.get(context)
                        );
                        success = true;
                        return evaluator;
                    } finally {
                        if (success == false) {
                            Releasables.closeExpectNoException(matches);
                        }
                    }
                }
            };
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
                NestedChildren read = children.get(context);
                ExpressionEvaluator eval = predicate.get(context);
                return new NestedPredicateEvaluator(context, read, eval, fieldChannels);
            }
        };
    }

    private static ExpressionEvaluator.Factory luceneEvaluator(EvaluatorMapper.ToEvaluator toEvaluator, QueryBuilder query) {
        return new LuceneQueryExpressionEvaluator.Factory(
            toEvaluator.shardContexts().map(shard -> new ShardConfig(shard.toQuery(query), shard.searcher()))
        );
    }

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
