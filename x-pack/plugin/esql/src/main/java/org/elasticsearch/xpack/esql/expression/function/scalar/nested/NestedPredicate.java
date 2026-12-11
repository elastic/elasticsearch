/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.query.LuceneQueryEvaluator.ShardConfig;
import org.elasticsearch.compute.lucene.query.LuceneQueryExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlConfigurationFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToText;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A {@link NestedAny} lowered to one boolean per parent, {@code null} where no child is {@code true} and one is {@code null}. Its
 * only child is the predicate body, whose child fields are loaded from the child documents. The parent {@code _doc} stays on the
 * page through {@link org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LoadNestedFromIndex} rather than as a column
 * the query names.
 */
public final class NestedPredicate extends EsqlConfigurationFunction {
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_any");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "NestedPredicate",
        NestedPredicate::new
    );

    private final String path;
    private final Expression body;
    /** Child fields of {@link #body}, in the order {@link NestedChildren} loads them. */
    private final List<Attribute> inputs;
    private final List<String> relativePaths;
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
        super(source, List.of(body), configuration);
        this.path = path;
        this.body = body;
        this.inputs = List.copyOf(inputs);
        this.relativePaths = List.copyOf(relativePaths);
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
            ((PlanStreamInput) in).configuration()
        );
    }

    /** Whether any expression of this node, not of its children, is a {@link NestedPredicate}. */
    public static boolean usedBy(QueryPlan<?> plan) {
        boolean[] found = { false };
        plan.forEachExpression(NestedPredicate.class, predicate -> found[0] = true);
        return found[0];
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
        out.writeString(path);
        out.writeNamedWriteable(body);
        out.writeNamedWriteableCollection(inputs);
        out.writeStringCollection(relativePaths);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public String path() {
        return path;
    }

    public Expression body() {
        return body;
    }

    public List<Attribute> inputs() {
        return inputs;
    }

    public List<String> relativePaths() {
        return relativePaths;
    }

    @Nullable
    public QueryBuilder queryBuilder() {
        return queryBuilder;
    }

    public NestedPredicate withQueryBuilder(QueryBuilder queryBuilder) {
        return new NestedPredicate(source(), path, body, inputs, relativePaths, queryBuilder, configuration());
    }

    /** The full names of the child fields this predicate reads. */
    public List<String> fieldNames() {
        return relativePaths.stream().map(relative -> path + "." + relative).toList();
    }

    /**
     * Conjuncts of the predicate over the child fields themselves.
     *
     * @param complete whether no conjunct was left out, so matching all of {@code conjuncts} is matching the predicate
     */
    public record ChildConjuncts(List<Expression> conjuncts, boolean complete) {}

    /**
     * The analyzer each full-text function of the body searches a child with when the children are read, by the full name of the
     * child. Lucene searches the field with the analyzers its mapping gives it, so a conjunct leaves the function to search the
     * field itself, which {@link #childConjuncts} does.
     */
    public Map<String, String> searchAnalyzers() {
        Map<NameId, String> names = new HashMap<>();
        for (int i = 0; i < inputs.size(); i++) {
            names.put(inputs.get(i).id(), fieldNames().get(i));
        }
        Map<String, String> analyzers = new HashMap<>();
        body.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (function.field() instanceof ToText toText && toText.valuesAnalyzer() != null && toText.field() instanceof Attribute child) {
                String name = names.get(child.id());
                if (name != null) {
                    analyzers.put(name, toText.valuesAnalyzer());
                }
            }
        });
        return analyzers;
    }

    /**
     * The top-level conjuncts of the predicate that read only child fields, each rewritten over the child fields themselves
     * for Lucene to match within each child document, with a full-text function searching the field itself. A conjunct that reads
     * anything else, or a child that a cast reads per index, is left out.
     */
    public ChildConjuncts childConjuncts() {
        Map<NameId, FieldAttribute> fields = new HashMap<>();
        List<String> names = fieldNames();
        for (int i = 0; i < inputs.size(); i++) {
            Attribute input = inputs.get(i);
            if (EsPhysicalOperationProviders.findUnionTypes(input) != null) {
                continue;
            }
            EsField field = new EsField(names.get(i), input.dataType(), Map.of(), true, EsField.TimeSeriesFieldType.NONE);
            fields.put(input.id(), new FieldAttribute(input.source(), names.get(i), field));
        }
        List<Expression> all = Predicates.splitAnd(body);
        List<Expression> conjuncts = new ArrayList<>();
        for (Expression conjunct : all) {
            if (conjunct.references().stream().allMatch(attribute -> fields.containsKey(attribute.id()))) {
                Expression searchingFields = conjunct.transformUp(
                    SingleFieldFullTextFunction.class,
                    SingleFieldFullTextFunction::searchingField
                );
                conjuncts.add(searchingFields.transformUp(Attribute.class, attribute -> fields.get(attribute.id())));
            }
        }
        return new ChildConjuncts(conjuncts, conjuncts.size() == all.size());
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    /**
     * Never {@code null} only for a body that gives every child exactly one non-{@code null} boolean. A body that is never
     * {@code null} can still give a child several values, as a boolean list or {@code COALESCE} over a multivalued field does,
     * and the reduction makes that child unknown.
     */
    @Override
    public Nullability nullable() {
        boolean oneValuePerChild = body instanceof IsNull
            || body instanceof IsNotNull
            || (body instanceof Literal literal && literal.value() instanceof Boolean);
        return oneValuePerChild ? Nullability.FALSE : Nullability.TRUE;
    }

    @Override
    public boolean foldable() {
        return false;
    }

    @Override
    protected TypeResolution resolveType() {
        return TypeResolution.TYPE_RESOLVED;
    }

    @Override
    protected NodeInfo<NestedPredicate> info() {
        return NodeInfo.create(this, NestedPredicate::new, path, body, inputs, relativePaths, queryBuilder, configuration());
    }

    @Override
    public NestedPredicate replaceChildren(List<Expression> newChildren) {
        return new NestedPredicate(source(), path, newChildren.getFirst(), inputs, relativePaths, queryBuilder, configuration());
    }

    /** The inputs are loaded from the child documents by {@link NestedChildren}, so they are not columns of the parent row. */
    @Override
    public AttributeSet references() {
        return body.references().subtract(AttributeSet.of(inputs));
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj)
            && obj instanceof NestedPredicate other
            && path.equals(other.path)
            && body.equals(other.body)
            && inputs.equals(other.inputs)
            && relativePaths.equals(other.relativePaths)
            && Objects.equals(queryBuilder, other.queryBuilder);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), path, body, inputs, relativePaths, queryBuilder);
    }

    /**
     * Searching a child row by row stands in for the search of its index only where the mapping searches it with the analyzer the
     * plan declares, so a search of any other child is refused when the children are read instead of giving other parents than
     * the mapping does.
     */
    private void checkSearchedChildrenAreSearchedAsAnalyzed(IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards) {
        Map<String, String> analyzers = searchAnalyzers();
        if (analyzers.isEmpty()) {
            return;
        }
        for (EsPhysicalOperationProviders.ShardContext shard : shards.iterable()) {
            for (Map.Entry<String, String> searched : analyzers.entrySet()) {
                MappedFieldType field = shard.mappingLookup().getFieldType(searched.getKey());
                if (SearchContextStats.searchesAsAnalyzed(field, searched.getValue()) == false) {
                    throw new IllegalArgumentException(
                        "NESTED_ANY cannot search ["
                            + searched.getKey()
                            + "] without Lucene: its mapping does not search it with the ["
                            + searched.getValue()
                            + "] analyzer a search of the children applies"
                    );
                }
            }
        }
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator) {
        if (queryBuilder != null) {
            return new LuceneQueryExpressionEvaluator.Factory(
                toEvaluator.shardContexts().map(shard -> new ShardConfig(shard.toQuery(queryBuilder), shard.searcher()))
            );
        }
        checkSearchedChildrenAreSearchedAsAnalyzed(toEvaluator.shardContexts());
        Layout layout = new Layout.Builder().append(inputs).build();
        ExpressionEvaluator.Factory predicate = EvalMapper.toEvaluatorContext(layout, toEvaluator).apply(body);
        List<DataType> types = inputs.stream().map(Attribute::dataType).toList();
        NestedChildren.Factory children = NestedChildren.factory(
            toEvaluator.shardContexts(),
            path,
            relativePaths,
            types,
            inputs.stream().map(EsPhysicalOperationProviders::findUnionTypes).toList(),
            toEvaluator.plannerSettings(),
            configuration()
        );
        int[] fieldChannels = new int[inputs.size()];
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
}
