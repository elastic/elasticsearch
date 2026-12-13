/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.query.LuceneQueryEvaluator.ShardConfig;
import org.elasticsearch.compute.lucene.query.LuceneQueryExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.NestedObjectMapper;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.Rewriteable;
import org.elasticsearch.index.query.SearchExecutionContext;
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
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlConfigurationFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.session.Configuration;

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
    /**
     * An exact query over this nested field's child documents that every child the predicate keeps matches. A source that runs the
     * predicate over the child documents applies it natively, and {@link #body} holds only the conjuncts it does not cover. Unlike
     * {@link #queryBuilder} it does not decide a parent by itself. It is not serialized.
     */
    @Nullable
    private final QueryBuilder childFilter;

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
        @Nullable QueryBuilder childFilter,
        Configuration configuration
    ) {
        super(source, List.of(body), configuration);
        this.path = path;
        this.body = body;
        this.inputs = List.copyOf(inputs);
        this.relativePaths = List.copyOf(relativePaths);
        this.queryBuilder = queryBuilder;
        this.childFilter = childFilter;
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
        return new NestedPredicate(source(), path, body, inputs, relativePaths, queryBuilder, childFilter, configuration());
    }

    @Nullable
    public QueryBuilder childFilter() {
        return childFilter;
    }

    /**
     * Applies {@code childFilter} and replaces the body with the conjuncts it does not cover. Inputs the new body does not read are
     * dropped, so those fields are not loaded.
     */
    public NestedPredicate withChildFilter(QueryBuilder childFilter, Expression body) {
        AttributeSet used = body.references();
        List<Attribute> keptInputs = new ArrayList<>();
        List<String> keptPaths = new ArrayList<>();
        for (int i = 0; i < inputs.size(); i++) {
            if (used.contains(inputs.get(i))) {
                keptInputs.add(inputs.get(i));
                keptPaths.add(relativePaths.get(i));
            }
        }
        return new NestedPredicate(source(), path, body, keptInputs, keptPaths, queryBuilder, childFilter, configuration());
    }

    /**
     * {@link #childFilter} as a query over the child documents of {@code context}'s shard, built inside this nested field's scope.
     * A single-value check treats a nested field as missing until the scope says the query matches that field's child documents.
     * {@link SearchExecutionContext#toQuery} replaces the nested scope before it rewrites, and adds the filter that hides nested
     * documents, which would drop the children this query has to match, so the scope is set around {@link Rewriteable#rewrite} and
     * {@link QueryBuilder#toQuery} directly. A shard that does not map the path has no children.
     */
    public Query childQuery(SearchExecutionContext context) {
        NestedObjectMapper mapper = context.nestedLookup().getNestedMappers().get(path);
        if (mapper == null) {
            return new MatchNoDocsQuery("unmapped nested field [" + path + "]");
        }
        context.nestedScope().nextLevel(mapper);
        try {
            Query query = Rewriteable.rewrite(childFilter, context, true).toQuery(context);
            return query == null ? new MatchNoDocsQuery("No query left after rewrite.") : query;
        } catch (IOException e) {
            throw new QueryShardException(context, "failed to create nested child query: {}", e, e.getMessage());
        } finally {
            context.nestedScope().previousLevel();
        }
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
     * The top-level conjuncts of the predicate that read only child fields, each rewritten over the child fields themselves
     * for Lucene to match within each child document. A conjunct that reads anything else, or a child that a cast reads per
     * index, is left out.
     */
    public ChildConjuncts childConjuncts() {
        Map<NameId, FieldAttribute> fields = childFieldAttributes();
        List<Expression> all = Predicates.splitAnd(body);
        List<Expression> conjuncts = new ArrayList<>();
        for (Expression conjunct : all) {
            Expression rewritten = overChildFields(conjunct, fields);
            if (rewritten != null) {
                conjuncts.add(rewritten);
            }
        }
        return new ChildConjuncts(conjuncts, conjuncts.size() == all.size());
    }

    /**
     * {@code conjunct}, a conjunct of the body, rewritten over the child fields themselves, or {@code null} when it reads anything
     * but a child field, or a child that a cast reads per index.
     */
    @Nullable
    public Expression overChildFields(Expression conjunct) {
        return overChildFields(conjunct, childFieldAttributes());
    }

    @Nullable
    private static Expression overChildFields(Expression conjunct, Map<NameId, FieldAttribute> fields) {
        if (conjunct.references().stream().allMatch(attribute -> fields.containsKey(attribute.id())) == false) {
            return null;
        }
        return conjunct.transformUp(Attribute.class, attribute -> fields.get(attribute.id()));
    }

    private Map<NameId, FieldAttribute> childFieldAttributes() {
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
        return fields;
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
        return NodeInfo.create(this, NestedPredicate::new, path, body, inputs, relativePaths, queryBuilder, childFilter, configuration());
    }

    @Override
    public NestedPredicate replaceChildren(List<Expression> newChildren) {
        return new NestedPredicate(
            source(),
            path,
            newChildren.getFirst(),
            inputs,
            relativePaths,
            queryBuilder,
            childFilter,
            configuration()
        );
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
            && Objects.equals(queryBuilder, other.queryBuilder)
            && Objects.equals(childFilter, other.childFilter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), path, body, inputs, relativePaths, queryBuilder, childFilter);
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator) {
        if (childFilter != null) {
            throw new IllegalStateException("a predicate with a child filter is evaluated over child documents by the source");
        }
        if (queryBuilder != null) {
            return new LuceneQueryExpressionEvaluator.Factory(
                toEvaluator.shardContexts().map(shard -> new ShardConfig(shard.toQuery(queryBuilder), shard.searcher()))
            );
        }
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
