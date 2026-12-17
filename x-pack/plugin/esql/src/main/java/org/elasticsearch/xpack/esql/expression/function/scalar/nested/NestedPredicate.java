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
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.query.LuceneQueryEvaluator.ShardConfig;
import org.elasticsearch.compute.lucene.query.LuceneQueryExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.AbstractScriptFieldType;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.query.QueryStringQueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.querydsl.query.QueryStringQuery;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.Options;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlConfigurationFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;

/**
 * A {@link NestedAny} lowered to one boolean per parent, {@code null} where no child is {@code true} and one is {@code null}. Its
 * only child is the predicate body, whose child fields are loaded from the child documents. The parent {@code _doc} stays on the
 * page through {@link org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LoadNestedFromIndex} rather than as a column
 * the query names.
 */
public final class NestedPredicate extends EsqlConfigurationFunction {
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_any");
    /** Nodes that search the child documents with the full-text functions of a body. */
    public static final TransportVersion FULL_TEXT = TransportVersion.fromName("esql_nested_any_full_text");
    /** Nodes that give the child documents to a body that searches them with {@code QSTR} and reads no child field. */
    public static final TransportVersion QUERY_STRING = TransportVersion.fromName("esql_nested_any_query_string");

    /**
     * The field of a term that names none, unless {@code default_field} names one. A shard would search the fields of its
     * {@code index.query.default_field} setting instead.
     */
    private static final String UNNAMED = "";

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

    /**
     * Conjuncts of the predicate over the child fields themselves.
     *
     * @param complete whether no conjunct was left out, so matching all of {@code conjuncts} is matching the predicate
     */
    public record ChildConjuncts(List<Expression> conjuncts, boolean complete) {}

    /**
     * The fields {@code queryString} searches, in sorted order. {@code QSTR} names them in its query string rather than as
     * expressions, so they are read from there to hold them to the rule every field of the body is held to.
     *
     * @throws IllegalArgumentException when its query is not constant or is null, when it does not name each field it searches,
     *                                  which a term without a field, a field pattern or a {@code quote_field_suffix} leave to the
     *                                  index to decide, or when its query does not parse
     */
    public static Set<String> queryStringFields(QueryString queryString) {
        Expression query = queryString.query();
        if (query.foldable() == false) {
            throw new IllegalArgumentException("NESTED_ANY requires a constant query in QSTR, found [" + query.sourceText() + "]");
        }
        Object value = query.fold(FoldContext.small());
        if (value == null) {
            throw new IllegalArgumentException("Query value cannot be null in [" + queryString.sourceText() + "]");
        }
        Set<String> fields = namesInQueryString(queryString.source(), BytesRefs.toString(value), (MapExpression) queryString.options());
        if (fields.stream().anyMatch(field -> field.equals(UNNAMED) || Regex.isSimpleMatchPattern(field))) {
            throw new IllegalArgumentException("NESTED_ANY requires QSTR to name each nested field it searches");
        }
        return fields;
    }

    /**
     * The names {@code query} resolves as fields, in sorted order, parsed as {@code query_string} parses it on a shard over a
     * context that records each field the query resolves. A term without a field is {@link #UNNAMED} unless the
     * {@code default_field} option names one.
     *
     * @throws IllegalArgumentException when the options hold a {@code quote_field_suffix}, or when the query does not parse
     */
    public static Set<String> namesInQueryString(Source source, String query, @Nullable MapExpression options) {
        Map<String, Object> parsed = new HashMap<>();
        if (options != null) {
            Options.populateMap(options, parsed, source, SECOND, QueryString.ALLOWED_OPTIONS);
        }
        if (parsed.containsKey(QueryStringQueryBuilder.QUOTE_FIELD_SUFFIX_FIELD.getPreferredName())) {
            throw new IllegalArgumentException(
                "NESTED_ANY does not support [" + QueryStringQueryBuilder.QUOTE_FIELD_SUFFIX_FIELD.getPreferredName() + "] in QSTR"
            );
        }
        // The analyzers decide the terms of each field, not which fields it searches, and only a shard knows the ones they name.
        parsed.remove(QueryStringQueryBuilder.ANALYZER_FIELD.getPreferredName());
        parsed.remove(QueryStringQueryBuilder.QUOTE_ANALYZER_FIELD.getPreferredName());
        parsed.putIfAbsent(QueryStringQueryBuilder.DEFAULT_FIELD_FIELD.getPreferredName(), UNNAMED);
        Set<String> fields = new TreeSet<>();
        try {
            new QueryStringFieldRecorder(fields).toQuery(new QueryStringQuery(source, query, Map.of(), parsed).toQueryBuilder());
        } catch (QueryShardException | IllegalArgumentException e) {
            throw new IllegalArgumentException("NESTED_ANY cannot read the fields of QSTR [" + query + "]: " + e.getMessage(), e);
        }
        return fields;
    }

    /**
     * The top-level conjuncts of the predicate that read only child fields, for Lucene to match within each child document. A
     * conjunct that reads anything else, or a child that a cast reads per index, is left out. An input that is not a field, as a
     * coordinator that binds the children as references sends it, is matched as the field of the child's name.
     */
    public ChildConjuncts childConjuncts() {
        Map<NameId, FieldAttribute> fields = new HashMap<>();
        for (int i = 0; i < inputs.size(); i++) {
            Attribute input = inputs.get(i);
            if (EsPhysicalOperationProviders.findUnionTypes(input) != null) {
                continue;
            }
            fields.put(input.id(), input instanceof FieldAttribute field ? field : childField(input, path + "." + relativePaths.get(i)));
        }
        List<Expression> all = Predicates.splitAnd(body);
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
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    /**
     * Never {@code null} only for a body that gives every child exactly one non-{@code null} boolean: {@code IS NULL},
     * {@code IS NOT NULL}, a boolean literal, a full-text function, which Lucene answers for each child document, or the
     * negation of one of them. A body that is never {@code null} can still give a child several values, as a boolean list or
     * {@code COALESCE} over a multivalued field does, and the reduction makes that child unknown.
     */
    @Override
    public Nullability nullable() {
        return oneValuePerChild(body) ? Nullability.FALSE : Nullability.TRUE;
    }

    private static boolean oneValuePerChild(Expression body) {
        return body instanceof IsNull
            || body instanceof IsNotNull
            || (body instanceof Literal literal && literal.value() instanceof Boolean)
            || body instanceof FullTextFunction
            || (body instanceof Not not && oneValuePerChild(not.field()));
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

    @Override
    public ExpressionEvaluator.Factory toEvaluator(EvaluatorMapper.ToEvaluator toEvaluator) {
        if (queryBuilder != null) {
            return new LuceneQueryExpressionEvaluator.Factory(
                toEvaluator.shardContexts().map(shard -> new ShardConfig(shard.toQuery(queryBuilder), shard.searcher()))
            );
        }
        checkSearchesIndexedChildren(toEvaluator.shardContexts());
        Layout layout = new Layout.Builder().append(inputs).build();
        ExpressionEvaluator.Factory predicate = EvalMapper.toEvaluatorContext(layout, onChildDocuments(toEvaluator)).apply(body);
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
        // The child documents follow the fields in the pages NestedChildren reads. A body with no fields is constant, unless a
        // full-text function in it, such as QSTR, searches the child documents.
        boolean constant = inputs.isEmpty() && body.anyMatch(FullTextFunction.class::isInstance) == false;
        int[] fieldChannels = new int[constant ? 0 : inputs.size() + 1];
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

    /**
     * A full-text function of the body runs its query on the child documents, which a runtime field under the nested path is not
     * computed for: it is computed from the parent document. Searching one is refused rather than matching nothing. Analysis refuses
     * the runtime fields it resolves, so this refuses one that a shard defines after the query is planned. {@code QSTR} searches
     * the fields its query string names.
     * <p>
     * A shard that holds a child as a key of a {@code flattened} field indexes its text, which the children read converted to the
     * child's type. Searching the text of a child that is not a string would match values the converted child does not hold, so it
     * is refused.
     */
    private void checkSearchesIndexedChildren(IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards) {
        checkSearchesIndexedChildren("NESTED_ANY", body, shards);
        body.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (function.field() instanceof FieldAttribute child && DataType.isString(child.dataType()) == false) {
                checkNotAKey(shards, function, child);
            }
        });
        body.forEachDown(QueryString.class, function -> {
            for (String field : queryStringFields(function)) {
                checkIndexed("NESTED_ANY", function, field, shards);
            }
        });
    }

    /** The error for a search the child documents cannot serve, named after the {@code command} that expands them. */
    public static IllegalArgumentException cannotSearch(String command, FullTextFunction function, String field, String reason) {
        return new IllegalArgumentException(
            Strings.format("%s cannot search [%s] with [%s]: %s", command, field, function.functionName(), reason)
        );
    }

    static void checkSearchesIndexedChildren(
        String command,
        Expression body,
        IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards
    ) {
        body.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (function.field() instanceof FieldAttribute child) {
                checkIndexed(command, function, child.fieldName().string(), shards);
            }
        });
    }

    private static void checkIndexed(
        String command,
        FullTextFunction function,
        String field,
        IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards
    ) {
        for (EsPhysicalOperationProviders.ShardContext shard : shards.iterable()) {
            if (shard.fieldType(field) instanceof AbstractScriptFieldType) {
                throw cannotSearch(command, function, field, Strings.format("it is a runtime field in [%s]", shard.shardIdentifier()));
            }
        }
    }

    private void checkNotAKey(
        IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards,
        SingleFieldFullTextFunction function,
        FieldAttribute child
    ) {
        String field = child.fieldName().string();
        for (EsPhysicalOperationProviders.ShardContext shard : shards.iterable()) {
            if (shard instanceof EsPhysicalOperationProviders.DefaultShardContext context
                && context.executionContext().nestedLookup().getNestedMappers().containsKey(path)
                && shard.fieldType(field) instanceof FlattenedFieldMapper.KeyedFlattenedFieldType) {
                throw cannotSearch(
                    "NESTED_ANY",
                    function,
                    field,
                    Strings.format(
                        "it is a key of a flattened field in [%s], which holds text rather than [%s] values",
                        shard.shardIdentifier(),
                        child.dataType().typeName()
                    )
                );
            }
        }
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
