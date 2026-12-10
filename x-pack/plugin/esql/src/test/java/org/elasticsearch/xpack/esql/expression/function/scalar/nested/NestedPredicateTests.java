/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.store.Directory;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.test.NoOpReleasable;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.query.MatchNoneQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteSurrogateExpressions;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicateSerializationTests.analyzedPredicate;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;

public class NestedPredicateTests extends ESTestCase {
    private static final String QUERY = "FROM ne | WHERE NESTED_ANY(CLAMP(items.qty, 1, 5) > 2) | LIMIT 10";
    private static final String EVALUABLE_QUERY = "FROM ne | WHERE NESTED_ANY(items.qty > 2) | LIMIT 10";
    private final MapperServiceTestCase mappers = new MapperServiceTestCase() {};

    public void testBodyIsTheOnlyChild() {
        NestedPredicate predicate = analyzedPredicate(QUERY);
        assertThat(predicate.children(), equalTo(List.of(predicate.body())));
    }

    public void testExpressionRewritesReachTheBody() {
        NestedPredicate predicate = analyzedPredicate(QUERY);
        assertThat(predicate.body().anyMatch(SurrogateExpression.class::isInstance), is(true));

        Expression rewritten = predicate.transformDown(Expression.class, SubstituteSurrogateExpressions::rule);

        assertThat(rewritten, instanceOf(NestedPredicate.class));
        NestedPredicate rewrittenPredicate = (NestedPredicate) rewritten;
        assertThat(rewrittenPredicate.body().anyMatch(SurrogateExpression.class::isInstance), is(false));
        assertThat(rewrittenPredicate.body(), not(equalTo(predicate.body())));
        assertThat(rewrittenPredicate.path(), equalTo(predicate.path()));
        assertThat(rewrittenPredicate.inputs(), equalTo(predicate.inputs()));
        assertThat(rewrittenPredicate.relativePaths(), equalTo(predicate.relativePaths()));
        assertThat(rewrittenPredicate.configuration(), equalTo(predicate.configuration()));
    }

    public void testInputsAreNotReferencesOfTheParentRow() {
        NestedPredicate predicate = analyzedPredicate(QUERY);
        assertThat(predicate.body().references(), is(not(empty())));
        assertThat(predicate.references(), is(empty()));
    }

    public void testAPredicateOverAChildFieldCanBeNull() {
        assertThat(analyzedPredicate(EVALUABLE_QUERY).nullable(), is(Nullability.TRUE));
    }

    public void testAPredicateThatIsNeverNullIsNeverNull() {
        assertThat(analyzedPredicate("FROM ne | WHERE NESTED_ANY(items.qty IS NULL) | LIMIT 10").nullable(), is(Nullability.FALSE));
        assertThat(analyzedPredicate("FROM ne | WHERE NESTED_ANY(items, true) | LIMIT 10").nullable(), is(Nullability.FALSE));
    }

    public void testAPredicateThatIsNeverNullButCanBeMultivaluedCanBeNull() {
        assertThat(analyzedPredicate("FROM ne | WHERE NESTED_ANY(items, [true, false]) | LIMIT 10").nullable(), is(Nullability.TRUE));
        assertThat(
            analyzedPredicate("FROM ne | WHERE NESTED_ANY(COALESCE(items.qty > 2, [true, false])) | LIMIT 10").nullable(),
            is(Nullability.TRUE)
        );
    }

    public void testReplacingTheChildKeepsEveryOtherArgument() {
        NestedPredicate predicate = analyzedPredicate(QUERY).withQueryBuilders(QueryBuilders.matchAllQuery(), new MatchNoneQueryBuilder());
        Expression newBody = new Literal(Source.EMPTY, true, DataType.BOOLEAN);

        NestedPredicate replaced = predicate.replaceChildren(List.of(newBody));

        assertThat(replaced.body(), equalTo(newBody));
        assertThat(replaced.path(), equalTo(predicate.path()));
        assertThat(replaced.inputs(), equalTo(predicate.inputs()));
        assertThat(replaced.relativePaths(), equalTo(predicate.relativePaths()));
        assertThat(replaced.queryBuilder(), equalTo(predicate.queryBuilder()));
        assertThat(replaced.unknownQueryBuilder(), equalTo(predicate.unknownQueryBuilder()));
        assertThat(replaced.configuration(), equalTo(predicate.configuration()));
    }

    public void testAQueryForUnknownChildrenChangesWhatThePredicateEqualsAndHashes() {
        NestedPredicate twoValued = analyzedPredicate(QUERY).withQueryBuilder(QueryBuilders.matchAllQuery());
        NestedPredicate threeValued = twoValued.withQueryBuilders(QueryBuilders.matchAllQuery(), new MatchNoneQueryBuilder());

        assertThat(threeValued, not(equalTo(twoValued)));
        assertThat(threeValued.hashCode(), not(equalTo(twoValued.hashCode())));
    }

    public void testAQueryChangesWhatThePredicateEqualsAndHashes() {
        NestedPredicate predicate = analyzedPredicate(QUERY);
        NestedPredicate withQuery = predicate.withQueryBuilder(QueryBuilders.matchAllQuery());

        assertThat(withQuery, not(equalTo(predicate)));
        assertThat(withQuery.hashCode(), not(equalTo(predicate.hashCode())));
        assertThat(withQuery, equalTo(predicate.withQueryBuilder(QueryBuilders.matchAllQuery())));
        assertThat(withQuery.hashCode(), equalTo(predicate.withQueryBuilder(QueryBuilders.matchAllQuery()).hashCode()));
    }

    public void testRewritingTheChildrenToTheSameExpressionsChangesNothing() {
        NestedPredicate predicate = analyzedPredicate(QUERY);
        assertThat(predicate.replaceChildren(predicate.children()), equalTo(predicate));
    }

    public void testChildrenAreReadWithThePlannerSettingsOfTheContext() {
        NestedPredicate predicate = analyzedPredicate(EVALUABLE_QUERY);
        Holder<Integer> requested = new Holder<>(0);
        EvaluatorMapper.ToEvaluator context = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                throw new UnsupportedOperationException();
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }

            @Override
            public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                return EmptyIndexedByShardId.instance();
            }

            @Override
            public PlannerSettings plannerSettings() {
                requested.set(requested.get() + 1);
                return PlannerSettings.DEFAULTS;
            }
        };

        assertThat(predicate.toEvaluator(context), is(notNullValue()));
        assertThat(requested.get(), equalTo(1));
    }

    public void testTheBodyIsBuiltThroughTheAnalyzerLookupOfTheContext() {
        NestedPredicate predicate = analyzedPredicate(
            "FROM ne | WHERE NESTED_ANY(LENGTH(TOP_SNIPPETS(items.sku, \"a\", {\"analyzer\": \"whitespace\"})) > 0) | LIMIT 10"
        );
        List<String> requested = new ArrayList<>();
        EvaluatorMapper.ToEvaluator context = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                throw new UnsupportedOperationException();
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }

            @Override
            public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                return EmptyIndexedByShardId.instance();
            }

            @Override
            public PlannerSettings plannerSettings() {
                return PlannerSettings.DEFAULTS;
            }

            @Override
            public Analyzer getAnalyzer(String name) {
                requested.add(name);
                return new StandardAnalyzer();
            }
        };

        assertThat(predicate.toEvaluator(context), is(notNullValue()));
        assertThat(requested, equalTo(List.of("whitespace")));
    }

    public void testAContextWithoutPlannerSettingsIsAnError() {
        NestedPredicate predicate = analyzedPredicate(EVALUABLE_QUERY);
        EvaluatorMapper.ToEvaluator context = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                throw new UnsupportedOperationException();
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }

            @Override
            public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                return EmptyIndexedByShardId.instance();
            }
        };

        expectThrows(UnsupportedOperationException.class, () -> predicate.toEvaluator(context));
    }

    public void testEveryConjunctOverChildFieldsIsKeptOverTheChildFieldsThemselves() {
        NestedPredicate predicate = analyzedPredicate("FROM ne | WHERE NESTED_ANY(items.sku == \"a\" AND items.qty > 1) | LIMIT 10");

        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();

        assertThat(childConjuncts.complete(), is(true));
        assertThat(childConjuncts.conjuncts(), hasSize(2));
        assertThat(
            childConjuncts.conjuncts().stream().flatMap(conjunct -> conjunct.references().stream()).map(Object::getClass).toList(),
            contains(FieldAttribute.class, FieldAttribute.class)
        );
    }

    public void testConjunctsOverChildFieldsKeepTheChildMapping() {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(items.title == \"ring\") | LIMIT 10");

        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();

        assertThat(childConjuncts.conjuncts(), hasSize(1));
        FieldAttribute title = as(childConjuncts.conjuncts().getFirst().references().iterator().next(), FieldAttribute.class);
        assertThat(title.fieldName().string(), equalTo("items.title"));
        TextEsField field = as(title.field(), TextEsField.class);
        assertThat(field.analyzerName(), equalTo("english"));
        assertThat(field.positionIncrementGap(), is(50));
    }

    public void testAConjunctOverAReferenceInputIsKeptOverTheChildField() {
        NestedPredicate predicate = boundOverReferences(analyzedPredicate("FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | LIMIT 10"));

        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();

        assertThat(childConjuncts.complete(), is(true));
        assertThat(childConjuncts.conjuncts(), hasSize(1));
        FieldAttribute sku = as(childConjuncts.conjuncts().getFirst().references().iterator().next(), FieldAttribute.class);
        assertThat(sku.fieldName().string(), equalTo("items.sku"));
    }

    public void testOnlyTopLevelConjunctsAreSplit() {
        NestedPredicate predicate = analyzedPredicate("FROM ne | WHERE NESTED_ANY(items.sku == \"a\" OR items.qty > 1) | LIMIT 10");

        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();

        assertThat(childConjuncts.complete(), is(true));
        assertThat(childConjuncts.conjuncts(), hasSize(1));
    }

    public void testAConjunctOverAnAttributeThatIsNotAChildFieldIsLeftOut() {
        NestedPredicate predicate = withParentFieldConjunct(analyzedPredicate("FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | LIMIT 10"));

        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();

        assertThat(childConjuncts.complete(), is(false));
        assertThat(childConjuncts.conjuncts(), hasSize(1));
        assertThat(
            childConjuncts.conjuncts().getFirst().references().stream().map(r -> ((FieldAttribute) r).name()).toList(),
            contains("items.sku")
        );
    }

    public void testNoConjunctIsKeptWhenEveryOneReadsAnAttributeThatIsNotAChildField() {
        NestedPredicate predicate = analyzedPredicate("FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | LIMIT 10");
        NestedPredicate onlyTheParent = new NestedPredicate(
            predicate.source(),
            predicate.path(),
            parentFieldConjunct(),
            predicate.inputs(),
            predicate.relativePaths(),
            null,
            predicate.configuration()
        );

        NestedPredicate.ChildConjuncts childConjuncts = onlyTheParent.childConjuncts();

        assertThat(childConjuncts.complete(), is(false));
        assertThat(childConjuncts.conjuncts(), is(empty()));
    }

    public void testAFullTextConjunctIsHandedToLuceneOverTheChildField() {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | LIMIT 10");

        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();

        assertThat(childConjuncts.complete(), is(true));
        Match match = (Match) childConjuncts.conjuncts().getFirst();
        assertThat(match.field(), instanceOf(FieldAttribute.class));
        assertThat(((FieldAttribute) match.field()).name(), equalTo("items.note"));
        assertThat(match.isRuntimeSearch(), is(false));
    }

    public void testAFullTextConjunctBesideAnotherConjunctIsKept() {
        NestedPredicate predicate = analyzedPredicate("FROM ne | WHERE NESTED_ANY(MATCH(items.sku, \"a\") AND items.qty > 1) | LIMIT 10");

        NestedPredicate.ChildConjuncts childConjuncts = predicate.childConjuncts();

        assertThat(childConjuncts.conjuncts(), hasSize(2));
        assertThat(childConjuncts.conjuncts().getFirst(), instanceOf(Match.class));
    }

    public void testNestedAnyAddsNoScoreForTheSearchesInItsBody() {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | LIMIT 10");

        assertThat(FullTextFunction.containsScoringSearch(predicate.body()), is(true));
        assertThat(FullTextFunction.containsScoringSearch(new Not(Source.EMPTY, predicate)), is(false));
    }

    public void testSearchingAChildThatIsARuntimeFieldOnTheShardIsRefused() throws IOException {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | LIMIT 10");
        // The shard defines the planned text child as a runtime field, as it does when one is added after the query is planned.
        assertRefusedOnShard(
            predicate,
            RUNTIME_NOTE_MAPPING,
            shard -> "NESTED_ANY cannot search [items.note] with [MATCH]: it is a runtime field in [" + shard + "]"
        );
    }

    public void testSearchingAChildThatIsAFlattenedKeyOfAnotherTypeOnTheShardIsRefused() throws IOException {
        NestedPredicate predicate = analyzedPredicate("FROM ne_attrs | WHERE NESTED_ANY(MATCH(items.attrs.score, \"x\")) | LIMIT 10");
        assertRefusedOnShard(
            predicate,
            FLATTENED_ATTRS_MAPPING,
            shard -> anotherTypeRefusal("items.attrs.score", "keyword", shard, "long")
        );
    }

    public void testSearchingAChildMappedWithAnotherTypeOnTheShardIsRefused() throws IOException {
        NestedPredicate predicate = analyzedPredicate("FROM ne_attrs | WHERE NESTED_ANY(MATCH(items.attrs.score, \"x\")) | LIMIT 10");
        // The shard maps the planned long child as a keyword, as it does when the mapping changes after the query is planned.
        assertRefusedOnShard(predicate, """
            { "_doc": { "properties": { "items": { "type": "nested", "properties": {
              "attrs": { "properties": { "score": { "type": "keyword" } } } } } } } }
            """, shard -> anotherTypeRefusal("items.attrs.score", "keyword", shard, "long"));
    }

    public void testSearchingATextChildMappedAsAKeywordOnTheShardIsAllowed() throws IOException {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | LIMIT 10");
        withShard("""
            { "_doc": { "properties": { "items": { "type": "nested", "properties": { "note": { "type": "keyword" } } } } } }
            """, shard -> assertThat(predicate.toEvaluator(toEvaluator(new IndexedByShardIdFromSingleton<>(shard))), is(notNullValue())));
    }

    private static String anotherTypeRefusal(String field, String shardType, String shard, String columnType) {
        return "NESTED_ANY cannot search ["
            + field
            + "] with [MATCH]: it is a ["
            + shardType
            + "] field in ["
            + shard
            + "] rather than ["
            + columnType
            + "]";
    }

    public void testSearchingAChildThatIsAFlattenedKeyOfAKeywordColumnOnTheShardIsAllowed() throws IOException {
        NestedPredicate predicate = analyzedPredicate("FROM ne_attrs | WHERE NESTED_ANY(MATCH(items.attrs.label, \"x\")) | LIMIT 10");
        withShard(
            FLATTENED_ATTRS_MAPPING,
            shard -> assertThat(predicate.toEvaluator(toEvaluator(new IndexedByShardIdFromSingleton<>(shard))), is(notNullValue()))
        );
    }

    public void testSearchingAFlattenedKeyOnAShardWhereThePathIsNotNestedIsAllowed() throws IOException {
        NestedPredicate predicate = analyzedPredicate("FROM ne_attrs | WHERE NESTED_ANY(MATCH(items.attrs.score, \"x\")) | LIMIT 10");
        // The shard maps no nested objects at the path, so it gives its parents no children to search.
        withShard("""
            { "_doc": { "properties": { "items": { "properties": { "attrs": { "type": "flattened" } } } } } }
            """, shard -> assertThat(predicate.toEvaluator(toEvaluator(new IndexedByShardIdFromSingleton<>(shard))), is(notNullValue())));
    }

    private static final String RUNTIME_NOTE_MAPPING = """
        {
          "_doc": {
            "runtime": { "items.note": { "type": "keyword" } },
            "properties": { "items": { "type": "nested", "properties": { "qty": { "type": "long" } } } }
          }
        }
        """;

    private static final String FLATTENED_ATTRS_MAPPING = """
        { "_doc": { "properties": { "items": { "type": "nested", "properties": { "attrs": { "type": "flattened" } } } } } }
        """;

    private void assertRefusedOnShard(NestedPredicate predicate, String mapping, Function<String, String> message) throws IOException {
        withShard(mapping, shard -> {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> predicate.toEvaluator(toEvaluator(new IndexedByShardIdFromSingleton<>(shard)))
            );
            assertThat(e.getMessage(), equalTo(message.apply(shard.shardIdentifier())));
        });
    }

    private void withShard(String mapping, Consumer<EsPhysicalOperationProviders.DefaultShardContext> test) throws IOException {
        MapperService mapperService = mappers.createMapperService(mapping);
        try (Directory directory = newDirectory()) {
            new IndexWriter(directory, new IndexWriterConfig()).close();
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                SearchExecutionContext context = mappers.createSearchExecutionContext(mapperService, newSearcher(reader));
                test.accept(new EsPhysicalOperationProviders.DefaultShardContext(0, new NoOpReleasable(), context, AliasFilter.EMPTY));
            }
        } finally {
            mapperService.close();
        }
    }

    private static EvaluatorMapper.ToEvaluator toEvaluator(IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shards) {
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                throw new UnsupportedOperationException();
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }

            @Override
            public IndexedByShardId<? extends EsPhysicalOperationProviders.ShardContext> shardContexts() {
                return shards;
            }

            @Override
            public PlannerSettings plannerSettings() {
                return PlannerSettings.DEFAULTS;
            }
        };
    }

    /** {@code predicate} with its inputs bound as {@link ReferenceAttribute}s, as a coordinator without fields in the body binds them. */
    public static NestedPredicate boundOverReferences(NestedPredicate predicate) {
        Map<NameId, Attribute> references = new HashMap<>();
        for (Attribute input : predicate.inputs()) {
            references.put(
                input.id(),
                new ReferenceAttribute(input.source(), null, input.name(), input.dataType(), input.nullable(), input.id(), false)
            );
        }
        return new NestedPredicate(
            predicate.source(),
            predicate.path(),
            predicate.body().transformUp(Attribute.class, attribute -> references.getOrDefault(attribute.id(), attribute)),
            predicate.inputs().stream().map(input -> references.get(input.id())).toList(),
            predicate.relativePaths(),
            null,
            predicate.configuration()
        );
    }

    public static NestedPredicate withParentFieldConjunct(NestedPredicate predicate) {
        return new NestedPredicate(
            predicate.source(),
            predicate.path(),
            new And(Source.EMPTY, predicate.body(), parentFieldConjunct()),
            predicate.inputs(),
            predicate.relativePaths(),
            null,
            predicate.configuration()
        );
    }

    private static Expression parentFieldConjunct() {
        return new Equals(Source.EMPTY, new ReferenceAttribute(Source.EMPTY, "id", DataType.KEYWORD), Literal.keyword(Source.EMPTY, "x"));
    }

    public void testTheMapperPassesTheSettingsItWasGiven() {
        PlannerSettings settings = PlannerSettings.DEFAULTS;
        EvaluatorMapper.ToEvaluator withSettings = EvalMapper.toEvaluatorContext(
            FoldContext.small(),
            new Layout.Builder().build(),
            EmptyIndexedByShardId.instance(),
            null,
            settings
        );
        assertThat(withSettings.plannerSettings(), sameInstance(settings));

        EvaluatorMapper.ToEvaluator without = EvalMapper.toEvaluatorContext(
            FoldContext.small(),
            new Layout.Builder().build(),
            EmptyIndexedByShardId.instance(),
            null
        );
        expectThrows(UnsupportedOperationException.class, without::plannerSettings);
    }
}
