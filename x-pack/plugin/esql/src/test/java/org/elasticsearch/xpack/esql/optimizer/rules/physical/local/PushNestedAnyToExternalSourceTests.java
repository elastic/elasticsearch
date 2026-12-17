/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedPredicateFilter;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

/**
 * What {@link PushFiltersToSource} does with a {@code NESTED_ANY} over a dataset: it reaches the source's pushdown, and only a
 * translation the source answers exactly takes it out of the {@code FilterExec}, because nothing else evaluates it there.
 */
public class PushNestedAnyToExternalSourceTests extends ESTestCase {

    public void testExactTranslationIsRemovedFromTheFilterAndCarriedOnTheSource() {
        NestedPredicate predicate = predicate();
        PhysicalPlan planned = applyRule(new FilterExec(SRC, externalSource(), predicate), registry(Pushability.YES, true));

        ExternalSourceExec source = as(planned, ExternalSourceExec.class);
        NestedFilter filter = as(source.pushedFilter(), NestedFilter.class);
        assertThat(filter.predicates(), equalTo(List.of(predicate)));
        assertThat(source.pushedExpressions(), equalTo(List.of()));
    }

    public void testNegatedExactTranslationIsAlsoRemoved() {
        Expression negated = new Not(SRC, predicate());
        PhysicalPlan planned = applyRule(new FilterExec(SRC, externalSource(), negated), registry(Pushability.YES, true));

        ExternalSourceExec source = as(planned, ExternalSourceExec.class);
        assertThat(as(source.pushedFilter(), NestedFilter.class).predicates(), equalTo(List.of(((Not) negated).field())));
    }

    public void testRecheckFailsThePlan() {
        assertRefuses(Pushability.RECHECK, true, "NESTED_ANY over [answers] cannot be pushed to the [parquet] source");
    }

    public void testRefusedTranslationFailsThePlan() {
        assertRefuses(Pushability.NO, true, "NESTED_ANY over [answers] cannot be pushed to the [parquet] source");
    }

    /** A format with no pushdown at all leaves the predicate where nothing evaluates it, so it is refused the same way. */
    public void testSourceWithoutPushdownFailsThePlan() {
        FilterExec filterExec = new FilterExec(SRC, externalSource(), predicate());
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        registry.registerLazy("parquet", (settings, blockFactory) -> new StubReader(null, false), null, null);

        Exception e = expectThrows(IllegalArgumentException.class, () -> applyRule(filterExec, registry));
        assertThat(e.getMessage(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    /** The guard: a reader that does not run what it was handed must not have the predicate dropped from the plan. */
    public void testReaderThatDoesNotRunNestedPredicatesFailsThePlan() {
        assertRefuses(Pushability.YES, false, "the [parquet] source does not run the predicates its pushdown took");
    }

    /**
     * The second half of the guard: a reader may answer {@code appliesNestedPredicates()} and still mint a filter that
     * carries no predicate to run. The predicate is then out of the plan with nothing evaluating it, so this is refused too.
     */
    public void testReaderThatCarriesNoNestedPredicateFailsThePlan() {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        FilterPushdownSupport swallows = filters -> new FilterPushdownSupport.PushdownResult("opaque", List.of(), List.of());
        FormatReader reader = new StubReader(swallows, true);
        registry.registerLazy("parquet", (settings, blockFactory) -> reader, null, null);

        FilterExec filterExec = new FilterExec(SRC, externalSource(), predicate());
        Exception e = expectThrows(IllegalArgumentException.class, () -> applyRule(filterExec, registry));
        assertThat(
            e.getMessage(),
            containsString("[parquet] pushdown dropped NESTED_ANY over [answers] from the plan without putting it on its filter")
        );
    }

    /**
     * A source that takes one {@code NESTED_ANY} and drops the other leaves the second with nothing evaluating it, so the
     * count of predicates that reached the source has to cover every one dropped.
     */
    public void testNestedPredicateDroppedWithoutReachingTheSourceFailsThePlan() {
        NestedPredicate answers = predicate();
        NestedPredicate tags = new NestedPredicate(
            SRC,
            "tags",
            new Equals(SRC, TAG, new Literal(SRC, new BytesRef("x"), DataType.KEYWORD)),
            List.of(TAG),
            List.of("name"),
            null,
            EsqlTestUtils.TEST_CFG
        );
        FilterExec filterExec = new FilterExec(SRC, externalSource(), new And(SRC, answers, tags));

        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        FilterPushdownSupport takesFirst = filters -> new FilterPushdownSupport.PushdownResult(
            new NestedFilter(List.of(answers), List.of()),
            List.of(),
            List.of()
        );
        FormatReader reader = new StubReader(takesFirst, true);
        registry.registerLazy("parquet", (settings, blockFactory) -> reader, null, null);

        Exception e = expectThrows(IllegalArgumentException.class, () -> applyRule(filterExec, registry));
        assertThat(e.getMessage(), containsString("[parquet] pushdown dropped NESTED_ANY over [answers] from the plan"));
    }

    /**
     * A source that already carries a pushed filter is not pushed into again, so the predicate stays in the {@code FilterExec}.
     * Its own predicates cover the count, which is why the kept-conjunct check cannot be left to the count alone.
     */
    public void testSourceThatAlreadyHasAPushedFilterFailsThePlan() {
        NestedPredicate predicate = predicate();
        ExternalSourceExec pushed = externalSource().withPushedFilter(new NestedFilter(List.of(predicate), List.of()));

        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> applyRule(new FilterExec(SRC, pushed, predicate), registry(Pushability.YES, true))
        );
        assertThat(e.getMessage(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    public void testNestedPredicateBesideOrdinaryConjuncts() {
        NestedPredicate predicate = predicate();
        Expression ordinary = new Equals(SRC, SALARY, new Literal(SRC, 100, DataType.INTEGER));
        FilterExec filterExec = new FilterExec(SRC, externalSource(), new And(SRC, predicate, ordinary));

        PhysicalPlan planned = applyRule(filterExec, registry(Pushability.YES, true));

        ExternalSourceExec source = as(planned, ExternalSourceExec.class);
        NestedFilter filter = as(source.pushedFilter(), NestedFilter.class);
        assertThat(filter.predicates(), equalTo(List.of(predicate)));
        assertThat(filter.expressions(), equalTo(List.of(ordinary)));
        assertThat(source.pushedExpressions(), equalTo(List.of(ordinary)));
    }

    /** The ordinary conjunct is kept, the nested one is taken: the remaining filter holds the ordinary conjunct alone. */
    public void testOrdinaryConjunctIsKeptBesideATakenNestedPredicate() {
        NestedPredicate predicate = predicate();
        Expression ordinary = new Equals(SRC, SALARY, new Literal(SRC, 100, DataType.INTEGER));
        FilterExec filterExec = new FilterExec(SRC, externalSource(), new And(SRC, predicate, ordinary));

        PhysicalPlan planned = applyRule(filterExec, registry(Pushability.YES, true, List.of(ordinary)));

        FilterExec kept = as(planned, FilterExec.class);
        assertThat(kept.condition(), equalTo(ordinary));
        assertThat(as(kept.child(), ExternalSourceExec.class).pushedFilter(), instanceOf(NestedFilter.class));
    }

    /** The rule only reads a dataset's pushdown, so a predicate over an index is left to the Lucene rules untouched. */
    public void testIndexQueryIsUnchanged() {
        FilterExec filterExec = new FilterExec(
            SRC,
            new EsQueryExec(SRC, "ne", IndexMode.STANDARD, List.of(), null, null, null, List.of()),
            predicate()
        );

        LocalPhysicalOptimizerContext ctx = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            EsqlTestUtils.TEST_CFG,
            FoldContext.small(),
            SearchStats.EMPTY
        );
        assertThat(new PushFiltersToSource().apply(filterExec, ctx), sameInstance(filterExec));
    }

    private static void assertRefuses(Pushability pushability, boolean appliesNested, String message) {
        FilterExec filterExec = new FilterExec(SRC, externalSource(), predicate());
        FormatReaderRegistry registry = registry(pushability, appliesNested);

        Exception e = expectThrows(IllegalArgumentException.class, () -> applyRule(filterExec, registry));
        assertThat(e.getMessage(), containsString(message));
    }

    private static final Source SRC = Source.EMPTY;
    private static final Attribute TYPE = new ReferenceAttribute(SRC, "answers.type", DataType.KEYWORD);
    private static final Attribute TTL = new ReferenceAttribute(SRC, "answers.ttl", DataType.LONG);
    private static final Attribute TAG = new ReferenceAttribute(SRC, "tags.name", DataType.KEYWORD);
    private static final FieldAttribute SALARY = new FieldAttribute(
        SRC,
        "salary",
        new EsField("salary", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
    );

    /** A bound {@code NESTED_ANY} as the dataset bind leaves it: element fields as synthetic references of the body. */
    private static NestedPredicate predicate() {
        Expression body = new And(
            SRC,
            new StartsWith(SRC, TYPE, new Literal(SRC, new BytesRef("c"), DataType.KEYWORD)),
            new Equals(SRC, TTL, new Literal(SRC, 60L, DataType.LONG))
        );
        return new NestedPredicate(SRC, "answers", body, List.of(TYPE, TTL), List.of("type", "ttl"), null, EsqlTestUtils.TEST_CFG);
    }

    private static ExternalSourceExec externalSource() {
        return new ExternalSourceExec(
            SRC,
            "file:///test.parquet",
            "parquet",
            List.of(SALARY),
            Map.of(ErrorPolicy.CONFIG_ERROR_MODE, "null_field"),
            Map.of(),
            /* pushedFilter = */ null,
            /* estimatedRowSize = */ null
        ).withDeclaredReadSpec(DeclaredReadSpec.of(Map.of(), Map.of(), Set.of()));
    }

    private static PhysicalPlan applyRule(FilterExec filterExec, FormatReaderRegistry registry) {
        LocalPhysicalOptimizerContext ctx = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            EsqlTestUtils.TEST_CFG,
            FoldContext.small(),
            SearchStats.EMPTY,
            new ExternalOptimizerContext(registry)
        );
        return new PushFiltersToSource().apply(filterExec, ctx);
    }

    private static FormatReaderRegistry registry(Pushability nested, boolean appliesNested) {
        return registry(nested, appliesNested, List.of());
    }

    private static FormatReaderRegistry registry(Pushability nested, boolean appliesNested, List<Expression> kept) {
        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        FormatReader reader = new StubReader(support(nested, kept), appliesNested);
        registry.registerLazy("parquet", (settings, blockFactory) -> reader, null, null);
        return registry;
    }

    /**
     * The pushdown of a format that takes {@code NESTED_ANY} at {@code nested} and every other conjunct exactly, keeping the
     * conjuncts of {@code kept} in the remainder as a recheck would. It stands in for the parquet support, which lives in a
     * plugin this module cannot depend on.
     */
    private static FilterPushdownSupport support(Pushability nested, List<Expression> kept) {
        return filters -> {
            List<NestedPredicate> predicates = new ArrayList<>();
            List<Expression> pushed = new ArrayList<>();
            List<Expression> remainder = new ArrayList<>();
            for (Expression filter : filters) {
                Expression inner = filter instanceof Not not ? not.field() : filter;
                if (inner instanceof NestedPredicate predicate) {
                    if (nested == Pushability.YES) {
                        predicates.add(predicate);
                    } else {
                        remainder.add(filter);
                    }
                } else {
                    pushed.add(filter);
                    if (kept.contains(filter)) {
                        remainder.add(filter);
                    }
                }
            }
            if (predicates.isEmpty() && pushed.isEmpty()) {
                return FilterPushdownSupport.PushdownResult.none(filters);
            }
            return new FilterPushdownSupport.PushdownResult(new NestedFilter(predicates, pushed), pushed, remainder);
        };
    }

    /**
     * The smallest pushed filter that carries a {@code NESTED_ANY}: the predicates the reader runs and the ordinary conjuncts
     * beside them. It counts them for the rule's guard, which the opaque filters of the other pushdown tests cannot do.
     */
    private record NestedFilter(List<NestedPredicate> predicates, List<Expression> expressions) implements NestedPredicateFilter {

        @Override
        public int nestedPredicateCount() {
            return predicates.size();
        }
    }

    /**
     * A reader whose only interesting answers are the pair the rule consults: the pushdown it offers, and whether it runs the
     * nested predicates it is handed. Everything else stays unimplemented so accidental use during a rule pass is loud.
     */
    private record StubReader(FilterPushdownSupport support, boolean appliesNestedPredicates) implements NoConfigFormatReader {

        @Override
        public FilterPushdownSupport filterPushdownSupport() {
            return support;
        }

        @Override
        public boolean dropsRowsUnderPushedFilter() {
            return true;
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String formatName() {
            return "parquet";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public void close() {}
    }
}
