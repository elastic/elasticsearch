/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class PruningConditionsTests extends ESTestCase {

    public static FieldAttribute attr(String name) {
        return new FieldAttribute(
            Source.EMPTY,
            name,
            new EsField(name, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }

    public static Expression eqCond(Attribute a, String value) {
        return new Equals(Source.EMPTY, a, new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD));
    }

    public static EsRelation esRel(List<Attribute> attrs) {
        return new EsRelation(Source.EMPTY, "idx", IndexMode.STANDARD, Map.of(), Map.of(), Map.of(), attrs);
    }

    public static ExternalRelation extRel(List<Attribute> attrs) {
        var meta = new SimpleSourceMetadata(ExternalSchema.fieldsOf(attrs), "parquet", "s3://b/f.parquet", null, null, Map.of(), Map.of());
        return new ExternalRelation(Source.EMPTY, meta.location(), meta, attrs, FileList.UNRESOLVED, Map.of());
    }

    public void testOpacityCopiesAndNodeString() {
        FieldAttribute a = attr("k");
        Expression c1 = eqCond(attr("u"), "v1");
        Expression c2 = eqCond(a, "v2");

        EsRelation baseEsRel = esRel(List.of(a));
        EsSourceExec baseEsExec = new EsSourceExec(baseEsRel);
        ExternalRelation baseExtRel = extRel(List.of(a));
        ExternalSourceExec baseExtExec = baseExtRel.toPhysicalExec();

        List<QueryPlan<?>> bases = List.of(baseEsRel, baseEsExec, baseExtRel, baseExtExec);
        for (QueryPlan<?> base : bases) {
            assertThat(base.nodeString(), not(containsString("[pruning=")));
            PrunableSource one = ((PrunableSource) base).withPruningConditions(List.of(c1));
            PrunableSource two = one.withPruningConditions(List.of(c1, c2));
            assertEquals(List.of(c1, c2), two.pruningConditions());
            assertSame(one, one.withPruningConditions(List.of()));
            assertSame(one, one.withPruningConditions(List.of(c1)));
            assertSame(one.pruningConditionsHolder(), one.withPruningConditions(List.of(c1)).pruningConditionsHolder());
            assertEquals(List.of(c1), PruningConditions.of(List.of(c1, c1)).conditions());
            assertThat(((QueryPlan<?>) one).nodeString(), containsString("[pruning="));
            assertNotEquals(base, one);
            assertNotEquals(base.hashCode(), one.hashCode());

            QueryPlan<?> plan = (QueryPlan<?>) one;
            AtomicInteger baseVisited = new AtomicInteger();
            base.forEachExpression(e -> baseVisited.incrementAndGet());
            AtomicInteger visited = new AtomicInteger();
            plan.forEachExpression(e -> {
                assertThat(e, not(equalTo(c1)));
                visited.incrementAndGet();
            });
            assertEquals("forEachExpression must ignore pruningConditions", baseVisited.get(), visited.get());
            assertEquals("references must ignore pruningConditions", base.references(), plan.references());
            assertEquals(plan, plan.transformExpressionsDown(Equals.class, e -> {
                fail("transformExpressionsDown must not visit pruningConditions");
                return e;
            }));

            FieldAttribute renamed = attr("k2");
            QueryPlan<?> rewritten = plan.transformExpressionsDown(FieldAttribute.class, fa -> fa.equals(a) ? renamed : fa);
            assertEquals(List.of(renamed), rewritten.output());
            assertEquals(List.of(c1), ((PrunableSource) rewritten).pruningConditions());
        }

        assertEquals(
            List.of(c1),
            baseEsRel.withPruningConditions(List.of(c1)).withSlices(SliceSelection.of(List.of("0"))).pruningConditions()
        );
        assertEquals(List.of(c1), baseEsRel.withPruningConditions(List.of(c1)).withAttributes(List.of(a)).pruningConditions());
        assertEquals(
            List.of(c1),
            baseEsExec.withPruningConditions(List.of(c1)).withQuery(new TermQueryBuilder("x", "y")).pruningConditions()
        );
        assertEquals(
            List.of(c1),
            baseExtRel.withPruningConditions(List.of(c1)).withAttributes(List.of(a)).toPhysicalExec().pruningConditions()
        );
        assertEquals(
            List.of(c1),
            baseExtExec.withPruningConditions(List.of(c1)).withPushedLimit(10).withSplits(List.of()).pruningConditions()
        );
    }

    public void testPlannerUtilsEsFilterRestampingPreservesPruningConditions() {
        FieldAttribute a = attr("k");
        Expression cond = eqCond(a, "v1");
        FragmentExec fragment = new FragmentExec(
            Source.EMPTY,
            esRel(List.of(a)).withPruningConditions(List.of(cond)),
            new TermQueryBuilder("es_f", "yes"),
            1
        );

        LocalLogicalPlanOptimizer logicalOpt = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), SearchStats.EMPTY, EsqlFlags.DEFAULTS)
        );
        LocalPhysicalPlanOptimizer noopPhysicalOpt = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                EsqlFlags.DEFAULTS,
                EsqlTestUtils.TEST_CFG,
                FoldContext.small(),
                SearchStats.EMPTY,
                null
            )
        ) {
            @Override
            public PhysicalPlan localOptimize(PhysicalPlan plan) {
                return plan;
            }
        };

        PhysicalPlan local = PlannerUtils.localPlan(fragment, logicalOpt, noopPhysicalOpt, new PlanTimeProfile());
        List<EsSourceExec> srcs = local.collect(EsSourceExec.class);
        assertEquals(1, srcs.size());
        EsSourceExec src = srcs.getFirst();
        assertEquals(List.of(cond), src.pruningConditions());
        assertEquals(new TermQueryBuilder("es_f", "yes"), src.query());
        assertTrue(local.collect(EsQueryExec.class).isEmpty());
    }
}
