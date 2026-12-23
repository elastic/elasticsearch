/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountDistinct;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.aggregate.UnaryAggregateFunction;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Div;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

//@TestLogging(value = "org.elasticsearch.xpack.esql:TRACE", reason = "debug")
public class DeduplicateAggsTests extends AbstractLogicalPlanOptimizerTests {

    public DeduplicateAggsTests(VersionMode versionMode) {
        super(versionMode);
    }

    public static <T extends UnaryAggregateFunction> void aggFieldName(Expression exp, Class<T> aggType, String fieldName) {
        var alias = as(exp, Alias.class);
        var af = as(alias.child(), aggType);
        var field = af.field();
        var name = field.foldable() ? BytesRefs.toString(field.fold(FoldContext.small())) : Expressions.name(field);
        assertThat(name, is(fieldName));
    }

    public static <T> T aliased(Expression exp, Class<T> clazz) {
        var alias = as(exp, Alias.class);
        return as(alias.child(), clazz);
    }

    /**
     * {@snippet lang="text":
     * Project[[s{r}#4 AS d, s{r}#4, last_name{f}#21, first_name{f}#18]]
     * \_Limit[1000[INTEGER]]
     *   \_Aggregate[[last_name{f}#21, first_name{f}#18],[SUM(salary{f}#22) AS s, last_name{f}#21, first_name{f}#18]]
     *     \_EsRelation[test][_meta_field{f}#23, emp_no{f}#17, first_name{f}#18, ..]
     * }
     */
    public void testCombineProjectionWithDuplicateAggregation() {
        var plan = plan("""
            from test
            | stats s = sum(salary), d = sum(salary), c = sum(salary) by last_name, first_name
            | keep d, s, last_name, first_name
            """);

        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("d", "s", "last_name", "first_name"));
        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        assertThat(Expressions.names(agg.aggregates()), contains("s", "last_name", "first_name"));
        assertThat(Alias.unwrap(agg.aggregates().get(0)), instanceOf(Sum.class));
        assertThat(Expressions.names(agg.groupings()), contains("last_name", "first_name"));
    }

    /**
     * Expects
     * {@snippet lang="text":
     * Project[[c1{r}#4, c1{r}#4 AS c2#6, c1{r}#4 AS cs#8, c1{r}#4 AS cm#10, c1{r}#4 AS cexp#12]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_Aggregate[[],[COUNT(1[INTEGER],true[BOOLEAN],PT0S[TIME_DURATION]) AS c1#4]]
     *     \_EsRelation[test][_meta_field{f}#19, emp_no{f}#13, first_name{f}#14, ..]
     * }
     */
    public void testEliminateDuplicateAggsCountAll() {
        var plan = plan("""
              from test
            | stats c1 = count(1), c2 = count(2), cs = count(*), cm = count(), cexp = count("123")
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("c1", "c2", "cs", "cm", "cexp"));
        // c1 is a reference, c2/cs/cm/cexp are aliases to c1
        as(projections.get(0), ReferenceAttribute.class);
        assertThat(Expressions.name(aliased(projections.get(1), ReferenceAttribute.class)), is("c1"));
        assertThat(Expressions.name(aliased(projections.get(2), ReferenceAttribute.class)), is("c1"));
        assertThat(Expressions.name(aliased(projections.get(3), ReferenceAttribute.class)), is("c1"));
        assertThat(Expressions.name(aliased(projections.get(4), ReferenceAttribute.class)), is("c1"));
        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("c1"));
        aggFieldName(aggs.get(0), Count.class, "1");
        var source = as(agg.child(), EsRelation.class);
    }

    /**
     * Expects
     * {@snippet lang="text":
     * Project[[a{r}#5, b{r}#9, $$max(salary)_+_3>$COUNT$2{r}#46 AS d, $$count(salary)_->$MIN$3{r}#47 AS e, $$avg(salary)_+_m
     * >$MAX$1{r}#45 AS g]]
     * \_Eval[[$$$$avg(salary)_+_m>$AVG$0$SUM$0{r}#48 / $$max(salary)_+_3>$COUNT$2{r}#46 AS $$avg(salary)_+_m>$AVG$0, $$avg(
     * salary)_+_m>$AVG$0{r}#44 + $$avg(salary)_+_m>$MAX$1{r}#45 AS a, $$avg(salary)_+_m>$MAX$1{r}#45 + 3[INTEGER] +
     * 3.141592653589793[DOUBLE] + $$max(salary)_+_3>$COUNT$2{r}#46 AS b]]
     *   \_Limit[1000[INTEGER]]
     *     \_Aggregate[[w{r}#28],[SUM(salary{f}#39) AS $$$$avg(salary)_+_m>$AVG$0$SUM$0, MAX(salary{f}#39) AS $$avg(salary)_+_m>$MAX$1
     * , COUNT(salary{f}#39) AS $$max(salary)_+_3>$COUNT$2, MIN(salary{f}#39) AS $$count(salary)_->$MIN$3]]
     *       \_Eval[[languages{f}#37 % 2[INTEGER] AS w]]
     *         \_EsRelation[test][_meta_field{f}#40, emp_no{f}#34, first_name{f}#35, ..]
     * }
     */
    public void testStatsExpOverAggsWithScalarAndDuplicateAggs() {
        var plan = optimizedPlan("""
            from test
            | stats a = avg(salary) + max(salary),
                    b = max(salary) + 3 + PI() + count(salary),
                    c = count(salary) - min(salary),
                    d = count(salary),
                    e = min(salary),
                    f = max(salary),
                    g = max(salary)
                    by w = languages % 2
            | keep a, b, d, e, g
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("a", "b", "d", "e", "g"));
        var refA = Alias.unwrap(projections.get(0));
        var refB = Alias.unwrap(projections.get(1));
        var refD = Alias.unwrap(projections.get(2));
        var refE = Alias.unwrap(projections.get(3));
        var refG = Alias.unwrap(projections.get(4));

        var eval = as(project.child(), Eval.class);
        var fields = eval.fields();
        // avg = Sum/Count
        assertThat(Expressions.name(fields.get(0)), containsString("AVG"));
        assertThat(Alias.unwrap(fields.get(0)), instanceOf(Div.class));
        // avg + max
        assertThat(Expressions.name(fields.get(1)), is("a"));
        var add = as(Alias.unwrap(fields.get(1)), Add.class);
        var max_salary = add.right();
        assertThat(Expressions.attribute(fields.get(1)), is(Expressions.attribute(refA)));

        assertThat(Expressions.name(fields.get(2)), is("b"));
        assertThat(Expressions.attribute(fields.get(2)), is(Expressions.attribute(refB)));

        add = as(Alias.unwrap(fields.get(2)), Add.class);
        add = as(add.left(), Add.class);
        add = as(add.left(), Add.class);
        assertThat(Expressions.attribute(max_salary), is(Expressions.attribute(add.left())));

        var limit = as(eval.child(), Limit.class);

        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        var sum = as(Alias.unwrap(aggs.get(0)), Sum.class);

        assertThat(Expressions.attribute(aggs.get(1)), is(Expressions.attribute(max_salary)));
        var max = as(Alias.unwrap(aggs.get(1)), Max.class);
        var count = as(Alias.unwrap(aggs.get(2)), Count.class);
        var min = as(Alias.unwrap(aggs.get(3)), Min.class);

        eval = as(agg.child(), Eval.class);
        fields = eval.fields();
        assertThat(Expressions.name(fields.get(0)), is("w"));
    }

    /**
     * Expects
     * {@snippet lang="text":
     * Project[[c1{r}#9, cx{r}#12, c1{r}#9 AS cs#14, cx{r}#12 AS cy#17]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_Aggregate[[],[COUNT(1[INTEGER],true[BOOLEAN],PT0S[TIME_DURATION]) AS c1#9, COUNT(x{r}#4,true[BOOLEAN],PT0S[TIME_DURATION]
     * ) AS cx#12]]
     *     \_Eval[[1[INTEGER] AS x#4]]
     *       \_EsRelation[test][_meta_field{f}#24, emp_no{f}#18, first_name{f}#19, ..]
     * }
     */
    public void testEliminateDuplicateAggsWithAliasedFields() {
        var plan = plan("""
              from test
            | eval x = 1
            | eval y = x
            | stats c1 = count(1), cx = count(x), cs = count(*), cy = count(y)
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("c1", "cx", "cs", "cy"));
        // c1 and cx are references, cs is alias to c1, cy is alias to cx
        as(projections.get(0), ReferenceAttribute.class);
        as(projections.get(1), ReferenceAttribute.class);
        assertThat(Expressions.name(aliased(projections.get(2), ReferenceAttribute.class)), is("c1"));
        assertThat(Expressions.name(aliased(projections.get(3), ReferenceAttribute.class)), is("cx"));
        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("c1", "cx"));
        aggFieldName(aggs.get(0), Count.class, "1");
        aggFieldName(aggs.get(1), Count.class, "x");
        var eval = as(agg.child(), Eval.class);
    }

    /**
     * Expects
     * {@snippet lang="text":
     * Project[[min{r}#1385, max{r}#1388, min{r}#1385 AS min2, max{r}#1388 AS max2, gender{f}#1398]]
     * \_Limit[1000[INTEGER]]
     *   \_Aggregate[[gender{f}#1398],[MIN(salary{f}#1401) AS min, MAX(salary{f}#1401) AS max, gender{f}#1398]]
     *     \_EsRelation[test][_meta_field{f}#1402, emp_no{f}#1396, first_name{f}#..]
     * }
     */
    public void testEliminateDuplicateAggsMixed() {
        var plan = plan("""
              from test
            | stats min = min(salary), max = max(salary), min2 = min(salary), max2 = max(salary) by gender
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("min", "max", "min2", "max2", "gender"));
        as(projections.get(0), ReferenceAttribute.class);
        as(projections.get(1), ReferenceAttribute.class);
        assertThat(Expressions.name(aliased(projections.get(2), ReferenceAttribute.class)), is("min"));
        assertThat(Expressions.name(aliased(projections.get(3), ReferenceAttribute.class)), is("max"));

        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("min", "max", "gender"));
        aggFieldName(aggs.get(0), Min.class, "salary");
        aggFieldName(aggs.get(1), Max.class, "salary");
        var source = as(agg.child(), EsRelation.class);
    }

    /**
     * Expects
     * {@snippet lang="text":
     * Project[[max(x){r}#11, max(x){r}#11 AS max(y), max(x){r}#11 AS max(z)]]
     * \_Limit[1000[INTEGER]]
     *   \_Aggregate[[],[MAX(salary{f}#21) AS max(x)]]
     *     \_EsRelation[test][_meta_field{f}#22, emp_no{f}#16, first_name{f}#17, ..]
     * }
     */
    public void testEliminateDuplicateAggsNonCount() {
        var plan = plan("""
            from test
            | eval x = salary
            | eval y = x
            | eval z = y
            | stats max(x), max(y), max(z)
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("max(x)", "max(y)", "max(z)"));
        as(projections.get(0), ReferenceAttribute.class);
        assertThat(Expressions.name(aliased(projections.get(1), ReferenceAttribute.class)), is("max(x)"));
        assertThat(Expressions.name(aliased(projections.get(2), ReferenceAttribute.class)), is("max(x)"));

        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("max(x)"));
        aggFieldName(aggs.get(0), Max.class, "salary");
        var source = as(agg.child(), EsRelation.class);
    }

    /**
     * Expects
     * {@snippet lang="text":
     * Limit[1000[INTEGER]]
     * \_Aggregate[[salary{f}#12],[salary{f}#12, salary{f}#12 AS x]]
     *   \_EsRelation[test][_meta_field{f}#13, emp_no{f}#7, first_name{f}#8, ge..]
     * }
     */
    public void testEliminateDuplicateRenamedGroupings() {
        var plan = plan("""
            from test
            | eval x = salary
            | stats by salary, x
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var relation = as(agg.child(), EsRelation.class);

        assertThat(Expressions.names(agg.groupings()), contains("salary"));
        assertThat(Expressions.names(agg.aggregates()), contains("salary", "x"));
    }

    /**
     * Expects
     * {@snippet lang="text":
     * Project[[a{r}#5, c{r}#8]]
     * \_Eval[[null[INTEGER] AS x]]
     *   \_EsRelation[test][_meta_field{f}#15, emp_no{f}#9, first_name{f}#10, g..]
     * }
     */
    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/100634")
    public void testEliminateDuplicateAggWithNull() {
        var plan = plan("""
              from test
            | eval x = null + 1
            | stats a = avg(x), c = count(x)
            """);
        fail("Awaits fix");
    }

    /**
     * {@snippet lang="text":
     * Project[[a{r}#8, b{r}#12, c{r}#15, c{r}#15 AS d#18]]
     * \_Eval[[a{r}#8 + a{r}#8 AS b#12]]
     *   \_Limit[1000[INTEGER],false,false]
     *     \_Aggregate[[],[COUNT(scalerank{f}#21,true[BOOLEAN],PT0S[TIME_DURATION]) AS a#8,
     *     COUNTDISTINCT(scalerank{f}#21,true[BOOLEAN],PT0S[TIME_DURATION],10[INTEGER]) AS c#15]]
     *       \_EsRelation[airports][abbrev{f}#19, city{f}#25, city_location{f}#26, coun..]
     * }
     */
    public void testAggsDeduplication() {
        String query = """
                FROM airports
                | rename scalerank AS x
                | stats  a = count(x), b = count(x) + count(x), c = count_distinct(x, 10), d = count_distinct(x, 10 + 1 - 1)
            """;

        LogicalPlan plan = planAirports(query);
        Project project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(projections, hasSize(4));
        var a = as(projections.get(0), ReferenceAttribute.class);
        var b = as(projections.get(1), ReferenceAttribute.class);
        var c = as(projections.get(2), ReferenceAttribute.class);
        var d = as(projections.get(3), Alias.class);

        assertEquals("a", a.name());
        assertEquals("b", b.name());
        assertEquals("c", c.name());
        assertEquals("d", d.name());
        assertEquals("c", as(d.child(), ReferenceAttribute.class).name());

        Eval eval = as(project.child(), Eval.class);
        assertThat(eval.fields(), hasSize(1));
        var bEval = as(eval.fields().getFirst(), Alias.class);
        var bAdd = as(bEval.child(), Add.class);

        assertEquals("a", as(bAdd.left(), ReferenceAttribute.class).name());
        assertEquals("a", as(bAdd.right(), ReferenceAttribute.class).name());
        assertEquals("b", bEval.name());

        Limit limit = as(eval.child(), Limit.class);
        Aggregate agg = as(limit.child(), Aggregate.class);

        assertThat(agg.aggregates(), hasSize(2));
        var countAlias = as(agg.aggregates().get(0), Alias.class);
        var countDistinctAliasFirst = as(agg.aggregates().get(1), Alias.class);

        var count = as(countAlias.child(), Count.class);
        var countDistinct = as(countDistinctAliasFirst.child(), CountDistinct.class);

        assertEquals("a", countAlias.name());
        assertEquals("c", countDistinctAliasFirst.name());
        assertEquals("scalerank", as(count.field(), FieldAttribute.class).name());
        assertEquals("scalerank", as(countDistinct.field(), FieldAttribute.class).name());
    }

    /**
     * {@snippet lang="text":
     * Project[[MAX(y){r}#16, 2* MAX(a){r}#18]]
     * \_Eval[[MAX(y){r}#16 * 2[INTEGER] AS 2* MAX(a)#18]]
     *   \_Limit[1000[INTEGER],false,false]
     *     \_Aggregate[[],[MAX(scalerank{f}#21,true[BOOLEAN],PT0S[TIME_DURATION]) AS MAX(y)#16]]
     *       \_EsRelation[airports][abbrev{f}#19, city{f}#25, city_location{f}#26, coun..]
     * }
     */
    public void testAggsDeduplicationWithComplicatedAliasChains() {
        String query = """
                FROM airports
                | RENAME scalerank AS x
                | EVAL y = x, z = x
                | RENAME z AS a
                | STATS MAX(y), 2* MAX(a)
            """;

        LogicalPlan plan = planAirports(query);
        Project project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(projections, hasSize(2));

        var firstResult = as(projections.get(0), ReferenceAttribute.class);
        var secondResult = as(projections.get(1), ReferenceAttribute.class);
        assertEquals("MAX(y)", firstResult.name());
        assertEquals("2* MAX(a)", secondResult.name());

        var eval = as(project.child(), Eval.class);
        var outputs = eval.output();
        assertThat(outputs, hasSize(2));

        assertEquals("MAX(y)", as(outputs.get(0), ReferenceAttribute.class).name());
        assertEquals("2* MAX(a)", as(outputs.get(1), ReferenceAttribute.class).name());
        assertThat(eval.fields(), hasSize(1));
        var twoMax = as(eval.fields().getFirst(), Alias.class);
        var mul = as(twoMax.child(), Mul.class);
        assertEquals("MAX(y)", as(mul.left(), ReferenceAttribute.class).name());
        assertEquals(2, as(mul.right(), Literal.class).value());
        assertEquals("2* MAX(a)", twoMax.name());

        var aggregates = as(as(eval.child(), Limit.class).child(), Aggregate.class).aggregates();
        assertThat(aggregates, hasSize(1));
        var agg = as(aggregates.getFirst(), Alias.class);
        assertEquals("MAX(y)", agg.name());
        var maxY = as(agg.child(), Max.class);
        assertEquals("scalerank", as(maxY.field(), FieldAttribute.class).name());
    }

    /**
     * {@snippet lang="text":
     * Project[[COUNT(y){r}#7, 2 * COUNT(scalerank){r}#9, y{r}#5]]
     * \_Eval[[COUNT(y){r}#7 * 2[INTEGER] AS 2 * COUNT(scalerank)#9]]
     *   \_Limit[1000[INTEGER],false,false]
     *     \_Aggregate[[scalerank{f}#13],[COUNT(scalerank{f}#13,true[BOOLEAN],PT0S[TIME_DURATION]) AS COUNT(y)#7, scalerank{f}#13 AS y
     * #5]]
     *       \_EsRelation[airports][abbrev{f}#11, city{f}#17, city_location{f}#18, coun..]
     * }
     */
    public void testAggsDeduplicationInByClauses() {
        String query = """
                FROM airports
                | STATS COUNT(y), 2 * COUNT(scalerank) BY y = scalerank
            """;

        LogicalPlan plan = planAirports(query);
        Project project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(projections, hasSize(3));

        assertEquals("COUNT(y)", as(projections.get(0), ReferenceAttribute.class).name());
        assertEquals("2 * COUNT(scalerank)", as(projections.get(1), ReferenceAttribute.class).name());
        assertEquals("y", as(projections.get(2), ReferenceAttribute.class).name());

        var eval = as(project.child(), Eval.class);

        assertThat(eval.fields(), hasSize(1));
        var evalAlias = as(eval.fields().getFirst(), Alias.class);
        var mul = as(evalAlias.child(), Mul.class);
        assertEquals("COUNT(y)", as(mul.left(), ReferenceAttribute.class).name());
        assertEquals(2, as(mul.right(), Literal.class).value());
        assertEquals("2 * COUNT(scalerank)", evalAlias.name());

        var aggregates = as(as(eval.child(), Limit.class).child(), Aggregate.class).aggregates();
        assertThat(aggregates, hasSize(2));

        var countAlias = as(aggregates.getFirst(), Alias.class);
        assertEquals("COUNT(y)", countAlias.name());
        var countField = as(countAlias.child(), Count.class).field();
        assertEquals("scalerank", as(countField, FieldAttribute.class).name());
        assertEquals("scalerank", as(as(aggregates.get(1), Alias.class).child(), FieldAttribute.class).name());
    }

    /**
     * {@snippet lang="text":
     * Project[[a{r}#5, b{r}#9, c{r}#13]]
     * \_Eval[[a{r}#5 * 2[INTEGER] AS b#9]]
     *   \_Limit[1000[INTEGER],false,false]
     *     \_Aggregate[[],[COUNT(scalerank{f}#16,scalerank{f}#16 > 7[INTEGER],PT0S[TIME_DURATION]) AS a#5, COUNTDISTINCT(scalerank{f}#
     * 16,true[BOOLEAN],PT0S[TIME_DURATION]) AS c#13]]
     *       \_EsRelation[airports][abbrev{f}#14, city{f}#20, city_location{f}#21, coun..]
     * }
     */
    public void testDuplicatedAggsWithSameCannonicalizationInWhereCondition() {
        String query = """
                FROM airports
                | STATS a = COUNT(scalerank) WHERE scalerank  > 7,
                        b = 2*COUNT(scalerank) WHERE 7 < scalerank,
                        c = COUNT_DISTINCT(scalerank)
            """;

        LogicalPlan plan = planAirports(query);
        Project project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(projections, hasSize(3));

        assertEquals("a", as(projections.get(0), ReferenceAttribute.class).name());
        assertEquals("b", as(projections.get(1), ReferenceAttribute.class).name());
        assertEquals("c", as(projections.get(2), ReferenceAttribute.class).name());

        var eval = as(project.child(), Eval.class);

        assertThat(eval.fields(), hasSize(1));
        var evalAlias = as(eval.fields().getFirst(), Alias.class);
        var mul = as(evalAlias.child(), Mul.class);
        assertEquals("a", as(mul.left(), ReferenceAttribute.class).name());
        assertEquals(2, as(mul.right(), Literal.class).value());
        assertEquals("b", evalAlias.name());

        var aggregates = as(as(eval.child(), Limit.class).child(), Aggregate.class).aggregates();
        assertThat(aggregates, hasSize(2));

        var a = as(aggregates.get(0), Alias.class);
        var c = as(aggregates.get(1), Alias.class);

        assertEquals("a", a.name());
        var aField = as(a.child(), Count.class).field();
        assertEquals("scalerank", as(aField, FieldAttribute.class).name());

        assertEquals("c", c.name());
        var cField = as(c.child(), CountDistinct.class).field();
        assertEquals("scalerank", as(cField, FieldAttribute.class).name());
    }

    /**
     * Project[[a{r}#5, b{r}#8, c{r}#11]]
     * \_Eval[[$$COUNTDISTINCT$2*COUNT_DISTINC>$0{r$}#20 * 2[INTEGER] AS a#5, $$COUNTDISTINCT$2*COUNT_DISTINC>$0{r$}#20 * 2[
     * INTEGER] AS b#8, $$COUNTDISTINCT$2*COUNT_DISTINC>$0{r$}#20 * 2[INTEGER] AS c#11]]
     *   \_Limit[1000[INTEGER],false,false]
     *     \_Aggregate[[],[COUNTDISTINCT(scalerank{f}#14,true[BOOLEAN],PT0S[TIME_DURATION],100[INTEGER]) AS $$COUNTDISTINCT$2*COUNT_DI
     * STINC>$0#20]]
     *       \_EsRelation[airports][abbrev{f}#12, city{f}#18, city_location{f}#19, coun..]
     */
    public void testDuplicatedAggWithFoldableIdenticalExpressions() {
        String query = """
                FROM airports
                | STATS a = 2*COUNT_DISTINCT(scalerank, 100),
                        b = 2*COUNT_DISTINCT(scalerank, 220 - 150 + 30),
                        c = 2*COUNT_DISTINCT(scalerank, 1 + 200 - 80 - 20 - 1)
            """;

        LogicalPlan plan = planAirports(query);
        Project project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(projections, hasSize(3));

        assertEquals("a", as(projections.get(0), ReferenceAttribute.class).name());
        assertEquals("b", as(projections.get(1), ReferenceAttribute.class).name());
        assertEquals("c", as(projections.get(2), ReferenceAttribute.class).name());

        var eval = as(project.child(), Eval.class);
        var aggregates = as(as(eval.child(), Limit.class).child(), Aggregate.class).aggregates();

        assertThat(eval.fields(), hasSize(3));
        var firstEvalField = as(as(eval.fields().get(0), Alias.class).child(), Mul.class);
        var secondEvalField = as(as(eval.fields().get(1), Alias.class).child(), Mul.class);
        var thirdEvalField = as(as(eval.fields().get(2), Alias.class).child(), Mul.class);
        assertEquals(firstEvalField, secondEvalField);
        assertEquals(secondEvalField, thirdEvalField);

        assertThat(aggregates, hasSize(1));
        var countDistinct = as(as(aggregates.get(0), Alias.class).child(), CountDistinct.class);
        assertEquals("scalerank", as(countDistinct.field(), FieldAttribute.class).name());
    }

    /**
     * Limit[1000[INTEGER],false,false]
     * \_InlineJoin[LEFT,[],[]]
     *   |_EsRelation[airports][abbrev{f}#12, city{f}#18, city_location{f}#19, coun..]
     *   \_Project[[a{r}#5, b{r}#8, c{r}#11]]
     *     \_Eval[[$$COUNTDISTINCT$2*COUNT_DISTINC>$0{r$}#20 * 2[INTEGER] AS a#5, $$COUNTDISTINCT$2*COUNT_DISTINC>$0{r$}#20 * 2[
     * INTEGER] AS b#8, $$COUNTDISTINCT$2*COUNT_DISTINC>$0{r$}#20 * 2[INTEGER] AS c#11]]
     *       \_Aggregate[[],[COUNTDISTINCT(scalerank{f}#14,true[BOOLEAN],PT0S[TIME_DURATION],100[INTEGER]) AS $$COUNTDISTINCT$2*COUNT_DI
     * STINC>$0#20]]
     *         \_StubRelation[[abbrev{f}#12, city{f}#18, city_location{f}#19, country{f}#17, location{f}#16, name{f}#13, scalerank{f}#14, ty
     * pe{f}#15]]
     */
    public void testDuplicatedInlineAggWithFoldableIdenticalExpressions() {
        String query = """
                FROM airports
                | INLINE STATS a = 2*COUNT_DISTINCT(scalerank, 100),
                b = 2*COUNT_DISTINCT(scalerank, 220 - 150 + 30),
                c = 2*COUNT_DISTINCT(scalerank, 1 + 200 - 80 - 20 - 1)
            """;

        LogicalPlan plan = planAirports(query);
        var limit = as(plan, Limit.class);
        var inlineJoin = as(limit.child(), InlineJoin.class);

        var project = as(inlineJoin.right(), Project.class);
        var projections = project.projections();
        assertThat(projections, hasSize(3));

        assertEquals("a", as(projections.get(0), ReferenceAttribute.class).name());
        assertEquals("b", as(projections.get(1), ReferenceAttribute.class).name());
        assertEquals("c", as(projections.get(2), ReferenceAttribute.class).name());

        var eval = as(project.child(), Eval.class);
        var aggregates = as(eval.child(), Aggregate.class).aggregates();
        assertThat(eval.fields(), hasSize(3));
        var firstEvalField = as(as(eval.fields().get(0), Alias.class).child(), Mul.class);
        var secondEvalField = as(as(eval.fields().get(1), Alias.class).child(), Mul.class);
        var thirdEvalField = as(as(eval.fields().get(2), Alias.class).child(), Mul.class);
        assertEquals(firstEvalField, secondEvalField);
        assertEquals(secondEvalField, thirdEvalField);

        assertThat(aggregates, hasSize(1));
        var countDistinct = as(as(aggregates.get(0), Alias.class).child(), CountDistinct.class);
        assertEquals("scalerank", as(countDistinct.field(), FieldAttribute.class).name());
    }

    /**
     * {@code before} and {@code after} are both {@code COUNT(*)}, but over different rows, so {@code MIN(before)} and
     * {@code MIN(after)} are different aggregations.
     */
    public void testStackedInlineStatsSameAggOverIdenticallyDefinedColumns() {
        var plan = plan("""
            ROW v = [1, 2]
            | MV_EXPAND v
            | INLINE STATS before = COUNT(*)
            | WHERE v == 1
            | INLINE STATS after = COUNT(*)
            | STATS before = MIN(before), after_min = MIN(after), after_max = MAX(after)
            | LIMIT 1
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("before", "after_min", "after_max"));
        aggFieldName(aggs.get(0), Min.class, "before");
        aggFieldName(aggs.get(1), Min.class, "after");
        aggFieldName(aggs.get(2), Max.class, "after");
        as(agg.child(), InlineJoin.class);
    }

    /**
     * {@code c} and {@code d} are both {@code COUNT(*)}, but over different rows, so {@code min(c)} and {@code min(d)} are
     * different aggregations.
     */
    public void testChainedStatsSameAggOverIdenticallyDefinedColumns() {
        var plan = plan("""
            from test
            | stats c = count(*) by languages
            | stats d = count(*) by c
            | stats mc = min(c), md = min(d)
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("mc", "md"));
        aggFieldName(aggs.get(0), Min.class, "c");
        aggFieldName(aggs.get(1), Min.class, "d");
        var inner = as(agg.child(), Aggregate.class);
        assertThat(Expressions.names(inner.aggregates()), contains("d", "c"));
    }

    /**
     * {@code x} and {@code y} are both {@code [1, 2]} below the first aggregate, but each holds one expanded value per group
     * above it, so {@code MAX(x)} and {@code MAX(y)} are different aggregations.
     */
    public void testMultiValuedGroupingKeysSameAggAfterFilter() {
        var plan = plan("""
            ROW x = [1, 2], y = [1, 2]
            | STATS BY x, y
            | WHERE x < y
            | STATS mx = MAX(x), my = MAX(y)
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("mx", "my"));
        aggFieldName(aggs.get(0), Max.class, "x");
        aggFieldName(aggs.get(1), Max.class, "y");
    }

    /**
     * {@code a} is the literal {@code 0} per group, but a row with a multi-valued grouping key joins every one of its groups,
     * so {@code a} can be multi-valued while {@code z} is not, and {@code COUNT(a)} and {@code COUNT(z)} differ.
     */
    public void testInlineStatsRightSideEvalSameAggOverEqualLiteral() {
        var plan = plan("""
            from test
            | inline stats a = count(*) where false, m = max(salary) by languages
            | eval z = 0::long
            | stats ca = count(a), cz = count(z), mm = max(m)
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("ca", "cz", "mm"));
        aggFieldName(aggs.get(0), Count.class, "a");
    }

    /**
     * The lookup's {@code language_name} shadows the alias of the same name, so {@code count(language_name)} counts the lookup
     * column, while {@code f2} still equals {@code first_name} on every joined row.
     */
    public void testLookupJoinShadowedAliasIsNotResolved() {
        var plan = plan("""
            from test
            | eval language_code = languages, language_name = first_name, f2 = first_name
            | lookup join languages_lookup on language_code
            | stats a = count(language_name), b = count(first_name), c = count(f2)
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("a", "b", "c"));
        assertThat(Expressions.name(aliased(projections.get(2), ReferenceAttribute.class)), is("b"));
        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b"));
        aggFieldName(aggs.get(0), Count.class, "language_name");
        aggFieldName(aggs.get(1), Count.class, "first_name");
        assertTrue(agg.child().anyMatch(Join.class::isInstance));
    }

    /**
     * The lookup's {@code language_name} shadows the {@code language_name} of the first {@code STATS}, which {@code c} duplicates,
     * so {@code count(language_name)} and {@code count(c)} count different columns.
     */
    public void testLookupJoinShadowedAggregateOutputIsNotResolved() {
        var plan = plan("""
            from test
            | stats language_name = count(*), c = count(*) by language_code = languages
            | lookup join languages_lookup on language_code
            | stats a = count(language_name), b = count(c)
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b"));
        var join = as(agg.child(), Join.class);
        var lookupColumn = Expressions.attribute(aliased(aggs.get(0), Count.class).field());
        assertThat(join.right().outputSet().contains(lookupColumn), is(true));
        var innerCount = Expressions.attribute(aliased(aggs.get(1), Count.class).field());
        assertThat(join.left().outputSet().contains(innerCount), is(true));
    }

    /**
     * {@code RERANK} writes its score into the existing {@code _score}, so above it {@code s} holds the search score while
     * {@code _score} holds the rerank score.
     */
    public void testRerankOverwrittenScoreIsNotResolved() {
        var plan = optimize(defaultAnalyzer().addAnalysisTestsInferenceResolution().query("""
            from test metadata _score
            | eval s = _score
            | rerank "query" on first_name with { "inference_id" : "reranking-inference-id" }
            | stats a = max(s), b = max(_score)
            """));

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b"));
        var rerankScore = as(agg.child(), Rerank.class).scoreAttribute().id();
        assertThat(Expressions.attribute(aliased(aggs.get(0), Max.class).field()).id(), not(rerankScore));
        assertThat(Expressions.attribute(aliased(aggs.get(1), Max.class).field()).id(), is(rerankScore));
    }

    /**
     * Pushing {@code RERANK} below the projection of {@code s} renames its score and aliases it back under the input's
     * {@code _score} id. The {@code INLINE STATS} keeps that projection on the join's left-hand side, below the aggregate.
     */
    public void testRerankScoreAliasedBackIsNotResolved() {
        var plan = optimize(defaultAnalyzer().addAnalysisTestsInferenceResolution().query("""
            from test metadata _score
            | eval s = _score
            | rerank "query" on first_name with { "inference_id" : "reranking-inference-id" }
            | inline stats c = count(*)
            | stats a = max(s), b = max(_score), mc = max(c)
            """));

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b", "mc"));
        var searchScore = Expressions.attribute(aliased(aggs.get(0), Max.class).field()).id();
        assertThat(Expressions.attribute(aliased(aggs.get(1), Max.class).field()).id(), not(searchScore));
        var join = as(agg.child(), InlineJoin.class);
        var project = as(join.left(), Project.class);
        var projectInput = project.child().outputSet();
        assertTrue(project.projections().stream().anyMatch(p -> p instanceof Alias alias && projectInput.contains(alias.toAttribute())));
    }

    /**
     * Grouping by {@code _score} folds the alias of the renamed {@code RERANK} score, back under the input's {@code _score} id,
     * into the aggregate, while {@code max(s)} reads the search score under that same id.
     */
    public void testRerankScoreGroupingIsNotResolved() {
        var plan = optimize(defaultAnalyzer().addAnalysisTestsInferenceResolution().query("""
            from test metadata _score
            | eval s = _score
            | rerank "query" on first_name with { "inference_id" : "reranking-inference-id" }
            | stats a = max(s), b = max(_score) by _score
            """));

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b", "_score"));
        var rerankScore = as(agg.child(), Rerank.class).scoreAttribute().id();
        assertThat(Expressions.attribute(aliased(aggs.get(0), Max.class).field()).id(), not(rerankScore));
        assertThat(Expressions.attribute(aliased(aggs.get(1), Max.class).field()).id(), is(rerankScore));
    }

    /**
     * {@code j} duplicates {@code y}, so {@code MV_EXPAND j} expands {@code y} itself, after copying it. The copy is renamed back
     * to {@code y} above the expansion, and the second {@code STATS} outputs that rename under the id {@code y} has below it.
     */
    public void testStatsOverMvExpandOfDuplicatedAggregate() {
        var plan = plan("""
            row a = 1
            | stats y = count(*), j = count(*)
            | mv_expand j
            | stats x = min(y) + 1 by y
            """);

        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("x", "y"));
        var eval = as(project.child(), Eval.class);
        var limit = as(eval.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(aggs, hasSize(2));
        var y = as(aggs.get(1), Alias.class);
        assertThat(y.name(), is("y"));
        assertThat(aliased(aggs.get(0), Min.class).field(), is(y.child()));
        var mvExpand = as(agg.child(), MvExpand.class);
        assertThat(mvExpand.target(), is(y.toAttribute()));
        var copy = as(mvExpand.child(), Eval.class);
        assertThat(Expressions.attribute(y.child()), is(copy.fields().getFirst().toAttribute()));
        as(copy.child(), Aggregate.class);
    }

    /**
     * {@code y2} and the {@code y + 1} of the second {@code STATS} are the same column only through their aliases, while
     * {@code MIN(y)} reads the column that is renamed back above the expansion.
     */
    public void testDuplicateAggsOverMvExpandOfDuplicatedAggregate() {
        var plan = plan("""
            from test
            | stats y = count(*), j = count(*) by languages
            | mv_expand j
            | eval y2 = y + 1
            | stats a = min(y2), b = min(y + 1), m = min(y) by y
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("a", "b", "m", "y"));
        assertThat(Expressions.name(aliased(projections.get(1), ReferenceAttribute.class)), is("a"));
        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        assertThat(Expressions.names(agg.aggregates()), contains("a", "m", "y"));
        aliased(agg.aggregates().get(0), Min.class);
        assertTrue(agg.child().anyMatch(MvExpand.class::isInstance));
    }

    /**
     * {@code d2} holds one expanded value per row while {@code emp_no} keeps all its values, so {@code MIN(d2)} and
     * {@code MIN(emp_no)} are different aggregations.
     */
    public void testStatsOverMvExpandOfCopiedColumn() {
        var plan = plan("""
            from test
            | eval d2 = emp_no
            | mv_expand d2
            | stats a = min(emp_no), b = min(d2) by emp_no
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b", "emp_no"));
        var mvExpand = as(agg.child(), MvExpand.class);
        assertThat(aliased(aggs.get(1), Min.class).field(), is(mvExpand.expanded()));
        var copy = as(mvExpand.child(), Eval.class);
        assertThat(aliased(aggs.get(0), Min.class).field(), is(copy.fields().getFirst().toAttribute()));
    }

    /**
     * {@code INLINE STATS} keeps the projection that renames the copy back to {@code y} on its left-hand side, so the aliases
     * that define {@code y} above the expansion and its copy below it are both below the second {@code STATS}.
     */
    public void testStatsOverInlineStatsOverMvExpandOfDuplicatedAggregate() {
        var plan = plan("""
            row a = 1
            | stats y = count(*), j = count(*)
            | mv_expand j
            | inline stats c = count(*)
            | stats x = min(y) + 1, n = max(c) by y
            """);

        var project = as(plan, Project.class);
        assertThat(Expressions.names(project.projections()), contains("x", "n", "y"));
        var eval = as(project.child(), Eval.class);
        var limit = as(eval.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(aggs, hasSize(3));
        var y = Expressions.attribute(aggs.get(2));
        assertThat(y.name(), is("y"));
        assertThat(aliased(aggs.get(0), Min.class).field(), is(y));
        var join = as(agg.child(), InlineJoin.class);
        var restore = as(join.left(), Project.class);
        var restored = as(restore.projections().getFirst(), Alias.class);
        assertThat(restored.toAttribute(), is(y));
        var mvExpand = as(restore.child(), MvExpand.class);
        assertThat(mvExpand.target(), is(y));
        var copy = as(mvExpand.child(), Eval.class);
        assertThat(restored.child(), is(copy.fields().getFirst().toAttribute()));
    }

    public void testDuplicateAggsOverInlineStatsOverMvExpandOfDuplicatedAggregate() {
        var plan = plan("""
            from test
            | stats y = count(*), j = count(*) by languages
            | mv_expand j
            | inline stats c = count(*) by languages
            | eval y2 = y + 1
            | stats a = min(y2), b = min(y + 1), m = min(y), n = max(c) by y
            """);

        var project = as(plan, Project.class);
        var projections = project.projections();
        assertThat(Expressions.names(projections), contains("a", "b", "m", "n", "y"));
        assertThat(Expressions.name(aliased(projections.get(1), ReferenceAttribute.class)), is("a"));
        var limit = as(project.child(), Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        assertThat(Expressions.names(agg.aggregates()), contains("a", "m", "n", "y"));
        aliased(agg.aggregates().get(0), Min.class);
        assertTrue(agg.child().anyMatch(InlineJoin.class::isInstance));
    }

    /**
     * {@code SAMPLE} keeps the projection that renames the copy back to {@code emp_no} below it, as {@code INLINE STATS} does,
     * so the same pair of aliases is below the {@code STATS} without any join.
     */
    public void testStatsOverSampleOverMvExpandOfCopiedColumn() {
        var plan = plan("""
            from test
            | eval d2 = emp_no
            | mv_expand d2
            | sample 0.5
            | stats a = min(emp_no), b = min(d2)
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b"));
        var mvExpand = as(agg.child().collect(MvExpand.class::isInstance).getFirst(), MvExpand.class);
        assertThat(aliased(aggs.get(1), Min.class).field(), is(mvExpand.expanded()));
        var copy = as(mvExpand.child(), Eval.class);
        assertThat(aliased(aggs.get(0), Min.class).field(), is(copy.fields().getFirst().toAttribute()));
    }

    /**
     * {@code MV_EXPAND s} expands the search score under its {@code _score} id, so below the projection that renames the
     * {@code RERANK} score back to {@code _score} no plan outputs that id any more, while {@code t} still reads the search
     * score through it.
     */
    public void testRerankScoreAliasedBackOverMvExpandIsNotResolved() {
        var plan = optimize(defaultAnalyzer().addAnalysisTestsInferenceResolution().query("""
            from test metadata _score
            | eval s = _score, t = _score
            | rerank "query" on first_name with { "inference_id" : "reranking-inference-id" }
            | mv_expand s
            | inline stats c = count(*)
            | stats a = max(t), b = max(_score), mc = max(c)
            """));

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b", "mc"));
        var rerankScore = Expressions.attribute(aliased(aggs.get(1), Max.class).field());
        assertThat(Expressions.attribute(aliased(aggs.get(0), Max.class).field()).id(), not(rerankScore.id()));
        var join = as(agg.child(), InlineJoin.class);
        var project = as(join.left(), Project.class);
        assertTrue(project.projections().stream().anyMatch(p -> p instanceof Alias alias && alias.id().equals(rerankScore.id())));
        assertThat(project.child().outputSet().contains(rerankScore), is(false));
    }

    /**
     * As above, with no copy of the search score left to rename: {@code u} is computed from the search score below the
     * {@code RERANK} and {@code v} by the same expression from the {@code RERANK} score above it.
     */
    public void testRerankScoreExpressionOverMvExpandIsNotResolved() {
        var plan = optimize(defaultAnalyzer().addAnalysisTestsInferenceResolution().query("""
            from test metadata _score
            | eval u = _score * 2
            | eval s = _score
            | rerank "query" on first_name with { "inference_id" : "reranking-inference-id" }
            | mv_expand s
            | inline stats c = count(*)
            | eval v = _score * 2
            | stats a = max(u), b = max(v), mc = max(c)
            """));

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b", "mc"));
        assertThat(aliased(aggs.get(0), Max.class).field(), not(aliased(aggs.get(1), Max.class).field()));
    }

    /**
     * {@code RERANK} writes its score into the existing {@code _score} id although the {@code MV_EXPAND} below it has taken that
     * id out of its output, and {@code t} is a copy of the search score from below the expansion. No query builds this plan today;
     * it is what moving {@code RERANK} below the projection that renames the copy back would give.
     */
    public void testGeneratedAttributeNotInItsInputIsNotResolved() {
        var analyzed = defaultAnalyzer().addAnalysisTestsInferenceResolution().query("""
            from test metadata _score
            | eval t = _score, s = _score
            | mv_expand s
            | rerank "query" on first_name with { "inference_id" : "reranking-inference-id" }
            | stats a = max(t), b = max(_score)
            """);
        var agg = as(analyzed.collect(Aggregate.class::isInstance).getFirst(), Aggregate.class);
        var rerank = as(analyzed.collect(Rerank.class::isInstance).getFirst(), Rerank.class);
        var mvExpand = as(analyzed.collect(MvExpand.class::isInstance).getFirst(), MvExpand.class);
        var eval = as(analyzed.collect(Eval.class::isInstance).getFirst(), Eval.class);
        var copy = eval.fields().stream().filter(f -> f.name().equals("t")).findFirst().orElseThrow();
        var expandScore = new MvExpand(
            mvExpand.source(),
            new Eval(eval.source(), eval.child(), List.of(copy)),
            rerank.scoreAttribute(),
            mvExpand.expanded()
        );
        assertThat(expandScore.outputSet().contains(rerank.scoreAttribute()), is(false));
        var input = agg.replaceChild(rerank.replaceChild(expandScore));

        assertThat(new DeduplicateAggs().apply(input), is(input));
    }

    /**
     * {@code RERANK} writes its score into the {@code _score} that the {@code EVAL} below it defines, so that alias no longer
     * says what {@code _score} holds above the {@code RERANK}.
     */
    public void testRerankOverEvaluatedScoreIsNotResolved() {
        var plan = optimize(defaultAnalyzer().addAnalysisTestsInferenceResolution().query("""
            from test metadata _score
            | eval _score = salary * 1.0
            | rerank "query" on first_name with { "inference_id" : "reranking-inference-id" }
            | eval y = salary * 1.0
            | stats a = max(_score), b = max(y)
            """));

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggs = agg.aggregates();
        assertThat(Expressions.names(aggs), contains("a", "b"));
        assertThat(aliased(aggs.get(0), Max.class).field(), not(aliased(aggs.get(1), Max.class).field()));
    }
}
