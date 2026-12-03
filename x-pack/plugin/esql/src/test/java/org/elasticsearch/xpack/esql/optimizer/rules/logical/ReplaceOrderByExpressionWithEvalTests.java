/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Length;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Neg;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.L;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.emptySource;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

public class ReplaceOrderByExpressionWithEvalTests extends AbstractLogicalPlanOptimizerTests {

    public ReplaceOrderByExpressionWithEvalTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * A {@link TopNBy} built with an expression sort key sorts by an {@link Eval} alias of that expression and keeps its limit,
     * groupings and output.
     */
    public void testTopNByExpressionMovedToEval() {
        var value = getFieldAttribute("value");
        var step = getFieldAttribute("step");
        var source = emptySource();
        var key = new ToDouble(EMPTY, value);
        var topNBy = new TopNBy(EMPTY, source, List.of(new Order(EMPTY, key, Order.OrderDirection.DESC, null)), L(3), List.of(step));

        var project = as(new ReplaceOrderByExpressionWithEval().rule(topNBy), Project.class);
        assertThat(project.output(), equalTo(topNBy.output()));
        var rewritten = as(project.child(), TopNBy.class);
        assertThat(rewritten.limitPerGroup(), equalTo(L(3)));
        assertThat(rewritten.groupings(), equalTo(List.<Expression>of(step)));
        var eval = as(rewritten.child(), Eval.class);
        assertThat(eval.child(), sameInstance(source));
        var alias = eval.fields().getFirst();
        assertThat(alias.child(), equalTo(key));
        Order order = rewritten.order().getFirst();
        assertThat(order.child(), equalTo(alias.toAttribute()));
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
    }

    public void testTopNByAttributeUnchanged() {
        var value = getFieldAttribute("value");
        var order = List.of(new Order(EMPTY, value, Order.OrderDirection.ASC, null));
        var topNBy = new TopNBy(EMPTY, emptySource(), order, L(3), List.of(getFieldAttribute("step")));

        assertThat(new ReplaceOrderByExpressionWithEval().rule(topNBy), sameInstance(topNBy));
    }

    /**
     * Only the keys that are not attributes move. Every key keeps its place, its direction and its nulls position, and a
     * moved one sorts by a synthetic attribute of the type of its expression, which the output does not expose.
     */
    public void testTopNByMovesOnlyExpressionKeys() {
        var value = getFieldAttribute("value", DataType.DOUBLE);
        var step = getFieldAttribute("step", DataType.DATETIME);
        var name = getFieldAttribute("name", DataType.KEYWORD);
        var source = new LocalRelation(EMPTY, List.of(value, step, name), EmptyLocalSupplier.EMPTY);
        var orders = List.of(
            new Order(EMPTY, new Neg(EMPTY, value), Order.OrderDirection.DESC, Order.NullsPosition.FIRST),
            new Order(EMPTY, name, Order.OrderDirection.ASC, Order.NullsPosition.LAST),
            new Order(EMPTY, new Length(EMPTY, name), Order.OrderDirection.ASC, Order.NullsPosition.FIRST)
        );
        var topNBy = new TopNBy(EMPTY, source, orders, L(3), List.of(step, name));

        var project = as(new ReplaceOrderByExpressionWithEval().rule(topNBy), Project.class);
        assertThat(project.output(), equalTo(source.output()));
        var rewritten = as(project.child(), TopNBy.class);
        assertThat(rewritten.limitPerGroup(), equalTo(topNBy.limitPerGroup()));
        assertThat(rewritten.groupings(), equalTo(topNBy.groupings()));
        var eval = as(rewritten.child(), Eval.class);
        assertThat(eval.child(), sameInstance(source));
        assertThat(Expressions.names(eval.fields()), contains(startsWith("$$order_by$0$"), startsWith("$$order_by$2$")));
        assertThat(rewritten.order(), hasSize(3));
        assertMovedToEval(orders.get(0), rewritten.order().get(0), eval.fields().get(0));
        assertThat(rewritten.order().get(1), sameInstance(orders.get(1)));
        assertMovedToEval(orders.get(2), rewritten.order().get(2), eval.fields().get(1));
    }

    /**
     * {@code SORT expression | LIMIT n BY} reaches the same shape through {@link OrderBy}: the sort key moves into an
     * {@link Eval} before the sort and the limit become a {@link TopNBy}, which sorts by its alias.
     * <pre>{@code
     * Project[[_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, ..]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_TopNBy[[Order[$$order_by$0$0{r$}#17,DESC,FIRST]],2[INTEGER],[languages{f}#9]]
     *     \_Eval[[salary{f}#11 + emp_no{f}#6 AS $$order_by$0$0#17]]
     *       \_EsRelation[test][_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, ..]
     * }</pre>
     */
    public void testSortExpressionWithLimitBy() {
        var plan = plan("""
            FROM test
            | SORT salary + emp_no DESC
            | LIMIT 2 BY languages
            """);

        var project = as(plan, Project.class);
        var limit = as(project.child(), Limit.class);
        var topNBy = as(limit.child(), TopNBy.class);
        var eval = as(topNBy.child(), Eval.class);
        var relation = as(eval.child(), EsRelation.class);
        assertThat(plan.output(), equalTo(relation.output()));
        assertThat(Expressions.names(topNBy.groupings()), contains("languages"));
        var alias = eval.fields().getFirst();
        assertThat(alias.name(), startsWith("$$order_by$0$"));
        assertThat(Expressions.names(as(alias.child(), Add.class).children()), contains("salary", "emp_no"));
        var order = topNBy.order().getFirst();
        assertThat(order.child(), equalTo(alias.toAttribute()));
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(order.nullsPosition(), equalTo(Order.NullsPosition.FIRST));
    }

    /**
     * A {@link TopNBy} built with an expression sort key inside a query plan, as PromQL builds the node, leaves the optimizer
     * sorting by an {@link Eval} alias that the plan does not output: no later rule drops the {@link Eval} or moves the
     * expression back into the sort.
     * <pre>{@code
     * Project[[emp_no{f}#6, salary{f}#11, languages{f}#9]]
     * \_Limit[1000[INTEGER],false,false]
     *   \_TopNBy[[Order[$$order_by$0$0{r$}#17,DESC,LAST]],2[INTEGER],[languages{f}#9]]
     *     \_Project[[emp_no{f}#6, salary{f}#11, languages{f}#9, $$order_by$0$0{r$}#17]]
     *       \_Eval[[salary{f}#11 + emp_no{f}#6 AS $$order_by$0$0#17]]
     *         \_EsRelation[test][_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, ..]
     * }</pre>
     */
    public void testTopNByExpressionThroughOptimizer() {
        var query = as(defaultAnalyzer().query("FROM test | KEEP emp_no, salary, languages"), Limit.class);
        List<Attribute> output = query.child().output();
        var key = new Add(EMPTY, output.get(1), output.get(0), TEST_CFG);
        var sort = new Order(EMPTY, key, Order.OrderDirection.DESC, Order.NullsPosition.LAST);
        var plan = optimize(query.replaceChild(new TopNBy(EMPTY, query.child(), List.of(sort), L(2), List.of(output.get(2)))));

        var project = as(plan, Project.class);
        assertThat(project.output(), equalTo(output));
        var limit = as(project.child(), Limit.class);
        var topNBy = as(limit.child(), TopNBy.class);
        assertThat(topNBy.limitPerGroup(), equalTo(L(2)));
        assertThat(topNBy.groupings(), equalTo(List.<Expression>of(output.get(2))));
        var eval = as(as(topNBy.child(), Project.class).child(), Eval.class);
        as(eval.child(), EsRelation.class);
        assertMovedToEval(sort, topNBy.order().getFirst(), eval.fields().getFirst());
    }

    private static void assertMovedToEval(Order original, Order rewritten, Alias alias) {
        assertThat(alias.child(), equalTo(original.child()));
        assertThat(alias.synthetic(), equalTo(true));
        var key = as(rewritten.child(), Attribute.class);
        assertThat(key, equalTo(alias.toAttribute()));
        assertThat(key.dataType(), equalTo(original.child().dataType()));
        assertThat(key.nullable(), equalTo(original.child().nullable()));
        assertThat(rewritten.direction(), equalTo(original.direction()));
        assertThat(rewritten.nullsPosition(), equalTo(original.nullsPosition()));
    }
}
