/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.compute.expression.ConstantEvaluators.CONSTANT_NULL_FACTORY;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.driverContext;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.evaluator;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class MapValueReadTests extends ESTestCase {

    public void testReadsAKeyOfAFlattenedValue() {
        assertThat(read(flattened("{\"host\":\"a\",\"host.name\":\"b\"}"), "host").fold(FoldContext.small()), equalTo(new BytesRef("a")));
        assertThat(
            read(flattened("{\"host\":\"a\",\"host.name\":\"b\"}"), "host.name").fold(FoldContext.small()),
            equalTo(new BytesRef("b"))
        );
        assertThat(read(flattened("{\"host\":\"a\"}"), "host").dataType(), equalTo(DataType.KEYWORD));
    }

    /**
     * A key that the value does not hold is {@code null} and no failure, so the test, which fails on a warning that it does not
     * expect, sees none.
     */
    public void testAMissingKeyIsNullWithoutAWarning() {
        assertThat(read(flattened("{\"host\":\"a\"}"), "port").fold(FoldContext.small()), nullValue());
        assertThat(read(flattened("{}"), "port").fold(FoldContext.small()), nullValue());
    }

    /**
     * The value of a key is what the {@code flattened} field stores for it: a number or a boolean as a string, several values
     * as a multivalue, and nothing for a key that only holds other keys.
     */
    public void testValuesOfAKey() {
        String json = "{\"n\":1,\"b\":true,\"many\":[\"x\",\"y\"],\"nested\":{\"k\":\"v\"},\"none\":null}";
        assertThat(read(flattened(json), "n").fold(FoldContext.small()), equalTo(new BytesRef("1")));
        assertThat(read(flattened(json), "b").fold(FoldContext.small()), equalTo(new BytesRef("true")));
        assertThat(read(flattened(json), "many").fold(FoldContext.small()), equalTo(List.of(new BytesRef("x"), new BytesRef("y"))));
        assertThat(read(flattened(json), "nested").fold(FoldContext.small()), nullValue());
        assertThat(read(flattened(json), "none").fold(FoldContext.small()), nullValue());
    }

    /**
     * A value that is no object holds no key, without a warning.
     */
    public void testAValueThatIsNoObjectHasNoChildren() {
        for (String json : List.of("\"abc\"", "42", "[1]")) {
            assertThat(json, read(flattened(json), "host").fold(FoldContext.small()), nullValue());
        }
    }

    public void testInvalidJsonIsNullWithAWarning() {
        assertThat(read(flattened("{\"host\":"), "host").fold(FoldContext.small()), nullValue());
        assertWarnings(
            "Line -1:-1: evaluation of [] failed, treating result as null. Only first 20 failures recorded.",
            "Line -1:-1: java.lang.IllegalArgumentException: invalid JSON input"
        );
    }

    /**
     * A row with several maps has the children of all of them, in the order of the maps. A map without the child adds nothing,
     * and a value that two maps hold is there twice.
     */
    public void testSeveralMapsGiveTheChildrenOfAllOfThem() {
        Literal maps = flattened("{\"host\":\"a\"}", "{\"port\":\"1\"}", "{\"host\":[\"b\",\"a\"]}");
        assertThat(read(maps, "host").fold(FoldContext.small()), equalTo(List.of(new BytesRef("a"), new BytesRef("b"), new BytesRef("a"))));
        assertThat(read(maps, "port").fold(FoldContext.small()), equalTo(new BytesRef("1")));
        assertThat(read(maps, "zone").fold(FoldContext.small()), nullValue());
    }

    /**
     * A map that cannot be parsed fails the row, also when the other maps of the row hold the child.
     */
    public void testOneInvalidMapOfSeveralIsNullWithAWarning() {
        assertThat(read(flattened("{\"host\":\"a\"}", "{\"host\":"), "host").fold(FoldContext.small()), nullValue());
        assertWarnings(
            "Line -1:-1: evaluation of [] failed, treating result as null. Only first 20 failures recorded.",
            "Line -1:-1: java.lang.IllegalArgumentException: invalid JSON input"
        );
    }

    /**
     * Runs the evaluator on a page, where rows with the child, without the child, without a map and with several maps are next
     * to each other.
     */
    public void testRowsWithAndWithoutAMap() {
        List<CircuitBreaker> breakers = new ArrayList<>();
        DriverContext context = driverContext(breakers);
        ExpressionEvaluator.Factory factory = evaluator(read(field("attrs"), "host"));
        try (BytesRefBlock.Builder maps = context.blockFactory().newBytesRefBlockBuilder(5)) {
            maps.appendBytesRef(new BytesRef("{\"host\":\"a\"}"));
            maps.appendNull();
            maps.appendBytesRef(new BytesRef("{\"port\":\"1\"}"));
            maps.appendBytesRef(new BytesRef("{\"host\":[\"b\",\"c\"]}"));
            maps.beginPositionEntry();
            maps.appendBytesRef(new BytesRef("{\"host\":\"d\"}"));
            maps.appendBytesRef(new BytesRef("{\"host\":\"e\"}"));
            maps.endPositionEntry();
            Page page = new Page(maps.build());
            try (ExpressionEvaluator evaluator = factory.get(context); Block block = evaluator.eval(page)) {
                assertThat(block.getPositionCount(), equalTo(5));
                assertThat(toJavaObject(block, 0), equalTo(new BytesRef("a")));
                assertThat(block.isNull(1), equalTo(true));
                assertThat(block.isNull(2), equalTo(true));
                assertThat(toJavaObject(block, 3), equalTo(List.of(new BytesRef("b"), new BytesRef("c"))));
                assertThat(toJavaObject(block, 4), equalTo(List.of(new BytesRef("d"), new BytesRef("e"))));
            } finally {
                page.releaseBlocks();
            }
        }
        for (CircuitBreaker breaker : breakers) {
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * A map of the null type, as a {@code null} literal is, has a child of the null type and needs no evaluator of its own.
     */
    public void testAMapOfTheNullTypeHasANullChild() {
        MapValueRead read = read(Literal.NULL, "host");
        assertThat(read.typeResolved().resolved(), equalTo(true));
        assertThat(read.dataType(), equalTo(DataType.NULL));
        // The map is not evaluated, so there is nothing to make its evaluator with
        assertThat(read.toEvaluator(null), sameInstance(CONSTANT_NULL_FACTORY));
    }

    /**
     * A map that cannot be {@code null} can lack the child, so the read can always be {@code null}.
     */
    public void testIsNullableOverAMapThatIsNot() {
        Literal map = flattened("{}");
        assertThat(map.nullable(), equalTo(Nullability.FALSE));
        assertThat(read(map, "host").nullable(), equalTo(Nullability.TRUE));
    }

    public void testOnlyAMapHasChildren() {
        assertThat(read(Literal.keyword(Source.EMPTY, "x"), "host").typeResolved().resolved(), equalTo(false));
        assertThat(read(flattened("{}"), "host").typeResolved().resolved(), equalTo(true));
        // flattened has no child without a name
        assertThat(read(flattened("{}"), "").typeResolved().resolved(), equalTo(false));
    }

    public void testReadsOfDifferentChildrenAreDifferent() {
        Expression map = field("attrs");
        assertThat(read(map, "host"), equalTo(read(map, "host")));
        assertThat(read(map, "host"), not(equalTo(read(map, "port"))));
        assertThat(read(map, "host").hashCode(), not(equalTo(read(map, "port").hashCode())));
    }

    private static MapValueRead read(Expression map, String path) {
        return new MapValueRead(Source.EMPTY, map, path);
    }

    private static Literal flattened(String json) {
        return new Literal(Source.EMPTY, new BytesRef(json), DataType.FLATTENED);
    }

    private static Literal flattened(String first, String... more) {
        List<BytesRef> maps = new ArrayList<>();
        maps.add(new BytesRef(first));
        for (String json : more) {
            maps.add(new BytesRef(json));
        }
        return new Literal(Source.EMPTY, maps, DataType.FLATTENED);
    }

    private static FieldAttribute field(String name) {
        return new FieldAttribute(
            Source.EMPTY,
            name,
            new EsField(name, DataType.FLATTENED, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }
}
