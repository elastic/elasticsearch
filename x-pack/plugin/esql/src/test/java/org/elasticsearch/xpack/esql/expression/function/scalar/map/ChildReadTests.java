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
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.compute.expression.ConstantEvaluators.CONSTANT_NULL_FACTORY;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.driverContext;
import static org.elasticsearch.xpack.esql.expression.function.AbstractFunctionTestCase.evaluator;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class ChildReadTests extends ESTestCase {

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
     * A value that does not start as an object holds no key, without a warning: it is not read further, so it does not matter
     * whether it is another JSON value, nothing or the start of one.
     */
    public void testAValueThatIsNoObjectHasNoChildren() {
        for (String json : List.of("\"abc\"", "42", "[1]", "", "  ", "[1,")) {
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
     * A value is only read up to the key. What follows the key is not parsed, so it cannot fail the row, while the same value
     * fails the row for a key that it does not hold before its end.
     */
    public void testInvalidJsonAfterTheKeyGoesUnnoticed() {
        String json = "{\"host\":\"a\", !!garbage";
        assertThat(read(flattened(json), "host").fold(FoldContext.small()), equalTo(new BytesRef("a")));
        assertThat(read(flattened(json), "port").fold(FoldContext.small()), nullValue());
        assertWarnings(
            "Line -1:-1: evaluation of [] failed, treating result as null. Only first 20 failures recorded.",
            "Line -1:-1: java.lang.IllegalArgumentException: invalid JSON input"
        );
    }

    /**
     * A value that one map holds twice is in the result twice: the value is parsed and not read from the index, which would
     * hold it once.
     */
    public void testAValueThatAMapHoldsTwiceIsKeptTwice() {
        assertThat(
            read(flattened("{\"host\":[\"b\",\"a\",\"a\"]}"), "host").fold(FoldContext.small()),
            equalTo(List.of(new BytesRef("b"), new BytesRef("a"), new BytesRef("a")))
        );
    }

    /**
     * A map that holds the key without a value of its own adds nothing to what the other maps of the row hold.
     */
    public void testAMapWithoutAValueForTheKeyNextToOneWithAValue() {
        assertThat(
            read(flattened("{\"host\":null}", "{\"host\":\"a\"}", "{\"host\":{\"name\":\"b\"}}"), "host").fold(FoldContext.small()),
            equalTo(new BytesRef("a"))
        );
        assertThat(read(flattened("{\"host\":null}", "{\"host\":{}}", "{\"host\":[]}"), "host").fold(FoldContext.small()), nullValue());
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
        context.finish();
        assertThat(context.warnings(), empty());
        for (CircuitBreaker breaker : breakers) {
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * A map that cannot be parsed fails its row only: the rows after it are read, and nothing of the maps before it in the same
     * row is left in the result.
     */
    public void testAnInvalidMapFailsItsRowOnly() {
        List<CircuitBreaker> breakers = new ArrayList<>();
        DriverContext context = driverContext(breakers);
        ExpressionEvaluator.Factory factory = evaluator(read(field("attrs"), "host"));
        try (BytesRefBlock.Builder maps = context.blockFactory().newBytesRefBlockBuilder(4)) {
            maps.appendBytesRef(new BytesRef("{\"host\":\"a\"}"));
            maps.beginPositionEntry();
            maps.appendBytesRef(new BytesRef("{\"host\":\"b\"}"));
            maps.appendBytesRef(new BytesRef("{\"host\":"));
            maps.endPositionEntry();
            maps.appendBytesRef(new BytesRef("{\"host\":\"c\"}"));
            maps.appendBytesRef(new BytesRef("{\"port\":\"1\"}"));
            Page page = new Page(maps.build());
            try (ExpressionEvaluator evaluator = factory.get(context); Block block = evaluator.eval(page)) {
                assertThat(block.getPositionCount(), equalTo(4));
                assertThat(toJavaObject(block, 0), equalTo(new BytesRef("a")));
                assertThat(block.isNull(1), equalTo(true));
                assertThat(toJavaObject(block, 2), equalTo(new BytesRef("c")));
                assertThat(block.isNull(3), equalTo(true));
            } finally {
                page.releaseBlocks();
            }
        }
        // An evaluator that runs in a driver gives its warnings to the driver, which has them once it is finished
        context.finish();
        assertThat(
            context.warnings(),
            contains(containsString("evaluation of [] failed, treating result as null"), containsString("invalid JSON input"))
        );
        for (CircuitBreaker breaker : breakers) {
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * A map of the null type, as a {@code null} literal is, keeps the type of its child and needs no evaluator of its own.
     */
    public void testAMapOfTheNullTypeHasANullChild() {
        ChildRead read = read(Literal.NULL, "host");
        assertThat(read.typeResolved().resolved(), equalTo(true));
        assertThat(read.dataType(), equalTo(DataType.KEYWORD));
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

    /**
     * The type check is what keeps a read off a value without children. An expression that skipped it fails when it is turned
     * into an evaluator, and does not read something else.
     */
    public void testNoEvaluatorForAValueWithoutChildren() {
        ChildRead read = read(Literal.keyword(Source.EMPTY, "x"), "host");
        EsqlIllegalArgumentException e = expectThrows(EsqlIllegalArgumentException.class, () -> read.toEvaluator(null));
        assertThat(e.getMessage(), equalTo("cannot read [host] from a value of type [keyword]"));
    }

    public void testReadsOfDifferentChildrenAreDifferent() {
        Expression map = field("attrs");
        assertThat(read(map, "host"), equalTo(read(map, "host")));
        assertThat(read(map, "host"), not(equalTo(read(map, "port"))));
        assertThat(read(map, "host").hashCode(), not(equalTo(read(map, "port").hashCode())));
        assertThat(read(map, "host"), not(equalTo(new ChildRead(Source.EMPTY, map, "host", DataType.LONG))));
    }

    public void testNamesTheMapAndTheChild() {
        String string = read(field("attrs"), "host.name").nodeString();
        assertThat(string, containsString("attrs"));
        assertThat(string, containsString("host.name"));
    }

    /**
     * The expression has the type that it was made with, so that type has to be the one that the type of the map gives the
     * child. Otherwise what the expression says it is and what it reads differ.
     */
    public void testTheTypeMustBeTheTypeOfTheChild() {
        ChildRead read = new ChildRead(Source.EMPTY, field("attrs"), "host", DataType.LONG);
        assertThat(read.typeResolved().resolved(), equalTo(false));
        assertThat(read.typeResolved().message(), equalTo("[host] of [attrs] is of type [keyword], not [long]"));
    }

    /**
     * A map that is {@code null} but of a map-like type has a {@code null} child of the type of the child.
     */
    public void testANullMapOfAMapLikeTypeHasANullChild() {
        ChildRead read = read(new Literal(Source.EMPTY, null, DataType.FLATTENED), "host");
        assertThat(read.typeResolved().resolved(), equalTo(true));
        assertThat(read.dataType(), equalTo(DataType.KEYWORD));
        assertThat(read.fold(FoldContext.small()), nullValue());
    }

    /**
     * For a key that a value holds, the read gives what {@code FIELD_EXTRACT} gives: they share how the value of a key is read,
     * and only differ for a key that the value lacks.
     */
    public void testReadsWhatFieldExtractReadsForAKeyThatIsThere() {
        List<String> values = List.of(
            "\"a\"",
            "1.50",
            "1E2",
            "true",
            "false",
            "null",
            "{\"x\":\"y\"}",
            "[]",
            "[\"b\",\"a\",\"a\"]",
            "[\"only\"]",
            "[1,[2,[3]],null,{\"x\":4},true]"
        );
        for (String value : values) {
            Literal map = flattened("{\"other\":\"o\",\"host\":" + value + ",\"last\":1}");
            FieldExtract extract = new FieldExtract(Source.EMPTY, map, Literal.keyword(Source.EMPTY, "host"));
            assertThat(value, read(map, "host").fold(FoldContext.small()), equalTo(extract.fold(FoldContext.small())));
        }
    }

    private static ChildRead read(Expression map, String path) {
        return new ChildRead(Source.EMPTY, map, path, DataType.KEYWORD);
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
