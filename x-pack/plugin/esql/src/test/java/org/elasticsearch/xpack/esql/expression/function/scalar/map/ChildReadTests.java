/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AbstractScalarFunctionTestCase;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtractTests;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.compute.expression.ConstantEvaluators.CONSTANT_NULL_FACTORY;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests {@link ChildRead} like a scalar function, although no query can call it by a name: each case below also runs on pages
 * with and without {@code null}s, with a circuit breaker that fails at random, in many threads and as a constant.
 * <p>
 *     The cases come in two kinds. Some state what a read gives. The others take what {@code FIELD_EXTRACT} gives for the same
 *     map and key as what the read has to give, see {@link #likeFieldExtract}, so that the two cannot drift apart unnoticed.
 * </p>
 */
public class ChildReadTests extends AbstractScalarFunctionTestCase {
    private static final String FAILED =
        "Line 1:1: evaluation of [source] failed, treating result as null. Only first 20 failures recorded.";
    private static final String INVALID_JSON = "Line 1:1: java.lang.IllegalArgumentException: invalid JSON input";

    /**
     * What a row can hold in place of a map with keys: other JSON values, nothing, and JSON that ends too early or goes on with
     * something else.
     */
    private static final List<String> NOT_A_MAP_WITH_KEYS = List.of(
        "\"abc\"",
        "42",
        "[1]",
        "",
        "  ",
        "[1,",
        "{}",
        "{\"host\":",
        "{\"host\":\"a\", !!garbage",
        "{\"port\":1, !!garbage"
    );

    public ChildReadTests(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        this.testCase = testCaseSupplier.get();
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<TestCaseSupplier> suppliers = new ArrayList<>();

        String hosts = "{\"host\":\"a\",\"host.name\":\"b\"}";
        reads(suppliers, "a key", List.of(hosts), "host", equalTo(new BytesRef("a")));
        // A dot is part of the key, as it is in what a flattened field stores
        reads(suppliers, "a key with a dot", List.of(hosts), "host.name", equalTo(new BytesRef("b")));

        // A key that the map does not hold is null and no failure
        reads(suppliers, "a missing key", List.of("{\"host\":\"a\"}"), "port", nullValue());
        reads(suppliers, "a key of a map without keys", List.of("{}"), "port", nullValue());

        // The value of a key is what the flattened field stores for it: a number or a boolean as a string, several values as a
        // multivalue, and nothing for a key that only holds other keys
        String values = "{\"n\":1,\"b\":true,\"many\":[\"x\",\"y\"],\"nested\":{\"k\":\"v\"},\"none\":null}";
        reads(suppliers, "a number", List.of(values), "n", equalTo(new BytesRef("1")));
        reads(suppliers, "a boolean", List.of(values), "b", equalTo(new BytesRef("true")));
        reads(suppliers, "several values", List.of(values), "many", equalTo(List.of(new BytesRef("x"), new BytesRef("y"))));
        reads(suppliers, "an object", List.of(values), "nested", nullValue());
        reads(suppliers, "a JSON null", List.of(values), "none", nullValue());

        // A value that one map holds twice is in the result twice: the value is parsed and not read from the index, which would
        // hold it once
        reads(
            suppliers,
            "a value that a map holds twice",
            List.of("{\"host\":[\"b\",\"a\",\"a\"]}"),
            "host",
            equalTo(List.of(new BytesRef("b"), new BytesRef("a"), new BytesRef("a")))
        );

        // A value that does not start as an object holds no key, without a warning: it is not read further, so it does not
        // matter whether it is another JSON value, nothing or the start of one
        for (String noObject : List.of("\"abc\"", "42", "[1]", "", "  ", "[1,")) {
            reads(suppliers, "no object [" + noObject + "]", List.of(noObject), "host", nullValue());
        }

        fails(suppliers, "invalid JSON", List.of("{\"host\":"), "host");
        // A value is only read up to the key. What follows the key is not parsed, so it cannot fail the row, while the same
        // value fails the row for a key that it does not hold before its end
        String garbage = "{\"host\":\"a\", !!garbage";
        reads(suppliers, "invalid JSON after the key", List.of(garbage), "host", equalTo(new BytesRef("a")));
        fails(suppliers, "invalid JSON before the end, for a missing key", List.of(garbage), "port");

        // A row with several maps has the children of all of them, in the order of the maps. A map without the child adds
        // nothing, and a value that two maps hold is there twice
        List<String> maps = List.of("{\"host\":\"a\"}", "{\"port\":\"1\"}", "{\"host\":[\"b\",\"a\"]}");
        reads(
            suppliers,
            "several maps with the key",
            maps,
            "host",
            equalTo(List.of(new BytesRef("a"), new BytesRef("b"), new BytesRef("a")))
        );
        reads(suppliers, "one of several maps with the key", maps, "port", equalTo(new BytesRef("1")));
        reads(suppliers, "several maps without the key", maps, "zone", nullValue());
        // A map that holds the key without a value of its own adds nothing to what the other maps of the row hold
        reads(
            suppliers,
            "maps without a value for the key next to one with a value",
            List.of("{\"host\":null}", "{\"host\":\"a\"}", "{\"host\":{\"name\":\"b\"}}"),
            "host",
            equalTo(new BytesRef("a"))
        );
        reads(
            suppliers,
            "several maps without a value for the key",
            List.of("{\"host\":null}", "{\"host\":{}}", "{\"host\":[]}"),
            "host",
            nullValue()
        );
        // A map that cannot be parsed fails the row, also when the other maps of the row hold the child
        fails(suppliers, "one invalid map of several", List.of("{\"host\":\"a\"}", "{\"host\":"), "host");

        for (FieldExtractTests.ValueShape shape : FieldExtractTests.VALUE_SHAPES) {
            suppliers.add(
                supplier(
                    "like FIELD_EXTRACT for [" + shape.key() + "] of [" + shape.json() + "]",
                    () -> likeFieldExtract(List.of(shape.json()), shape.key())
                )
            );
        }
        for (String map : NOT_A_MAP_WITH_KEYS) {
            for (String key : List.of("host", "port")) {
                suppliers.add(supplier("like FIELD_EXTRACT for [" + key + "] of [" + map + "]", () -> likeFieldExtract(List.of(map), key)));
            }
        }
        for (TestCaseSupplier.TypedDataSupplier shape : TestCaseSupplier.flattenedCases()) {
            suppliers.add(supplier("like FIELD_EXTRACT for a key of " + shape.name(), () -> {
                String map = ((BytesRef) shape.get().getValue()).utf8ToString();
                List<String> keys = List.copyOf(XContentHelper.convertToMap(JsonXContent.jsonXContent, map, false).keySet());
                // The keys of these maps have at most 20 characters, so a longer one is missing
                return likeFieldExtract(List.of(map), keys.isEmpty() ? randomAlphaOfLengthBetween(25, 35) : randomFrom(keys));
            }));
            suppliers.add(supplier("like FIELD_EXTRACT for a missing key of " + shape.name(), () -> {
                String map = ((BytesRef) shape.get().getValue()).utf8ToString();
                return likeFieldExtract(List.of(map), randomAlphaOfLengthBetween(25, 35));
            }));
        }
        for (int i = 0; i < 10; i++) {
            suppliers.add(supplier("like FIELD_EXTRACT for each of several random maps " + i, () -> {
                List<String> row = randomList(2, 5, () -> switch (between(0, 9)) {
                    case 0 -> "{\"port\":1}";
                    case 1 -> randomFrom(NOT_A_MAP_WITH_KEYS);
                    default -> randomFrom(FieldExtractTests.VALUE_SHAPES).json();
                });
                // The key of nearly all the shapes
                return likeFieldExtract(row, "v");
            }));
        }

        return parameterSuppliersFromTypedDataWithDefaultChecks(true, suppliers);
    }

    @Override
    protected Expression build(Source source, List<Expression> args) {
        // The path is part of the expression and no argument of it: it is always a constant and never null
        assumeTrue("the path is no argument", args.get(1).foldable());
        Object path = args.get(1).fold(FoldContext.small());
        assumeTrue("there is no read without a path", path != null);
        return new ChildRead(source, args.get(0), BytesRefs.toString(path), DataType.KEYWORD);
    }

    /**
     * A block whose rows all have at most one value must not look as if one of them could have several: whoever reads the
     * block would take the slower way that is there for multivalues. A row that failed is left out, because taking back its
     * values can leave the block prepared for multivalues.
     */
    @Override
    protected void extraBlockTests(Page in, Block out) {
        if (testCase.getExpectedWarnings() == null) {
            assertThat(out.mayHaveMultivaluedFields(), equalTo(out.doesHaveMultivaluedFields()));
        }
    }

    private static void reads(List<TestCaseSupplier> suppliers, String name, List<String> maps, String key, Matcher<?> expected) {
        suppliers.add(supplier(name, () -> testCase(maps, key, expected)));
    }

    private static void fails(List<TestCaseSupplier> suppliers, String name, List<String> maps, String key) {
        suppliers.add(supplier(name, () -> testCase(maps, key, nullValue()).withWarning(FAILED).withWarning(INVALID_JSON)));
    }

    private static TestCaseSupplier supplier(String name, Supplier<TestCaseSupplier.TestCase> testCase) {
        return new TestCaseSupplier(name, List.of(DataType.FLATTENED, DataType.KEYWORD), testCase);
    }

    /**
     * A read of {@code key} from a row that holds {@code maps}: one map as a value and several as a multivalue.
     */
    private static TestCaseSupplier.TestCase testCase(List<String> maps, String key, Matcher<?> expected) {
        Object row = maps.size() == 1 ? new BytesRef(maps.get(0)) : maps.stream().map(map -> new BytesRef(map)).toList();
        return new TestCaseSupplier.TestCase(
            List.of(
                new TestCaseSupplier.TypedData(row, DataType.FLATTENED, "map"),
                new TestCaseSupplier.TypedData(new BytesRef(key), DataType.KEYWORD, "path").forceLiteral()
            ),
            "ChildReadEvaluator[maps=Attribute[channel=0], reader=KeyReader[key=" + key + "]]",
            DataType.KEYWORD,
            expected
        );
    }

    /**
     * A read that has to give what {@code FIELD_EXTRACT} gives for the same key, except where the two differ on purpose:
     * <ul>
     *     <li>A key that a map lacks fails {@code FIELD_EXTRACT} with a warning. For a read it is {@code null} and no failure.</li>
     *     <li>{@code FIELD_EXTRACT} takes one map per row. A read of a row with several maps gives what {@code FIELD_EXTRACT}
     *     gives for each of them, in the order of the maps, and fails if {@code FIELD_EXTRACT} fails for one of them for another
     *     reason than a key that the map lacks.</li>
     * </ul>
     */
    private static TestCaseSupplier.TestCase likeFieldExtract(List<String> maps, String key) {
        List<Object> values = new ArrayList<>();
        boolean failed = false;
        for (String map : maps) {
            Extracted extracted = fieldExtract(map, key);
            failed |= extracted.failed();
            if (extracted.value() instanceof List<?> list) {
                values.addAll(list);
            } else if (extracted.value() != null) {
                values.add(extracted.value());
            }
        }
        if (failed) {
            return testCase(maps, key, nullValue()).withWarning(FAILED).withWarning(INVALID_JSON);
        }
        if (values.isEmpty()) {
            return testCase(maps, key, nullValue());
        }
        return testCase(maps, key, values.size() == 1 ? equalTo(values.get(0)) : equalTo(values));
    }

    /**
     * What {@code FIELD_EXTRACT} gives for a key of a map.
     *
     * @param failed whether it failed for another reason than a key that the map lacks
     */
    private record Extracted(Object value, boolean failed) {}

    private static Extracted fieldExtract(String map, String key) {
        DriverContext context = driverContext(new ArrayList<>());
        Expression extract = new FieldExtract(Source.EMPTY, field("map", DataType.FLATTENED), Literal.keyword(Source.EMPTY, key));
        Object value;
        Page row = row(List.of(new BytesRef(map)));
        try (ExpressionEvaluator evaluator = evaluator(extract).get(context); Block block = evaluator.eval(row)) {
            value = toJavaObject(block, 0);
        } finally {
            row.releaseBlocks();
        }
        // An evaluator that runs in a driver gives its warnings to the driver, which has them once it is finished
        context.finish();
        List<String> warnings = context.warnings();
        boolean keyIsMissing = warnings.stream().anyMatch(warning -> warning.contains("path [" + key + "] does not exist"));
        return new Extracted(value, warnings.isEmpty() == false && keyIsMissing == false);
    }

    /**
     * Runs the evaluator on a page, where rows with the child, without the child, without a map and with several maps are next
     * to each other.
     */
    public void testRowsWithAndWithoutAMap() {
        List<CircuitBreaker> breakers = new ArrayList<>();
        DriverContext context = driverContext(breakers);
        ExpressionEvaluator.Factory factory = evaluator(read(field("attrs", DataType.FLATTENED), "host"));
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
        ExpressionEvaluator.Factory factory = evaluator(read(field("attrs", DataType.FLATTENED), "host"));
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
        assertThat(e.getMessage(), equalTo("type [keyword] is not map-like"));
    }

    public void testReadsOfDifferentChildrenAreDifferent() {
        Expression map = field("attrs", DataType.FLATTENED);
        assertThat(read(map, "host"), equalTo(read(map, "host")));
        assertThat(read(map, "host"), not(equalTo(read(map, "port"))));
        assertThat(read(map, "host").hashCode(), not(equalTo(read(map, "port").hashCode())));
        assertThat(read(map, "host"), not(equalTo(new ChildRead(Source.EMPTY, map, "host", DataType.LONG))));
    }

    public void testNamesTheMapAndTheChild() {
        String string = read(field("attrs", DataType.FLATTENED), "host.name").nodeString();
        assertThat(string, containsString("attrs"));
        assertThat(string, containsString("host.name"));
    }

    /**
     * The expression has the type that it was made with, so that type has to be the one that the type of the map gives the
     * child. Otherwise what the expression says it is and what it reads differ.
     */
    public void testTheTypeMustBeTheTypeOfTheChild() {
        ChildRead read = new ChildRead(Source.EMPTY, field("attrs", DataType.FLATTENED), "host", DataType.LONG);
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

    private static ChildRead read(Expression map, String path) {
        return new ChildRead(Source.EMPTY, map, path, DataType.KEYWORD);
    }

    private static Literal flattened(String json) {
        return new Literal(Source.EMPTY, new BytesRef(json), DataType.FLATTENED);
    }
}
