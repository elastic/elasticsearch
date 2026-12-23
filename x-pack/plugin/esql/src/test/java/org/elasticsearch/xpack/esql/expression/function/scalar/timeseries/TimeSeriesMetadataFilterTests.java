/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.timeseries;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AbstractScalarFunctionTestCase;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class TimeSeriesMetadataFilterTests extends AbstractScalarFunctionTestCase {
    /** The {@code roots} of remote write, which keeps every label in a {@code labels} object. */
    static final List<String> ROOTS = List.of("labels");

    public TimeSeriesMetadataFilterTests(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        this.testCase = testCaseSupplier.get();
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<TestCaseSupplier> suppliers = new ArrayList<>();
        String keys = "{\"job\":\"api\",\"pod\":\"a\"}";
        suppliers.add(keep("one key", keys, List.of("pod"), "{\"pod\":\"a\"}"));
        suppliers.add(keep("repeated and absent keys", keys, List.of("pod", "pod", "missing"), "{\"pod\":\"a\"}"));
        suppliers.add(keep("absent key", keys, List.of("missing"), "{}"));
        suppliers.add(keep("every key", keys, List.of("pod", "job"), keys));
        // by () keeps no label
        suppliers.add(keep("no key", keys, List.of(), "{}"));
        suppliers.add(keep("empty metadata", "{}", List.of("pod"), "{}"));
        suppliers.add(keep("multiple values", "{\"pod\":[\"b\",\"a\"],\"single\":\"one\"}", List.of("pod"), "{\"pod\":[\"b\",\"a\"]}"));
        suppliers.add(
            keep(
                "escaped name and value",
                "{\"job\":\"api\",\"key\\\"\\\\\":\"value\\\"\\\\\\n\u03bb\ud83d\ude00\"}",
                List.of("key\"\\"),
                "{\"key\\\"\\\\\":\"value\\\"\\\\\\n\u03bb\ud83d\ude00\"}"
            )
        );
        // The metadata is the source document: objects nest as in the mapping, and a key is named by its field path.
        String source = "{\"k8s\":{\"node\":\"n\",\"zone\":\"z\"},\"labels\":{\"job\":\"api\"},\"pod\":\"a\"}";
        suppliers.add(
            keep("source document", source, List.of("job", "k8s.node"), "{\"k8s\":{\"node\":\"n\"},\"labels\":{\"job\":\"api\"}}")
        );
        suppliers.add(keep("source document, emptied objects", source, List.of("pod"), "{\"pod\":\"a\"}"));
        suppliers.add(keep("source document, no key", source, List.of("missing"), "{}"));
        String typed = "{\"big\":18446744073709551615,\"ok\":true,\"shard\":1,\"shards\":[2,1]}";
        suppliers.add(keep("values keep their types", typed, List.of("big", "ok", "shard", "shards"), typed));
        return parameterSuppliersFromTypedData(suppliers);
    }

    private static TestCaseSupplier keep(String name, String metadata, List<String> keys, String expected) {
        List<DataType> types = new ArrayList<>();
        types.add(DataType.KEYWORD);
        keys.forEach(key -> types.add(DataType.KEYWORD));
        return new TestCaseSupplier(name, types, () -> {
            List<TestCaseSupplier.TypedData> data = new ArrayList<>();
            data.add(new TestCaseSupplier.TypedData(new BytesRef(metadata), DataType.KEYWORD, "metadata"));
            keys.forEach(key -> data.add(new TestCaseSupplier.TypedData(new BytesRef(key), DataType.KEYWORD, key).forceLiteral()));
            String evaluator = "TimeSeriesMetadataFilterEvaluator[metadata=Attribute[channel=0], keys=" + keys + ", exclude=false]";
            return new TestCaseSupplier.TestCase(data, evaluator, DataType.KEYWORD, equalTo(new BytesRef(expected)));
        });
    }

    @Override
    protected Expression build(Source source, List<Expression> args) {
        return new TimeSeriesMetadataFilter(source, args.getFirst(), args.subList(1, args.size()), false, ROOTS);
    }

    /** A missing metadata is the empty one, so keeping keys of it leaves it empty rather than null. */
    @Override
    protected Matcher<Object> allNullsMatcher() {
        return equalTo(new BytesRef("{}"));
    }

    /** Key names must be non-empty constant strings, so the evaluator folds them once. */
    public void testKeysMustBeNonEmptyConstantStrings() {
        Expression metadata = field("metadata", DataType.KEYWORD);
        for (Expression key : List.of(
            Literal.integer(Source.EMPTY, 42),
            Literal.keyword(Source.EMPTY, ""),
            Literal.NULL,
            field("key", DataType.KEYWORD)
        )) {
            var transform = new TimeSeriesMetadataFilter(
                Source.EMPTY,
                metadata,
                List.of(Literal.keyword(Source.EMPTY, "pod"), key),
                false,
                ROOTS
            );
            assertTrue(key.toString(), transform.typeResolved().unresolved());
        }
    }

    /** Only a keyword {@code _timeseries} can be rewritten. */
    public void testMetadataMustBeKeyword() {
        var transform = new TimeSeriesMetadataFilter(
            Source.EMPTY,
            field("metadata", DataType.LONG),
            List.of(Literal.keyword(Source.EMPTY, "pod")),
            false,
            ROOTS
        );
        assertThat(transform.typeResolved().message(), containsString("_timeseries"));
    }

    /** Metadata that is not one JSON object fails rather than dropping series' keys. */
    public void testMalformedMetadataFails() {
        for (String malformed : List.of("not JSON", "[]", "{} {}")) {
            expectThrows(IllegalArgumentException.class, () -> remove(new BytesRef(malformed)));
        }
    }

    /** Metadata is one value, even when the keys inside it hold several. */
    public void testMultivaluedMetadataFails() {
        var e = expectThrows(IllegalArgumentException.class, () -> remove(List.of(new BytesRef("{}"), new BytesRef("{}"))));
        assertThat(e.getMessage(), containsString("must be single-valued"));
    }

    /** A label set holds each label under its label name, in name order, whatever path holds it. */
    public void testLabelSetFlattensPaths() {
        String source = "{\"k8s\":{\"node\":\"n\"},\"labels\":{\"job\":\"api\",\"zone\":\"z\"},\"pod\":\"a\"}";
        assertEquals("{\"job\":\"api\",\"k8s.node\":\"n\",\"pod\":\"a\",\"zone\":\"z\"}", labelSet(source, List.of(), true));
        assertEquals("{\"k8s.node\":\"n\",\"zone\":\"z\"}", labelSet(source, List.of("zone", "k8s.node", "missing"), false));
        assertEquals("{\"k8s.node\":\"n\",\"pod\":\"a\"}", labelSet(source, List.of("job", "zone"), true));
        assertEquals(
            labelSet("{\"pod\":\"a\",\"zone\":\"z\"}", List.of(), true),
            labelSet("{\"labels\":{\"pod\":\"a\",\"zone\":\"z\"}}", List.of(), true)
        );
    }

    /** A label set holds every value as its text, as PromQL compares label values as strings. */
    public void testLabelSetHoldsValuesAsText() {
        String typed = "{\"big\":18446744073709551615,\"ok\":true,\"ratio\":1.5,\"shard\":1,\"shards\":[2,1]}";
        assertEquals(
            "{\"big\":\"18446744073709551615\",\"ok\":\"true\",\"ratio\":\"1.5\",\"shard\":\"1\",\"shards\":[\"2\",\"1\"]}",
            labelSet(typed, List.of(), true)
        );
        assertEquals(labelSet("{\"shard\":\"1\"}", List.of(), true), labelSet("{\"shard\":1}", List.of(), true));
    }

    /** Where two fields have one label name, the first holds the label, as {@link TimeSeriesMetadataPath} reads it. */
    public void testLabelSetKeepsFirstOfOneLabelName() {
        assertEquals("{\"pod\":\"b\"}", labelSet("{\"labels\":{\"pod\":\"b\"},\"pod\":\"a\"}", List.of(), true));
        assertEquals("{}", labelSet("{\"labels\":{\"pod\":\"\"},\"pod\":\"a\"}", List.of(), true));
    }

    public void testLabelSetOfNoLabels() {
        assertEquals("{}", labelSet("{}", List.of(), true));
        assertEquals("{}", labelSet("{\"pod\":\"a\"}", List.of("pod"), true));
        assertEquals("{}", labelSet("{\"pod\":[]}", List.of(), true));
    }

    /** PromQL reads an empty label value as an absent label. */
    public void testLabelSetLeavesOutEmptyValues() {
        assertEquals("{\"job\":\"x\"}", labelSet("{\"job\":\"x\",\"zone\":\"\"}", List.of(), true));
        assertEquals("{\"job\":\"x\",\"pods\":\"a\"}", labelSet("{\"job\":\"x\",\"pods\":[\"\",\"a\"],\"zones\":[\"\"]}", List.of(), true));
    }

    private String labelSet(String metadata, List<String> keys, boolean exclude) {
        var labelSet = new TimeSeriesMetadataFilter(
            Source.EMPTY,
            field("metadata", DataType.KEYWORD),
            keys.stream().<Expression>map(key -> Literal.keyword(Source.EMPTY, key)).toList(),
            exclude,
            true,
            ROOTS
        );
        try (
            ExpressionEvaluator eval = evaluator(labelSet).get(driverContext());
            Block block = eval.eval(row(Collections.singletonList(new BytesRef(metadata))))
        ) {
            return ((BytesRef) toJavaObject(block, 0)).utf8ToString();
        }
    }

    private void remove(Object metadata) {
        var transform = new TimeSeriesMetadataFilter(
            Source.EMPTY,
            field("metadata", DataType.KEYWORD),
            List.of(Literal.keyword(Source.EMPTY, "pod")),
            false,
            ROOTS
        );
        try (
            ExpressionEvaluator eval = evaluator(transform).get(driverContext());
            Block block = eval.eval(row(Collections.singletonList(metadata)))
        ) {
            fail("expected a failure, got " + toJavaObject(block, 0));
        }
    }
}
