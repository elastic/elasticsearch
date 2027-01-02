/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ExponentialHistogramBlockBuilder;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestBlockBuilder;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.PositionToXContent;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainer;
import org.elasticsearch.xpack.esql.common.collection.CollectionContainerCodec;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema.Child;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.hamcrest.Matcher;

import java.io.IOException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class NestedValueJsonOperatorTests extends OperatorTestCase {
    private static final CollectionSchema SCHEMA = CollectionSchema.of(Child.of("qty", DataType.LONG), Child.of("sku", DataType.KEYWORD));

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        List<Page> pages = new ArrayList<>();
        for (int start = 0; start < size; start += 100) {
            int end = Math.min(size, start + 100);
            try (
                LongBlock.Builder ids = blockFactory.newLongBlockBuilder(end - start);
                BytesRefBlock.Builder values = blockFactory.newBytesRefBlockBuilder(end - start)
            ) {
                for (int id = start; id < end; id++) {
                    ids.appendLong(id);
                    if (id % 3 == 0) {
                        values.appendNull();
                    } else {
                        appendObject(blockFactory, values, id);
                    }
                }
                pages.add(new Page(ids.build(), values.build()));
            }
        }
        return new CannedSourceOperator(pages.iterator());
    }

    private static void appendObject(BlockFactory blockFactory, BytesRefBlock.Builder values, long id) {
        try (
            Page children = new Page(
                blockFactory.newConstantLongBlockWith(id, 1),
                blockFactory.newConstantBytesRefBlockWith(new BytesRef("s" + id), 1)
            )
        ) {
            CollectionContainerCodec.append(values, new CollectionContainer(SCHEMA, children), blockFactory);
        }
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        int positions = 0;
        BytesRef scratch = new BytesRef();
        for (Page page : results) {
            LongBlock ids = page.getBlock(0);
            BytesRefBlock json = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                long id = ids.getLong(p);
                if (id % 3 == 0) {
                    assertTrue(json.isNull(p));
                } else {
                    String expected = "[{\"qty\":" + id + ",\"sku\":\"s" + id + "\"}]";
                    assertThat(json.getBytesRef(json.getFirstValueIndex(p), scratch).utf8ToString(), equalTo(expected));
                }
            }
            positions += page.getPositionCount();
        }
        assertThat(positions, equalTo(input.stream().mapToInt(Page::getPositionCount).sum()));
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return new NestedValueJsonOperator.Factory(new int[] { 1 }, List.of(SCHEMA), ZoneOffset.UTC);
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("NestedValueJsonOperator[channels=[1]]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return expectedDescriptionOfSimple();
    }

    public void testEachChildIsWrittenAsAColumnOfItsTypeWritesIt() throws IOException {
        ZoneId zone = randomZone();
        CollectionSchema schema = CollectionSchema.of(
            Child.of("d", DataType.DATETIME),
            Child.of("f", DataType.FLATTENED),
            Child.of("h", DataType.EXPONENTIAL_HISTOGRAM),
            Child.of("t", DataType.TDIGEST)
        );
        DriverContext context = driverContext();
        BlockFactory blockFactory = context.blockFactory();
        Map<String, Object> expected = new LinkedHashMap<>();
        Page input;
        try (
            ExponentialHistogramBlockBuilder histogram = blockFactory.newExponentialHistogramBlockBuilder(1);
            TDigestBlockBuilder tdigest = blockFactory.newTDigestBlockBuilder(1);
            BytesRefBlock.Builder values = blockFactory.newBytesRefBlockBuilder(1)
        ) {
            histogram.append(EsqlTestUtils.randomExponentialHistogram());
            tdigest.appendTDigest(EsqlTestUtils.randomTDigest());
            try (
                Page children = new Page(
                    blockFactory.newConstantLongBlockWith(randomNonNegativeLong() % 4_000_000_000_000L, 1),
                    blockFactory.newConstantBytesRefBlockWith(new BytesRef("{\"key\":\"value\"}"), 1),
                    histogram.build(),
                    tdigest.build()
                )
            ) {
                for (int c = 0; c < schema.children().size(); c++) {
                    Child child = schema.children().get(c);
                    expected.put(child.name(), renderedAsItsOwnColumn(child.type(), children.getBlock(c), zone));
                }
                CollectionContainerCodec.append(values, new CollectionContainer(schema, children), blockFactory);
            }
            input = new Page(values.build());
        }
        List<Page> output = new TestDriverRunner().builder(context)
            .input(input)
            .run(new NestedValueJsonOperator.Factory(new int[] { 0 }, List.of(schema), zone));
        try {
            assertThat(expected.get("f"), equalTo(Map.of("key", "value")));
            assertThat(parsedValues(output), equalTo(List.of(List.of(expected))));
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    /**
     * The json of a value is charged while it is built. The output has its own breaker here, since it grows by as much as the json does
     * and would trip the limit even when the json is not charged.
     */
    public void testTheJsonOfAValueIsChargedToTheBreakerWhileItIsBuilt() {
        int length = Math.toIntExact(ByteSizeValue.ofMb(4).getBytes());
        CollectionSchema schema = CollectionSchema.of(Child.of("sku", DataType.KEYWORD));
        BlockFactory unlimited = blockFactory();
        // Decoding the value fits in this limit, the decoded value and its json do not
        BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(length * 3L));
        try (
            BytesRefBlock.Builder values = unlimited.newBytesRefBlockBuilder(1);
            Page children = new Page(unlimited.newConstantBytesRefBlockWith(new BytesRef("a".repeat(length)), 1))
        ) {
            CollectionContainerCodec.append(values, new CollectionContainer(schema, children), unlimited);
            try (BytesRefBlock value = values.build(); BytesRefBlock.Builder json = unlimited.newBytesRefBlockBuilder(1)) {
                BytesRef bytes = value.getBytesRef(0, new BytesRef());
                expectThrows(
                    CircuitBreakingException.class,
                    () -> ResponseValueUtils.appendNestedAsJson(json, limited, bytes, schema, ZoneOffset.UTC)
                );
            }
        }
        assertThat(limited.breaker().getUsed(), equalTo(0L));
    }

    public void testAPageWhoseJsonTripsTheBreakerIsReleased() {
        int length = Math.toIntExact(ByteSizeValue.ofMb(4).getBytes());
        CollectionSchema schema = CollectionSchema.of(Child.of("sku", DataType.KEYWORD));
        BlockFactory unlimited = blockFactory();
        // Decoding the value fits in this limit, the decoded value and its json do not
        BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(length * 3L));
        Block nulls = unlimited.newConstantNullBlock(1);
        BytesRefBlock value;
        try (
            BytesRefBlock.Builder values = unlimited.newBytesRefBlockBuilder(1);
            Page children = new Page(unlimited.newConstantBytesRefBlockWith(new BytesRef("a".repeat(length)), 1))
        ) {
            CollectionContainerCodec.append(values, new CollectionContainer(schema, children), unlimited);
            value = values.build();
        }
        Operator operator = new NestedValueJsonOperator.Factory(new int[] { 0, 1 }, List.of(schema, schema), ZoneOffset.UTC).get(
            new DriverContext(limited.bigArrays(), limited, null)
        );
        operator.addInput(new Page(nulls, value));
        expectThrows(CircuitBreakingException.class, operator::getOutput);
        operator.close();
        assertTrue(nulls.isReleased());
        assertTrue(value.isReleased());
        assertThat(limited.breaker().getUsed(), equalTo(0L));
    }

    public void testAColumnOfNullsStaysNull() {
        DriverContext context = driverContext();
        Page input = new Page(context.blockFactory().newConstantNullBlock(3));
        List<Page> output = new TestDriverRunner().builder(context)
            .input(input)
            .run(new NestedValueJsonOperator.Factory(new int[] { 0 }, List.of(SCHEMA), ZoneOffset.UTC));
        try {
            assertThat(output, hasSize(1));
            Block block = output.getFirst().getBlock(0);
            assertThat(block.getPositionCount(), equalTo(3));
            assertTrue(block.areAllValuesNull());
        } finally {
            output.forEach(Page::releaseBlocks);
        }
    }

    public void testMismatchedChannelsAndSchemasAreRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new NestedValueJsonOperator.Factory(new int[] { 0, 1 }, List.of(SCHEMA), ZoneOffset.UTC)
        );
        assertThat(e.getMessage(), equalTo("[2] channels for [1] schemas"));
    }

    private static List<Object> parsedValues(List<Page> output) throws IOException {
        List<Object> values = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        for (Page page : output) {
            BytesRefBlock json = page.getBlock(0);
            for (int p = 0; p < page.getPositionCount(); p++) {
                String text = json.getBytesRef(p, scratch).utf8ToString();
                values.add(XContentHelper.convertToMap(JsonXContent.jsonXContent, "{\"v\":" + text + "}", true).get("v"));
            }
        }
        return values;
    }

    private static Object renderedAsItsOwnColumn(DataType type, Block block, ZoneId zone) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().field("v");
            PositionToXContent.positionToXContent(new ColumnInfoImpl("v", type, null), block, zone, new BytesRef())
                .positionToXContent(builder, ToXContent.EMPTY_PARAMS, 0);
            builder.endObject();
            return XContentHelper.convertToMap(BytesReference.bytes(builder), true, XContentType.JSON).v2().get("v");
        }
    }
}
