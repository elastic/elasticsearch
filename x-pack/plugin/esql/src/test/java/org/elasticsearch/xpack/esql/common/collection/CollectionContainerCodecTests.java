/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongArrayBlock;
import org.elasticsearch.compute.data.LongBigArrayBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.RandomBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema.Child;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class CollectionContainerCodecTests extends ComputeTestCase {
    public void testRoundTripKeepsTypesValuesAndMultivalues() throws IOException {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = collection(factory)) {
            BytesRef bytes = encode(factory, collection);
            try (CollectionContainer decodedCollection = CollectionContainerCodec.decode(factory, bytes, SCHEMA)) {
                assertThat(decodedCollection.schema(), equalTo(SCHEMA));
                Page decoded = decodedCollection.page();
                assertThat(decoded.getPositionCount(), equalTo(3));
                assertThat(decoded.getBlockCount(), equalTo(2));
                LongBlock qty = decoded.getBlock(0);
                assertThat(qty.getLong(qty.getFirstValueIndex(0)), equalTo(1L));
                assertTrue(qty.isNull(1));
                assertThat(qty.getLong(qty.getFirstValueIndex(2)), equalTo(5L));
                BytesRefBlock sku = decoded.getBlock(1);
                assertThat(sku.getValueCount(0), equalTo(2));
                assertThat(sku.getBytesRef(sku.getFirstValueIndex(0), new BytesRef()), equalTo(new BytesRef("a")));
                assertThat(sku.getBytesRef(sku.getFirstValueIndex(0) + 1, new BytesRef()), equalTo(new BytesRef("b")));
                assertThat(sku.getBytesRef(sku.getFirstValueIndex(2), new BytesRef()), equalTo(new BytesRef("c")));
            }
        }
    }

    public void testCollectionsWithTheSameValuesGiveTheSameBytesHoweverTheirBlocksAreStored() {
        BlockFactory factory = blockFactory();
        BlockFactory bigArraysFactory = BlockFactory.builder(factory.bigArrays())
            .breaker(factory.breaker())
            .maxPrimitiveArraySize(ByteSizeValue.ofBytes(1))
            .build();
        try (CollectionContainer arrays = collection(factory); CollectionContainer bigArrays = collection(bigArraysFactory)) {
            assertThat(arrays.page().getBlock(0), instanceOf(LongArrayBlock.class));
            assertThat(bigArrays.page().getBlock(0), instanceOf(LongBigArrayBlock.class));
            assertThat(encode(factory, bigArrays), equalTo(encode(factory, arrays)));
        }
    }

    private static final CollectionSchema SCHEMA = CollectionSchema.of(Child.of("qty", DataType.LONG), Child.of("sku", DataType.KEYWORD));

    private static final CollectionSchema GOLDEN_SCHEMA = CollectionSchema.of(
        Child.of("n", DataType.LONG),
        Child.of("t", DataType.KEYWORD)
    );
    private static final String GOLDEN_FORMAT = "01";
    private static final String GOLDEN_PAGE = "02020200020001000000000000000100010000000000000002060002000101610001016200";
    /** The golden page with each block written by {@link Block#writeTo}, as a vector, which every node reads too. */
    private static final String GOLDEN_PAGE_BY_STORAGE = "02020201020200000000000000010000000000000002060102020200010202616200";

    public void testEncodingMatchesTheGoldenBytes() {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = goldenCollection(factory)) {
            BytesRef bytes = encode(factory, collection);
            byte[] encoded = new byte[bytes.length];
            System.arraycopy(bytes.bytes, bytes.offset, encoded, 0, bytes.length);
            assertThat(HexFormat.of().formatHex(encoded), equalTo(GOLDEN_FORMAT + GOLDEN_PAGE));
        }
    }

    public void testGoldenBytesDecode() throws IOException {
        assertGoldenBytesDecode(GOLDEN_PAGE);
    }

    public void testGoldenBytesWithBlocksWrittenByTheirStorageDecode() throws IOException {
        assertGoldenBytesDecode(GOLDEN_PAGE_BY_STORAGE);
    }

    private void assertGoldenBytesDecode(String page) throws IOException {
        BlockFactory factory = blockFactory();
        BytesRef golden = new BytesRef(HexFormat.of().parseHex(GOLDEN_FORMAT + page));
        try (CollectionContainer collection = CollectionContainerCodec.decode(factory, golden, GOLDEN_SCHEMA)) {
            assertThat(collection.schema(), equalTo(GOLDEN_SCHEMA));
            Page decoded = collection.page();
            assertThat(decoded.getPositionCount(), equalTo(2));
            LongBlock longs = decoded.getBlock(0);
            BytesRefBlock texts = decoded.getBlock(1);
            assertThat(longs.getLong(0), equalTo(1L));
            assertThat(longs.getLong(1), equalTo(2L));
            assertThat(texts.getBytesRef(0, new BytesRef()), equalTo(new BytesRef("a")));
            assertThat(texts.getBytesRef(1, new BytesRef()), equalTo(new BytesRef("b")));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testAnUnknownFormatIsRejected() {
        BlockFactory factory = blockFactory();
        BytesRef unknown = new BytesRef(HexFormat.of().parseHex("63" + GOLDEN_PAGE));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> CollectionContainerCodec.decode(factory, unknown, GOLDEN_SCHEMA)
        );
        assertThat(e.getMessage(), containsString("format [99]"));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testASchemaWithFewerChildrenThanBlocksIsRejectedAndReleasesThePage() {
        assertGoldenRejected(CollectionSchema.of(Child.of("n", DataType.LONG)), "a collection schema of [1] children for [2] blocks");
    }

    public void testASchemaWithMoreChildrenThanBlocksIsRejectedAndReleasesThePage() {
        assertGoldenRejected(
            CollectionSchema.of(Child.of("n", DataType.LONG), Child.of("t", DataType.KEYWORD), Child.of("u", DataType.LONG)),
            "a collection schema of [3] children for [2] blocks"
        );
    }

    private void assertGoldenRejected(CollectionSchema schema, String message) {
        BlockFactory factory = blockFactory();
        BytesRef golden = new BytesRef(HexFormat.of().parseHex(GOLDEN_FORMAT + GOLDEN_PAGE));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> CollectionContainerCodec.decode(factory, golden, schema)
        );
        assertThat(e.getMessage(), containsString(message));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testATruncatedValueIsRejectedAndReleasesThePage() {
        BlockFactory factory = blockFactory();
        byte[] golden = HexFormat.of().parseHex(GOLDEN_FORMAT + GOLDEN_PAGE);
        for (int length = 0; length < golden.length; length++) {
            BytesRef truncated = new BytesRef(golden, 0, length);
            expectThrows(IOException.class, () -> CollectionContainerCodec.decode(factory, truncated, GOLDEN_SCHEMA));
            assertThat("[" + length + "] bytes", factory.breaker().getUsed(), equalTo(0L));
        }
    }

    public void testAValueWhoseBlocksAreNotOfTheSchemaTypesIsRejectedAndReleasesThePage() {
        assertGoldenRejected(
            CollectionSchema.of(Child.of("n", DataType.KEYWORD), Child.of("t", DataType.LONG)),
            "child [n] of type [keyword] can't be held in a block of [LONG]"
        );
    }

    /**
     * The value holds no types, so a schema whose types share the written element types decodes it: the caller must pass the exact
     * schema the value was written with.
     */
    public void testASchemaOfOtherTypesWithTheSameElementTypesIsNotDetected() throws IOException {
        BlockFactory factory = blockFactory();
        BytesRef golden = new BytesRef(HexFormat.of().parseHex(GOLDEN_FORMAT + GOLDEN_PAGE));
        CollectionSchema sameElementTypes = CollectionSchema.of(
            Child.of("n", randomFrom(DataType.DATETIME, DataType.UNSIGNED_LONG)),
            randomFrom(Child.of("t", randomFrom(DataType.IP, DataType.VERSION)), Child.nested("t", INNER_SCHEMA))
        );
        try (CollectionContainer decoded = CollectionContainerCodec.decode(factory, golden, sameElementTypes)) {
            assertThat(decoded.schema(), equalTo(sameElementTypes));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testTwoChildrenOfTheSameTypeInSwappedOrderAreNotDetected() throws IOException {
        BlockFactory factory = blockFactory();
        CollectionSchema written = CollectionSchema.of(Child.of("a", DataType.KEYWORD), Child.of("b", DataType.KEYWORD));
        CollectionSchema swapped = CollectionSchema.of(Child.of("b", DataType.KEYWORD), Child.of("a", DataType.KEYWORD));
        BytesRef bytes;
        try (BytesRefBlock.Builder a = factory.newBytesRefBlockBuilder(1); BytesRefBlock.Builder b = factory.newBytesRefBlockBuilder(1)) {
            a.appendBytesRef(new BytesRef("x"));
            b.appendBytesRef(new BytesRef("y"));
            try (CollectionContainer collection = new CollectionContainer(written, new Page(a.build(), b.build()))) {
                bytes = encode(factory, collection);
            }
        }
        try (CollectionContainer decoded = CollectionContainerCodec.decode(factory, bytes, swapped)) {
            BytesRefBlock first = decoded.page().getBlock(0);
            assertThat(decoded.schema().children().getFirst().name(), equalTo("b"));
            assertThat(first.getBytesRef(0, new BytesRef()), equalTo(new BytesRef("x")));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testACollectionNeedsAChildForEachBlock() {
        assertInvalid(CollectionSchema.of(Child.of("qty", DataType.LONG)), "a collection schema of [1] children for [2] blocks");
        assertInvalid(
            CollectionSchema.of(Child.of("a", DataType.LONG), Child.of("b", DataType.KEYWORD), Child.of("c", DataType.LONG)),
            "a collection schema of [3] children for [2] blocks"
        );
    }

    public void testACollectionHoldsBlocksOfItsTypes() {
        assertInvalid(
            CollectionSchema.of(Child.of("qty", DataType.LONG), Child.of("sku", DataType.INTEGER)),
            "child [sku] of type [integer] can't be held in a block of"
        );
    }

    public void testANestedChildIsNotHeldInABlockOfOtherValues() {
        assertInvalid(
            CollectionSchema.of(Child.nested("qty", INNER_SCHEMA), Child.of("sku", DataType.KEYWORD)),
            "child [qty] of type [nested] can't be held in a block of [LONG]"
        );
    }

    /** A collection that can't be created leaves its page to the caller. */
    private void assertInvalid(CollectionSchema schema, String message) {
        BlockFactory factory = blockFactory();
        try (CollectionContainer valid = collection(factory)) {
            long used = factory.breaker().getUsed();
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new CollectionContainer(schema, valid.page()));
            assertThat(e.getMessage(), containsString(message));
            assertThat(factory.breaker().getUsed(), equalTo(used));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testACollectionHoldsNullsForAnyType() {
        BlockFactory factory = blockFactory();
        Page nulls = new Page(factory.newConstantNullBlock(3), factory.newConstantNullBlock(3));
        try (CollectionContainer collection = new CollectionContainer(SCHEMA, nulls)) {
            assertThat(collection.page().getPositionCount(), equalTo(3));
        }
    }

    public void testANestedChildHoldsNulls() {
        BlockFactory factory = blockFactory();
        Page nulls = new Page(factory.newConstantNullBlock(3), factory.newConstantNullBlock(3));
        CollectionSchema schema = CollectionSchema.of(Child.of("qty", DataType.LONG), Child.nested("parts", INNER_SCHEMA));
        try (CollectionContainer collection = new CollectionContainer(schema, nulls)) {
            assertThat(collection.page().getPositionCount(), equalTo(3));
        }
    }

    /**
     * Every type the planner can load round trips through one container. The encoding is pinned to
     * {@link CollectionContainerCodec#VERSION}, so a block that cannot be written at that version fails here.
     */
    public void testEveryLoadableTypeRoundTrips() throws IOException {
        BlockFactory factory = blockFactory();
        int positions = between(1, 20);
        List<Child> children = new ArrayList<>();
        List<Block> blocks = new ArrayList<>();
        try {
            for (DataType type : DataType.types()) {
                ElementType elementType;
                try {
                    elementType = PlannerUtils.toElementType(type);
                } catch (EsqlIllegalArgumentException e) {
                    continue;
                }
                Block block = switch (elementType) {
                    case DOC, COMPOSITE -> null;
                    case NULL -> factory.newConstantNullBlock(positions);
                    // RandomBlock can't build multivalues of these
                    case AGGREGATE_METRIC_DOUBLE, LONG_RANGE, DOUBLE_RANGE, EXPONENTIAL_HISTOGRAM, TDIGEST -> RandomBlock.randomBlock(
                        factory,
                        elementType,
                        positions,
                        true,
                        1,
                        1,
                        0,
                        0
                    ).block();
                    default -> RandomBlock.randomBlock(factory, elementType, positions, true, 1, 3, 0, 0).block();
                };
                if (block != null) {
                    children.add(type == DataType.NESTED ? Child.nested(type.typeName(), INNER_SCHEMA) : Child.of(type.typeName(), type));
                    blocks.add(block);
                }
            }
            CollectionSchema schema = new CollectionSchema(children);
            try (CollectionContainer collection = new CollectionContainer(schema, new Page(blocks.toArray(Block[]::new)))) {
                blocks.clear();
                BytesRef bytes = encode(factory, collection);
                try (CollectionContainer decoded = CollectionContainerCodec.decode(factory, bytes, schema)) {
                    assertThat(decoded.schema(), equalTo(schema));
                    for (int b = 0; b < children.size(); b++) {
                        assertThat(children.get(b).name(), decoded.page().getBlock(b), equalTo(collection.page().getBlock(b)));
                    }
                }
            }
        } finally {
            Releasables.closeExpectNoException(blocks.toArray(Block[]::new));
        }
    }

    private static CollectionContainer goldenCollection(BlockFactory factory) {
        try (LongBlock.Builder longs = factory.newLongBlockBuilder(2); BytesRefBlock.Builder texts = factory.newBytesRefBlockBuilder(2)) {
            longs.appendLong(1).appendLong(2);
            texts.appendBytesRef(new BytesRef("a"));
            texts.appendBytesRef(new BytesRef("b"));
            return new CollectionContainer(GOLDEN_SCHEMA, new Page(2, longs.build(), texts.build()));
        }
    }

    public void testDecodeBreaksTheBreakerWithoutLeaking() {
        BytesRef bytes;
        BlockFactory encoding = blockFactory();
        try (CollectionContainer collection = collection(encoding)) {
            bytes = encode(encoding, collection);
        }
        testWithCrankyBlockFactory(factory -> {
            try (CollectionContainer ignored = CollectionContainerCodec.decode(factory, bytes, SCHEMA)) {
                // the cranky breaker may or may not trip; ComputeTestCase checks that nothing is left allocated
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
    }

    public void testAValueOfSeveralMiBIsPacked() throws IOException {
        BlockFactory factory = blockFactory();
        int valueLength = between(2 << 20, 9 << 20);
        try (CollectionContainer collection = oneKeyword(factory, valueLength)) {
            BytesRef bytes = encode(factory, collection);
            try (CollectionContainer decoded = CollectionContainerCodec.decode(factory, bytes, ONE_KEYWORD)) {
                BytesRefBlock sku = decoded.page().getBlock(0);
                assertThat(sku.getBytesRef(0, new BytesRef()).length, equalTo(valueLength));
            }
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    /** A collection of one object whose keyword field {@code sku} holds a single value of {@code length} bytes. */
    private static CollectionContainer oneKeyword(BlockFactory factory, int length) {
        try (BytesRefBlock.Builder sku = factory.newBytesRefBlockBuilder(1)) {
            sku.appendBytesRef(new BytesRef(new byte[length]));
            return new CollectionContainer(ONE_KEYWORD, new Page(sku.build()));
        }
    }

    private static final CollectionSchema ONE_KEYWORD = CollectionSchema.of(Child.of("sku", DataType.KEYWORD));

    public void testEncodingChargesTheBreakerForItsOutputAndReleasesIt() {
        BlockFactory factory = blockFactory(ByteSizeValue.ofBytes(700));
        try (
            CollectionContainer collection = collection(blockFactory());
            BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)
        ) {
            expectThrows(CircuitBreakingException.class, () -> CollectionContainerCodec.append(target, collection, factory));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEncodingWithACrankyBreakerReleasesEverything() {
        try (CollectionContainer collection = collection(blockFactory())) {
            testWithCrankyBlockFactory(factory -> {
                try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
                    CollectionContainerCodec.append(target, collection, factory);
                    try (BytesRefBlock block = target.build()) {
                        assertThat(block.getPositionCount(), equalTo(1));
                    }
                }
            });
        }
    }

    private static BytesRef encode(BlockFactory factory, CollectionContainer collection) {
        try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
            CollectionContainerCodec.append(target, collection, factory);
            try (BytesRefBlock block = target.build()) {
                return BytesRef.deepCopyOf(block.getBytesRef(0, new BytesRef()));
            }
        }
    }

    private static CollectionContainer collection(BlockFactory factory) {
        LongBlock.Builder qty = factory.newLongBlockBuilder(3);
        qty.appendLong(1);
        qty.appendNull();
        qty.appendLong(5);
        BytesRefBlock.Builder sku = factory.newBytesRefBlockBuilder(3);
        sku.beginPositionEntry();
        sku.appendBytesRef(new BytesRef("a"));
        sku.appendBytesRef(new BytesRef("b"));
        sku.endPositionEntry();
        sku.appendNull();
        sku.appendBytesRef(new BytesRef("c"));
        Page page = new Page(qty.build(), sku.build());
        assertThat(page.getPositionCount(), equalTo(3));
        return new CollectionContainer(SCHEMA, page);
    }

    private static final CollectionSchema INNER_SCHEMA = CollectionSchema.of(Child.of("sku", DataType.KEYWORD));
    private static final CollectionSchema TWO_LEVEL_SCHEMA = CollectionSchema.of(
        Child.of("qty", DataType.LONG),
        Child.nested("parts", INNER_SCHEMA)
    );

    public void testTwoLevelRoundTripKeepsTheInnerCollections() throws IOException {
        BlockFactory factory = blockFactory();
        BytesRef bytes = twoLevel(factory, INNER_SCHEMA, CollectionContainerCodecTests::innerSkus);
        try (CollectionContainer decoded = CollectionContainerCodec.decode(factory, bytes, TWO_LEVEL_SCHEMA)) {
            assertThat(decoded.schema(), equalTo(TWO_LEVEL_SCHEMA));
            Page outer = decoded.page();
            assertThat(outer.getPositionCount(), equalTo(3));
            LongBlock qty = outer.getBlock(0);
            assertThat(qty.getLong(0), equalTo(1L));
            assertThat(qty.getLong(2), equalTo(3L));
            BytesRefBlock parts = outer.getBlock(1);
            assertThat(innerValues(factory, parts, 0), equalTo(List.of("a", "b")));
            assertTrue(parts.isNull(1));
            assertThat(innerValues(factory, parts, 2), equalTo(List.of("c")));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testAnInnerCollectionOfOtherTypesIsRejectedWhenItIsDecoded() throws IOException {
        BlockFactory factory = blockFactory();
        CollectionSchema longs = CollectionSchema.of(Child.of("sku", DataType.LONG));
        BytesRef bytes = twoLevel(factory, longs, CollectionContainerCodecTests::innerLongs);
        try (CollectionContainer outer = CollectionContainerCodec.decode(factory, bytes, TWO_LEVEL_SCHEMA)) {
            BytesRefBlock parts = outer.page().getBlock(1);
            BytesRef inner = parts.getBytesRef(parts.getFirstValueIndex(0), new BytesRef());
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> CollectionContainerCodec.decode(factory, inner, INNER_SCHEMA)
            );
            assertThat(e.getMessage(), containsString("child [sku] of type [keyword] can't be held in a block of [LONG]"));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testDecodingDoesNotReadTheInnerCollections() throws IOException {
        BlockFactory factory = blockFactory();
        BytesRef notAContainer = new BytesRef(new byte[] { 1, 7 });
        BytesRef bytes;
        try (LongBlock.Builder qty = factory.newLongBlockBuilder(1); BytesRefBlock.Builder parts = factory.newBytesRefBlockBuilder(1)) {
            qty.appendLong(1);
            parts.appendBytesRef(notAContainer);
            try (CollectionContainer outer = new CollectionContainer(TWO_LEVEL_SCHEMA, new Page(qty.build(), parts.build()))) {
                bytes = encode(factory, outer);
            }
        }
        try (CollectionContainer outer = CollectionContainerCodec.decode(factory, bytes, TWO_LEVEL_SCHEMA)) {
            BytesRefBlock parts = outer.page().getBlock(1);
            assertThat(parts.getBytesRef(0, new BytesRef()), equalTo(notAContainer));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testTwoLevelDecodeBreaksTheBreakerWithoutLeaking() {
        BytesRef bytes = twoLevel(blockFactory(), INNER_SCHEMA, CollectionContainerCodecTests::innerSkus);
        testWithCrankyBlockFactory(factory -> {
            try (CollectionContainer ignored = CollectionContainerCodec.decode(factory, bytes, TWO_LEVEL_SCHEMA)) {
                // the cranky breaker may or may not trip; ComputeTestCase checks that nothing is left allocated
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
    }

    /** Builds the page of one inner collection from {@code values}. */
    @FunctionalInterface
    private interface InnerPage {
        Page build(BlockFactory factory, List<String> values);
    }

    /**
     * Three objects of {@link #TWO_LEVEL_SCHEMA}: qty 1 with parts a and b, qty 2 without parts, qty 3 with part c. Each inner
     * collection is written with {@code innerSchema} and the page {@code inner} builds, so a test can write one that does not
     * match {@link #INNER_SCHEMA}.
     */
    private static BytesRef twoLevel(BlockFactory factory, CollectionSchema innerSchema, InnerPage inner) {
        try (LongBlock.Builder qty = factory.newLongBlockBuilder(3); BytesRefBlock.Builder parts = factory.newBytesRefBlockBuilder(3)) {
            qty.appendLong(1).appendLong(2).appendLong(3);
            try (CollectionContainer first = new CollectionContainer(innerSchema, inner.build(factory, List.of("a", "b")))) {
                CollectionContainerCodec.append(parts, first, factory);
            }
            parts.appendNull();
            try (CollectionContainer third = new CollectionContainer(innerSchema, inner.build(factory, List.of("c")))) {
                CollectionContainerCodec.append(parts, third, factory);
            }
            try (CollectionContainer outer = new CollectionContainer(TWO_LEVEL_SCHEMA, new Page(qty.build(), parts.build()))) {
                return encode(factory, outer);
            }
        }
    }

    private static Page innerSkus(BlockFactory factory, List<String> values) {
        try (BytesRefBlock.Builder sku = factory.newBytesRefBlockBuilder(values.size())) {
            values.forEach(v -> sku.appendBytesRef(new BytesRef(v)));
            return new Page(sku.build());
        }
    }

    private static Page innerLongs(BlockFactory factory, List<String> values) {
        try (LongBlock.Builder sku = factory.newLongBlockBuilder(values.size())) {
            values.forEach(v -> sku.appendLong(v.charAt(0)));
            return new Page(sku.build());
        }
    }

    private static List<String> innerValues(BlockFactory factory, BytesRefBlock parts, int position) throws IOException {
        BytesRef value = parts.getBytesRef(parts.getFirstValueIndex(position), new BytesRef());
        try (CollectionContainer inner = CollectionContainerCodec.decode(factory, value, INNER_SCHEMA)) {
            BytesRefBlock sku = inner.page().getBlock(0);
            List<String> values = new ArrayList<>();
            for (int p = 0; p < inner.page().getPositionCount(); p++) {
                values.add(sku.getBytesRef(p, new BytesRef()).utf8ToString());
            }
            return values;
        }
    }
}
