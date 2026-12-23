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
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.RandomBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class CollectionContainerCodecTests extends ComputeTestCase {
    public void testRoundTripKeepsTypesValuesAndMultivalues() throws IOException {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = collection(factory)) {
            BytesRef bytes = encode(factory, collection);
            try (CollectionContainer decodedCollection = CollectionContainerCodec.decode(factory, bytes)) {
                assertThat(decodedCollection.names(), equalTo(FIELD_NAMES));
                assertThat(decodedCollection.types(), equalTo(FIELD_TYPES));
                Page decoded = decodedCollection.page();
                assertThat(decoded.getPositionCount(), equalTo(3));
                assertThat(decoded.getBlockCount(), equalTo(2));
                LongBlock qty = decoded.getBlock(0);
                assertThat(qty.getLong(qty.getFirstValueIndex(0)), equalTo(1L));
                assertThat(qty.isNull(1), equalTo(true));
                assertThat(qty.getLong(qty.getFirstValueIndex(2)), equalTo(5L));
                BytesRefBlock sku = decoded.getBlock(1);
                assertThat(sku.getValueCount(0), equalTo(2));
                assertThat(sku.getBytesRef(sku.getFirstValueIndex(0), new BytesRef()), equalTo(new BytesRef("a")));
                assertThat(sku.getBytesRef(sku.getFirstValueIndex(0) + 1, new BytesRef()), equalTo(new BytesRef("b")));
                assertThat(sku.getBytesRef(sku.getFirstValueIndex(2), new BytesRef()), equalTo(new BytesRef("c")));
            }
        }
    }

    private static final String DESCRIPTION = "collection [items]";

    private static final List<String> FIELD_NAMES = List.of("qty", "sku");
    private static final List<DataType> FIELD_TYPES = List.of(DataType.LONG, DataType.KEYWORD);

    private static final List<String> GOLDEN_NAMES = List.of("n", "t");
    private static final List<DataType> GOLDEN_TYPES = List.of(DataType.LONG, DataType.KEYWORD);
    private static final String GOLDEN_FORMAT = "01";
    private static final String GOLDEN_SCHEMA = "02016e017402046c6f6e67076b6579776f7264";
    private static final String GOLDEN_PAGE = "02020201020200000000000000010000000000000002060102020200010202616200";

    public void testEncodingMatchesTheGoldenBytes() {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = goldenCollection(factory)) {
            BytesRef bytes = encode(factory, collection);
            byte[] encoded = new byte[bytes.length];
            System.arraycopy(bytes.bytes, bytes.offset, encoded, 0, bytes.length);
            assertThat(HexFormat.of().formatHex(encoded), equalTo(GOLDEN_FORMAT + GOLDEN_SCHEMA + GOLDEN_PAGE));
        }
    }

    public void testGoldenBytesDecode() throws IOException {
        BlockFactory factory = blockFactory();
        BytesRef golden = new BytesRef(HexFormat.of().parseHex(GOLDEN_FORMAT + GOLDEN_SCHEMA + GOLDEN_PAGE));
        try (CollectionContainer collection = CollectionContainerCodec.decode(factory, golden)) {
            assertThat(collection.names(), equalTo(GOLDEN_NAMES));
            assertThat(collection.types(), equalTo(GOLDEN_TYPES));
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
        BytesRef unknown = new BytesRef(HexFormat.of().parseHex("63" + GOLDEN_SCHEMA + GOLDEN_PAGE));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> CollectionContainerCodec.decode(factory, unknown));
        assertThat(e.getMessage(), containsString("format [99]"));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testFewerNamesThanBlocksIsRejectedAndReleasesThePage() {
        BlockFactory factory = blockFactory();
        String oneNameTwoTypes = "01016e" + "02046c6f6e67076b6579776f7264";
        BytesRef mismatched = new BytesRef(HexFormat.of().parseHex(GOLDEN_FORMAT + oneNameTwoTypes + GOLDEN_PAGE));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> CollectionContainerCodec.decode(factory, mismatched)
        );
        assertThat(e.getMessage(), containsString("names [1] fields of [2] types for [2] blocks"));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testATruncatedValueIsRejectedAndReleasesThePage() {
        BlockFactory factory = blockFactory();
        byte[] golden = HexFormat.of().parseHex(GOLDEN_FORMAT + GOLDEN_SCHEMA + GOLDEN_PAGE);
        for (int length = 0; length < golden.length; length++) {
            BytesRef truncated = new BytesRef(golden, 0, length);
            expectThrows(IOException.class, () -> CollectionContainerCodec.decode(factory, truncated));
            assertThat("[" + length + "] bytes", factory.breaker().getUsed(), equalTo(0L));
        }
    }

    public void testAValueWhoseBlocksAreNotOfItsTypesIsRejectedAndReleasesThePage() {
        BlockFactory factory = blockFactory();
        String keywordThenLong = "02016e0174" + "02076b6579776f7264046c6f6e67";
        BytesRef swapped = new BytesRef(HexFormat.of().parseHex(GOLDEN_FORMAT + keywordThenLong + GOLDEN_PAGE));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> CollectionContainerCodec.decode(factory, swapped));
        assertThat(e.getMessage(), containsString("field [n] of type [keyword] can't be held in a block of [LONG]"));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testACollectionNeedsANameAndATypeForEachBlock() {
        assertInvalid(List.of("qty"), FIELD_TYPES, "names [1] fields of [2] types for [2] blocks");
        assertInvalid(FIELD_NAMES, List.of(DataType.LONG), "names [2] fields of [1] types for [2] blocks");
        assertInvalid(List.of("a", "b", "c"), List.of(DataType.LONG, DataType.KEYWORD, DataType.LONG), "of [3] types for [2] blocks");
    }

    public void testACollectionNamesEachFieldOnce() {
        assertInvalid(List.of("qty", "qty"), FIELD_TYPES, "more than one field [qty]");
    }

    public void testACollectionHoldsBlocksOfItsTypes() {
        assertInvalid(FIELD_NAMES, List.of(DataType.LONG, DataType.INTEGER), "field [sku] of type [integer] can't be held in a block of");
    }

    /** A collection that can't be created leaves its page to the caller. */
    private void assertInvalid(List<String> names, List<DataType> types, String message) {
        BlockFactory factory = blockFactory();
        try (CollectionContainer valid = collection(factory)) {
            long used = factory.breaker().getUsed();
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> new CollectionContainer(names, types, valid.page())
            );
            assertThat(e.getMessage(), containsString(message));
            assertThat(factory.breaker().getUsed(), equalTo(used));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testACollectionHoldsNullsForAnyType() {
        BlockFactory factory = blockFactory();
        Page nulls = new Page(factory.newConstantNullBlock(3), factory.newConstantNullBlock(3));
        try (CollectionContainer collection = new CollectionContainer(FIELD_NAMES, FIELD_TYPES, nulls)) {
            assertThat(collection.page().getPositionCount(), equalTo(3));
        }
    }

    public void testACollectionKeepsItsOwnNamesAndTypes() {
        BlockFactory factory = blockFactory();
        List<String> names = new ArrayList<>(FIELD_NAMES);
        List<DataType> types = new ArrayList<>(FIELD_TYPES);
        try (
            CollectionContainer valid = collection(factory);
            CollectionContainer collection = new CollectionContainer(names, types, valid.page().shallowCopy())
        ) {
            names.clear();
            types.clear();
            assertThat(collection.names(), equalTo(FIELD_NAMES));
            assertThat(collection.types(), equalTo(FIELD_TYPES));
        }
    }

    public void testAnUnknownTypeIsRejected() {
        BlockFactory factory = blockFactory();
        String unknownType = "02016e0174" + "02046c6f6e6703666f6f";
        BytesRef unknown = new BytesRef(HexFormat.of().parseHex(GOLDEN_FORMAT + unknownType + GOLDEN_PAGE));
        IOException e = expectThrows(IOException.class, () -> CollectionContainerCodec.decode(factory, unknown));
        assertThat(e.getMessage(), containsString("foo"));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    /**
     * Every type the planner can load round trips through one container. The encoding is pinned to
     * {@link CollectionContainerCodec#VERSION}, so a block that cannot be written at that version fails here.
     */
    public void testEveryLoadableTypeRoundTrips() throws IOException {
        BlockFactory factory = blockFactory();
        int positions = between(1, 20);
        List<String> names = new ArrayList<>();
        List<DataType> types = new ArrayList<>();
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
                    names.add(type.typeName());
                    types.add(type);
                    blocks.add(block);
                }
            }
            try (CollectionContainer collection = new CollectionContainer(names, types, new Page(blocks.toArray(Block[]::new)))) {
                blocks.clear();
                BytesRef bytes = encode(factory, collection);
                try (CollectionContainer decoded = CollectionContainerCodec.decode(factory, bytes)) {
                    assertThat(decoded.names(), equalTo(names));
                    assertThat(decoded.types(), equalTo(types));
                    for (int b = 0; b < types.size(); b++) {
                        assertThat(types.get(b).typeName(), decoded.page().getBlock(b), equalTo(collection.page().getBlock(b)));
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
            return new CollectionContainer(GOLDEN_NAMES, GOLDEN_TYPES, new Page(2, longs.build(), texts.build()));
        }
    }

    public void testDecodeBreaksTheBreakerWithoutLeaking() {
        BytesRef bytes;
        BlockFactory encoding = blockFactory();
        try (CollectionContainer collection = collection(encoding)) {
            bytes = encode(encoding, collection);
        }
        testWithCrankyBlockFactory(factory -> {
            try (CollectionContainer ignored = CollectionContainerCodec.decode(factory, bytes)) {
                // the cranky breaker may or may not trip; ComputeTestCase checks that nothing is left allocated
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
    }

    public void testEncodingOverTheLimitIsRejectedAndReleasesEverything() {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = collection(factory); BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> CollectionContainerCodec.append(target, collection, factory, 1, DESCRIPTION)
            );
            assertThat(e.getMessage(), containsString("the objects of collection [items] take"));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testValueBytesOverTheLimitAreRejected() {
        CollectionContainerCodec.checkValueBytes(100, 100, DESCRIPTION);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> CollectionContainerCodec.checkValueBytes(101, 100, DESCRIPTION)
        );
        assertThat(e.getMessage(), containsString("the objects of collection [items] hold at least [101] bytes, more than [100] bytes"));
    }

    public void testValueBytesCountTheVariableLengthValues() {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = collection(factory); Block nulls = factory.newConstantNullBlock(3)) {
            assertThat(CollectionContainerCodec.valueBytes(collection.page().getBlock(0), 0, 3), equalTo(0L));
            assertThat(CollectionContainerCodec.valueBytes(collection.page().getBlock(1), 0, 3), equalTo(3L));
            assertThat(CollectionContainerCodec.valueBytes(collection.page().getBlock(1), 1, 3), equalTo(1L));
            assertThat(CollectionContainerCodec.valueBytes(nulls, 0, 3), equalTo(0L));
        }
    }

    /** The early check may only reject what the check of the encoding would, so the value bytes can't be more than the encoding. */
    public void testValueBytesAreAtMostTheEncoding() {
        BlockFactory factory = blockFactory();
        int positions = between(1, 100);
        Block block = RandomBlock.randomBlock(factory, ElementType.BYTES_REF, positions, true, 1, 3, 0, 0).block();
        long valueBytes = CollectionContainerCodec.valueBytes(block, 0, positions);
        try (
            Block.Builder copy = ElementType.BYTES_REF.newBlockBuilder(positions, factory);
            Block original = block;
            CollectionContainer collection = new CollectionContainer(
                List.of("sku"),
                List.of(DataType.KEYWORD),
                new Page(copy.copyFrom(original, 0, positions).build())
            )
        ) {
            assertThat(valueBytes, lessThanOrEqualTo((long) encode(factory, collection).length));
        }
    }

    public void testEncodingChargesTheBreakerForItsOutputAndReleasesIt() {
        BlockFactory factory = blockFactory(ByteSizeValue.ofBytes(700));
        try (
            CollectionContainer collection = collection(blockFactory());
            BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)
        ) {
            expectThrows(
                CircuitBreakingException.class,
                () -> CollectionContainerCodec.append(target, collection, factory, CollectionContainerCodec.MAX_ENCODED_BYTES, DESCRIPTION)
            );
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEncodingWithACrankyBreakerReleasesEverything() {
        try (CollectionContainer collection = collection(blockFactory())) {
            testWithCrankyBlockFactory(factory -> {
                try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
                    CollectionContainerCodec.append(target, collection, factory, CollectionContainerCodec.MAX_ENCODED_BYTES, DESCRIPTION);
                    try (BytesRefBlock block = target.build()) {
                        assertThat(block.getPositionCount(), equalTo(1));
                    }
                }
            });
        }
    }

    private static BytesRef encode(BlockFactory factory, CollectionContainer collection) {
        try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
            CollectionContainerCodec.append(target, collection, factory, CollectionContainerCodec.MAX_ENCODED_BYTES, DESCRIPTION);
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
        return new CollectionContainer(FIELD_NAMES, FIELD_TYPES, page);
    }

}
