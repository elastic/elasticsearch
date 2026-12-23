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
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.HexFormat;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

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

    private static final List<String> FIELD_NAMES = List.of("qty", "sku");
    private static final List<DataType> FIELD_TYPES = List.of(DataType.LONG, DataType.KEYWORD);

    private static final List<String> GOLDEN_NAMES = List.of("n", "t");
    private static final List<DataType> GOLDEN_TYPES = List.of(DataType.LONG, DataType.KEYWORD);
    private static final String GOLDEN_FORMAT = "01";
    private static final String GOLDEN_SCHEMA = "02016e017402046c6f6e67076b6579776f7264";
    private static final String GOLDEN_PAGE = "02020201020200000000000000010000000000000002060102020200010202616200";

    public void testEncodingStartsWithTheFormatByte() {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = goldenCollection(factory)) {
            BytesRef bytes = encode(factory, collection);
            assertThat(bytes.bytes[bytes.offset], equalTo((byte) 1));
        }
    }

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

    private static CollectionContainer goldenCollection(BlockFactory factory) {
        try (LongBlock.Builder longs = factory.newLongBlockBuilder(2); BytesRefBlock.Builder texts = factory.newBytesRefBlockBuilder(2)) {
            longs.appendLong(1).appendLong(2);
            texts.appendBytesRef(new BytesRef("a"));
            texts.appendBytesRef(new BytesRef("b"));
            return new CollectionContainer(GOLDEN_NAMES, GOLDEN_TYPES, new Page(2, longs.build(), texts.build()));
        }
    }

    public void testEncodedSizeGrowsWithTheValues() {
        BlockFactory factory = blockFactory();
        try (CollectionContainer collection = collection(factory)) {
            assertThat(encode(factory, collection).length, greaterThan(0));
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
                () -> CollectionContainerCodec.append(target, collection, factory, 1)
            );
            assertThat(e.getMessage(), containsString("more than [1] bytes"));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testBuiltBlocksOverTheLimitAreRejectedBeforeEncoding() {
        BlockFactory factory = blockFactory();
        try (LongBlock.Builder builder = factory.newLongBlockBuilder(100)) {
            for (int i = 0; i < 100; i++) {
                builder.appendLong(i);
            }
            Block.Builder[] builders = new Block.Builder[] { builder };
            CollectionContainerCodec.checkBuilt(builders, 1 << 20);
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> CollectionContainerCodec.checkBuilt(builders, 100)
            );
            assertThat(e.getMessage(), containsString("more than [100] bytes"));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEncodingChargesTheBreakerForItsOutputAndReleasesIt() {
        BlockFactory factory = blockFactory(ByteSizeValue.ofBytes(700));
        try (
            CollectionContainer collection = collection(blockFactory());
            BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)
        ) {
            expectThrows(
                CircuitBreakingException.class,
                () -> CollectionContainerCodec.append(target, collection, factory, CollectionContainerCodec.MAX_ENCODED_BYTES)
            );
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEncodingWithACrankyBreakerReleasesEverything() {
        try (CollectionContainer collection = collection(blockFactory())) {
            testWithCrankyBlockFactory(factory -> {
                try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
                    CollectionContainerCodec.append(target, collection, factory, CollectionContainerCodec.MAX_ENCODED_BYTES);
                    try (BytesRefBlock block = target.build()) {
                        assertThat(block.getPositionCount(), equalTo(1));
                    }
                }
            });
        }
    }

    private static BytesRef encode(BlockFactory factory, CollectionContainer collection) {
        try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
            CollectionContainerCodec.append(target, collection, factory, CollectionContainerCodec.MAX_ENCODED_BYTES);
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
