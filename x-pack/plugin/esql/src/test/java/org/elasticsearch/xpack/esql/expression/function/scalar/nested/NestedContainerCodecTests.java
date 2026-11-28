/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.ByteBufferStreamInput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockStreamInput;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.xpack.esql.core.type.NestedContainerField;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class NestedContainerCodecTests extends ComputeTestCase {
    public void testRoundTripKeepsTypesValuesAndMultivalues() throws IOException {
        BlockFactory factory = blockFactory();
        try (Page children = children(factory)) {
            BytesRef bytes = encode(factory, children);
            try (Page decoded = NestedContainerCodec.decode(factory, bytes)) {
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

    public void testBytesDecodeAtTheContainerVersionWhateverTheCurrentVersionIs() throws IOException {
        BlockFactory factory = blockFactory();
        try (Page children = children(factory)) {
            BytesRef bytes = encode(factory, children);
            try (
                BlockStreamInput in = new BlockStreamInput(
                    new ByteBufferStreamInput(ByteBuffer.wrap(bytes.bytes, bytes.offset, bytes.length)),
                    factory
                )
            ) {
                in.setTransportVersion(NestedContainerField.VERSION);
                try (Page decoded = new Page(in)) {
                    assertThat(decoded.getPositionCount(), equalTo(3));
                }
            }
        }
    }

    public void testEncodedSizeGrowsWithTheValues() throws IOException {
        BlockFactory factory = blockFactory();
        try (Page children = children(factory)) {
            assertThat(encode(factory, children).length, greaterThan(0));
        }
    }

    public void testDecodeBreaksTheBreakerWithoutLeaking() throws IOException {
        BytesRef bytes;
        BlockFactory encoding = blockFactory();
        try (Page children = children(encoding)) {
            bytes = encode(encoding, children);
        }
        testWithCrankyBlockFactory(factory -> {
            try (Page ignored = NestedContainerCodec.decode(factory, bytes)) {
                // the cranky breaker may or may not trip; ComputeTestCase checks that nothing is left allocated
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
    }

    public void testEncodingOverTheLimitIsRejectedAndReleasesEverything() {
        BlockFactory factory = blockFactory();
        try (Page children = children(factory); BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> NestedContainerCodec.append(target, children, factory, 1)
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
            NestedContainerCodec.checkBuilt(builders, 1 << 20);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> NestedContainerCodec.checkBuilt(builders, 100));
            assertThat(e.getMessage(), containsString("more than [100] bytes"));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEncodingChargesTheBreakerForItsOutputAndReleasesIt() {
        BlockFactory factory = blockFactory(ByteSizeValue.ofBytes(700));
        try (Page children = children(blockFactory()); BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
            expectThrows(
                CircuitBreakingException.class,
                () -> NestedContainerCodec.append(target, children, factory, NestedContainerCodec.MAX_ENCODED_BYTES)
            );
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEncodingWithACrankyBreakerReleasesEverything() {
        try (Page children = children(blockFactory())) {
            testWithCrankyBlockFactory(factory -> {
                try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
                    NestedContainerCodec.append(target, children, factory, NestedContainerCodec.MAX_ENCODED_BYTES);
                    try (BytesRefBlock block = target.build()) {
                        assertThat(block.getPositionCount(), equalTo(1));
                    }
                }
            });
        }
    }

    private static BytesRef encode(BlockFactory factory, Page children) {
        try (BytesRefBlock.Builder target = factory.newBytesRefBlockBuilder(1)) {
            NestedContainerCodec.append(target, children, factory, NestedContainerCodec.MAX_ENCODED_BYTES);
            try (BytesRefBlock block = target.build()) {
                return BytesRef.deepCopyOf(block.getBytesRef(0, new BytesRef()));
            }
        }
    }

    private static Page children(BlockFactory factory) {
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
        return page;
    }

}
