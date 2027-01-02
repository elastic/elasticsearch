/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.ByteBufferStreamInput;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.EqualsHashCodeTestUtils;

import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class BasicPageTests extends SerializationTestCase {

    static final Class<NullPointerException> NPE = NullPointerException.class;
    static final Class<IllegalArgumentException> IAE = IllegalArgumentException.class;

    public void testCompactPreservesOrdinalsAndNulls() throws IOException {
        int pageSize = PageCacheRecycler.BYTE_PAGE_SIZE;
        BytesRef first = new BytesRef("a");
        BytesRef second = new BytesRef(randomByteArrayOfLength(512));
        try (var nullable = blockFactory.newBytesRefBlockBuilder(4, pageSize)) {
            nullable.appendNull();
            nullable.appendBytesRef(first).appendBytesRef(second);
            nullable.appendNull();
            var ords = blockFactory.newIntArrayVector(new int[] { 0, 1, 0, 1 }, 4).asBlock();
            var dictionary = new BytesRefArray(2, bigArrays, pageSize);
            dictionary.append(first);
            dictionary.append(second);
            var terms = blockFactory.newBytesRefArrayVector(dictionary, 2);
            var ordinal = new OrdinalBytesRefBlock(ords, terms);
            try (Page page = new Page(ordinal, nullable.build(), blockFactory.newConstantIntBlockWith(1, 4))) {
                page.allowPassingToDifferentDriver();
                long before = page.ramBytesUsedByBlocks();
                long perBlock = pageSize - first.length - second.length;
                try (Page shared = page.shallowCopy(); Page compact = page.compact()) {
                    assertEquals(before, page.ramBytesUsedByBlocks());
                    assertEquals(before, shared.ramBytesUsedByBlocks());
                    assertEquals(before - 2 * perBlock, compact.ramBytesUsedByBlocks());
                    assertEquals(page, compact);
                    OrdinalBytesRefBlock copy = compact.getBlock(0);
                    assertNotSame(ordinal, copy);
                    assertSame(ords, copy.getOrdinalsBlock());
                    assertNotSame(terms, copy.getDictionaryVector());
                    assertNotSame(page.getBlock(1), compact.getBlock(1));
                    assertSame(page.getBlock(2), compact.getBlock(2));
                    page.releaseBlocks();
                    assertEquals(second, copy.getBytesRef(3, new BytesRef()));
                    assertTrue(compact.getBlock(1).isNull(0));
                    try (Page again = compact.compact(); Page roundTrip = serializeDeserializePage(compact)) {
                        for (int i = 0; i < compact.getBlockCount(); i++) {
                            assertSame(compact.getBlock(i), again.getBlock(i));
                        }
                        assertEquals(compact, roundTrip);
                    }
                }
            }
        }
    }

    public void testCompactSharedValuesAndRamOverestimate() {
        BlockFactory factory = BlockFactory.builder(bigArrays).bytesRefRamOverestimateThreshold(4096).build();
        var values = new BytesRefArray(2, bigArrays, PageCacheRecycler.BYTE_PAGE_SIZE);
        values.append(new BytesRef("one"));
        values.append(new BytesRef("two"));
        try (Block original = factory.newBytesRefArrayVector(values, 2).asBlock()) {
            long before = original.ramBytesUsed();
            values.incRef();
            try (values; Block compact = original.compact()) {
                assertNotSame(original, compact);
                assertEquals(original, compact);
                assertEquals(before, original.ramBytesUsed());
                // The smaller array also drops below the threshold for the multiplier.
                assertTrue(before - compact.ramBytesUsed() > PageCacheRecycler.BYTE_PAGE_SIZE);
                assertEquals(before + compact.ramBytesUsed(), factory.breaker().getUsed());
            }
            assertEquals(before, factory.breaker().getUsed());
        }
    }

    public void testCompactReleasesPartialPageOnBreakerFailure() {
        checkCompactReleasesPartialPageOnBreakerFailure(false);
        checkCompactReleasesPartialPageOnBreakerFailure(true);
    }

    private void checkCompactReleasesPartialPageOnBreakerFailure(boolean nullable) {
        ByteSizeValue limit = ByteSizeValue.ofMb(1);
        var breaker = newLimitedBreaker(limit);
        var factory = BlockFactory.builder(bigArrays).breaker(breaker).build();
        BytesRefBlock block;
        try (var builder = factory.newBytesRefBlockBuilder(2, PageCacheRecycler.BYTE_PAGE_SIZE)) {
            builder.appendBytesRef(new BytesRef("one"));
            if (nullable) {
                builder.appendNull();
            } else {
                builder.appendBytesRef(new BytesRef("two"));
            }
            block = builder.build();
        }
        try (Page page = new Page(factory.newConstantIntBlockWith(1, 2), block)) {
            long before = page.ramBytesUsedByBlocks();
            // Let BigArrays allocate the copy, then refuse the new block or vector after retaining the first block.
            long padding = limit.getBytes() - breaker.getUsed();
            breaker.addWithoutBreaking(padding);
            try {
                expectThrows(CircuitBreakingException.class, page::compact);
            } finally {
                breaker.addWithoutBreaking(-padding);
            }
            assertEquals(before, page.ramBytesUsedByBlocks());
            assertEquals(before, breaker.getUsed() + blockFactory.breaker().getUsed());
        }
        assertEquals(0, breaker.getUsed());
    }

    public void testExceptions() {
        expectThrows(NPE, () -> new Page((Block[]) null));

        expectThrows(IAE, () -> new Page());
        expectThrows(IAE, () -> new Page(new Block[] {}));

        // Temporarily disable, until the intermediate state of grouping aggs is resolved.
        // Intermediate state consists of a Page with two blocks: one of size N with the groups, the
        // other has a single entry containing the serialized binary state.
        // expectThrows(AE, () -> new Page(new Block[] { new IntArrayBlock(new int[] { 1, 2 }, 2), new ConstantIntBlock(1, 1) }));
    }

    public void testEqualityAndHashCodeSmallInput() {
        Page in = new Page(0);
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(0),
            page -> new Page(1, blockFactory.newConstantIntBlockWith(1, 1)),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(10);
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(10),
            page -> new Page(8, blockFactory.newConstantIntBlockWith(1, 8)),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(blockFactory.newIntArrayVector(new int[] {}, 0).asBlock());
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(blockFactory.newIntArrayVector(new int[] {}, 0).asBlock()),
            page -> new Page(
                blockFactory.newIntArrayVector(new int[] {}, 0).asBlock(),
                blockFactory.newIntArrayVector(new int[] {}, 0).asBlock()
            ),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(blockFactory.newIntArrayVector(new int[] {}, 0).asBlock());
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(blockFactory.newIntArrayVector(new int[] {}, 0).asBlock()),
            page -> new Page(blockFactory.newIntArrayVector(new int[] { 1 }, 1).asBlock()),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(blockFactory.newIntArrayVector(new int[] { 1 }, 0).asBlock());
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(blockFactory.newIntArrayVector(new int[] { 1 }, 0).asBlock()),
            page -> new Page(blockFactory.newIntArrayVector(new int[] { 1 }, 1).asBlock()),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(blockFactory.newIntArrayVector(new int[] { 1, 1, 1 }, 3).asBlock());
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(blockFactory.newConstantIntBlockWith(1, 3)),
            page -> new Page(blockFactory.newConstantIntBlockWith(1, 2)),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(blockFactory.newIntArrayVector(IntStream.range(0, 10).toArray(), 10).asBlock());
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(blockFactory.newIntArrayVector(IntStream.range(0, 10).toArray(), 10).asBlock()),
            page -> new Page(blockFactory.newIntArrayVector(IntStream.range(0, 10).toArray(), 9).asBlock()),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(blockFactory.newIntArrayVector(IntStream.range(0, 100).toArray(), 100).asBlock());
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(
            in,
            page -> new Page(blockFactory.newIntArrayVector(IntStream.range(0, 100).toArray(), 100).asBlock()),
            page -> new Page(blockFactory.newLongArrayVector(LongStream.range(0, 100).toArray(), 100).asBlock()),
            Page::releaseBlocks
        );
        in.releaseBlocks();

        in = new Page(blockFactory.newIntArrayVector(new int[] { 1 }, 1).asBlock());
        EqualsHashCodeTestUtils.checkEqualsAndHashCode(in, page -> {
            page.getBlock(0).incRef();
            return new Page(1, page.getBlock(0));
        },
            page -> new Page(
                blockFactory.newIntArrayVector(new int[] { 1 }, 1).asBlock(),
                blockFactory.newIntArrayVector(new int[] { 1 }, 1).asBlock()
            ),
            Page::releaseBlocks
        );
        in.releaseBlocks();
    }

    public void testEqualityAndHashCode() throws IOException {
        final EqualsHashCodeTestUtils.CopyFunction<Page> copyPageFunction = page -> {
            Block[] blocks = new Block[page.getBlockCount()];
            for (int blockIndex = 0; blockIndex < blocks.length; blockIndex++) {
                blocks[blockIndex] = page.getBlock(blockIndex);
            }
            return new Page(page.getPositionCount(), blocks);
        };

        final EqualsHashCodeTestUtils.MutateFunction<Page> mutatePageFunction = page -> {
            if (page.getPositionCount() > 0) {
                Block[] blocks = new Block[page.getBlockCount()];
                int positions = randomInt(page.getPositionCount() - 1);
                for (int blockIndex = 0; blockIndex < blocks.length; blockIndex++) {
                    Block block = page.getBlock(blockIndex);
                    blocks[blockIndex] = block.elementType()
                        .newBlockBuilder(positions, TestBlockFactory.getNonBreakingInstance())
                        .copyFrom(block, 0, positions)
                        .build();
                }
                return new Page(positions, blocks);
            } else {
                Block[] blocks = new Block[page.getBlockCount() + 1];
                for (int blockIndex = 0; blockIndex < page.getBlockCount(); blockIndex++) {
                    blocks[blockIndex] = page.getBlock(blockIndex);
                }

                ElementType newBlockType = randomValueOtherThanMany(
                    x -> x == ElementType.DOC || x == ElementType.COMPOSITE || x == ElementType.UNKNOWN,
                    () -> randomFrom(ElementType.values())
                );

                blocks[blocks.length - 1] = newBlockType.newBlockBuilder(0, TestBlockFactory.getNonBreakingInstance()).build();
                return new Page(0, blocks);
            }
        };

        int positions = randomIntBetween(0, 512);
        int blockCount = randomIntBetween(0, 256);
        Block[] blocks = new Block[blockCount];
        for (int blockIndex = 0; blockIndex < blockCount; blockIndex++) {
            blocks[blockIndex] = switch (randomInt(9)) {
                case 0 -> blockFactory.newIntArrayVector(randomInts(positions).toArray(), positions).asBlock();
                case 1 -> blockFactory.newLongArrayVector(randomLongs(positions).toArray(), positions).asBlock();
                case 2 -> blockFactory.newFloatArrayVector(randomFloats(positions), positions).asBlock();
                case 3 -> blockFactory.newDoubleArrayVector(randomDoubles(positions).toArray(), positions).asBlock();
                case 4 -> blockFactory.newConstantIntBlockWith(randomInt(), positions);
                case 5 -> blockFactory.newConstantLongBlockWith(randomLong(), positions);
                case 6 -> blockFactory.newConstantDoubleBlockWith(randomDouble(), positions);
                case 7 -> blockFactory.newConstantBytesRefBlockWith(new BytesRef(Integer.toHexString(randomInt())), positions);
                case 8 -> blockFactory.newAggregateMetricDoubleBlock(
                    randomDoubles(positions).toArray(),
                    randomDoubles(positions).toArray(),
                    randomDoubles(positions).toArray(),
                    randomInts(positions).toArray(),
                    positions
                );
                case 9 -> blockFactory.newConstantAggregateMetricDoubleBlock(
                    new AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral(
                        randomDouble(),
                        randomDouble(),
                        randomDouble(),
                        randomInt()
                    ),
                    positions
                );

                default -> throw new AssertionError();
            };
        }
        Page page = new Page(positions, blocks);
        try {
            EqualsHashCodeTestUtils.checkEqualsAndHashCode(page, copyPageFunction, mutatePageFunction);

            EqualsHashCodeTestUtils.checkEqualsAndHashCode(page, this::serializeDeserializePage, null, Page::releaseBlocks);
        } finally {
            page.releaseBlocks();
        }
    }

    public void testBasic() {
        int positions = randomInt(1024);
        Page page = new Page(blockFactory.newIntArrayVector(IntStream.range(0, positions).toArray(), positions).asBlock());
        assertThat(1, is(page.getBlockCount()));
        assertThat(positions, is(page.getPositionCount()));
        IntBlock block = page.getBlock(0);
        IntStream.range(0, positions).forEach(i -> assertThat(i, is(block.getInt(i))));
        page.releaseBlocks();
    }

    public void testAppend() {
        Page page1 = new Page(blockFactory.newIntArrayVector(IntStream.range(0, 10).toArray(), 10).asBlock());
        Page page2 = page1.appendBlock(blockFactory.newLongArrayVector(LongStream.range(0, 10).toArray(), 10).asBlock());
        assertThat(1, is(page1.getBlockCount()));
        assertThat(2, is(page2.getBlockCount()));
        IntBlock block1 = page2.getBlock(0);
        IntStream.range(0, 10).forEach(i -> assertThat(i, is(block1.getInt(i))));
        LongBlock block2 = page2.getBlock(1);
        IntStream.range(0, 10).forEach(i -> assertThat((long) i, is(block2.getLong(i))));
        page2.releaseBlocks();
    }

    public void testAppendToEmpty() {
        Page page1 = new Page(10);
        Page page2 = page1.appendBlock(blockFactory.newLongArrayVector(LongStream.range(0, 10).toArray(), 10).asBlock());
        assertThat(0, is(page1.getBlockCount()));
        assertThat(1, is(page2.getBlockCount()));
        LongBlock block1 = page2.getBlock(0);
        IntStream.range(0, 10).forEach(i -> assertThat((long) i, is(block1.getLong(i))));
        page2.releaseBlocks();
    }

    public void testPageSerializationSimple() throws IOException {
        IntVector toFilter = blockFactory.newIntArrayVector(IntStream.range(0, 20).toArray(), 20);
        Page origPage = new Page(
            blockFactory.newIntArrayVector(IntStream.range(0, 10).toArray(), 10).asBlock(),
            blockFactory.newLongArrayVector(LongStream.range(10, 20).toArray(), 10).asBlock(),
            blockFactory.newFloatArrayVector(randomFloats(10), 10).asBlock(),
            blockFactory.newDoubleArrayVector(LongStream.range(30, 40).mapToDouble(i -> i).toArray(), 10).asBlock(),
            blockFactory.newBytesRefArrayVector(bytesRefArrayOf("0a", "1b", "2c", "3d", "4e", "5f", "6g", "7h", "8i", "9j"), 10).asBlock(),
            blockFactory.newAggregateMetricDoubleBlock(
                randomDoubles(10).toArray(),
                randomDoubles(10).toArray(),
                randomDoubles(10).toArray(),
                randomInts(10).toArray(),
                10
            ),
            blockFactory.newConstantIntBlockWith(randomInt(), 10),
            blockFactory.newConstantLongBlockWith(randomLong(), 10),
            blockFactory.newConstantDoubleBlockWith(randomDouble(), 10),
            blockFactory.newConstantBytesRefBlockWith(new BytesRef(Integer.toHexString(randomInt())), 10),
            blockFactory.newConstantAggregateMetricDoubleBlock(
                new AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral(
                    randomDouble(),
                    randomDouble(),
                    randomDouble(),
                    randomInt()
                ),
                10
            ),
            toFilter.filter(false, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14).asBlock()
        );
        toFilter.close();
        try {
            Page deserPage = serializeDeserializePage(origPage);
            try {
                EqualsHashCodeTestUtils.checkEqualsAndHashCode(origPage, unused -> deserPage);

                for (int i = 0; i < origPage.getBlockCount(); i++) {
                    Vector vector = origPage.getBlock(i).asVector();
                    if (vector != null) {
                        assertEquals(vector.isConstant(), deserPage.getBlock(i).asVector().isConstant());
                    }
                }
            } finally {
                deserPage.releaseBlocks();
            }
        } finally {
            origPage.releaseBlocks();
        }
    }

    public void testPageSerializationEmpty() throws IOException {
        Page origPage = new Page(10);
        try {
            Page deserPage = serializeDeserializePage(origPage);
            try {
                EqualsHashCodeTestUtils.checkEqualsAndHashCode(origPage, unused -> deserPage);
                assertEquals(origPage.getBlockCount(), deserPage.getBlockCount());
                assertEquals(origPage.getPositionCount(), deserPage.getPositionCount());
            } finally {
                deserPage.releaseBlocks();
            }
        } finally {
            origPage.releaseBlocks();
        }
    }

    public void testSerializationListPages() throws IOException {
        final int positions = randomIntBetween(1, 64);
        List<Page> origPages = List.of(
            new Page(blockFactory.newIntArrayVector(randomInts(positions).toArray(), positions).asBlock()),
            new Page(
                blockFactory.newLongArrayVector(randomLongs(positions).toArray(), positions).asBlock(),
                blockFactory.newConstantDoubleBlockWith(randomInt(), positions),
                blockFactory.newConstantAggregateMetricDoubleBlock(
                    new AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral(
                        randomDouble(),
                        randomDouble(),
                        randomDouble(),
                        randomInt()
                    ),
                    positions
                )
            ),
            new Page(blockFactory.newConstantBytesRefBlockWith(new BytesRef("Hello World"), positions)),
            new Page(10)
        );
        try {
            EqualsHashCodeTestUtils.checkEqualsAndHashCode(origPages, page -> {
                try (BytesStreamOutput out = new BytesStreamOutput()) {
                    out.writeCollection(origPages);
                    return blockStreamInput(out).readCollectionAsList(Page::new);
                }
            }, null, pages -> Releasables.close(() -> Iterators.map(pages.iterator(), p -> p::releaseBlocks)));
        } finally {
            Releasables.close(() -> Iterators.map(origPages.iterator(), p -> p::releaseBlocks));
        }
    }

    public void testPageMultiRelease() {
        int positions = randomInt(1024);
        var block = blockFactory.newIntArrayVector(IntStream.range(0, positions).toArray(), positions).asBlock();
        Page page = new Page(block);
        page.releaseBlocks();
        assertThat(block.isReleased(), is(true));
        page.releaseBlocks();
        assertThat(block.isReleased(), is(true));
    }

    public void testSlice() {
        int positions = randomIntBetween(2, 1024);
        int begin = randomIntBetween(0, positions - 1);
        int end = randomIntBetween(begin + 1, positions);
        var block = blockFactory.newIntArrayVector(IntStream.range(0, positions).toArray(), positions).asBlock();
        try (
            Page page = new Page(block);
            Page sliced = page.slice(begin, end);
            Page expected = new Page(blockFactory.newIntArrayVector(IntStream.range(begin, end).toArray(), end - begin).asBlock())
        ) {
            assertThat(block.isReleased(), is(false));
            assertThat(sliced, equalTo(expected));
        }
    }

    public void testFilter() {
        int positions = randomIntBetween(1, 1024);
        int[] allPositions = IntStream.range(0, positions).toArray();
        for (int i = positions - 1; i > 0; i--) {
            int j = randomIntBetween(0, i);
            int tmp = allPositions[i];
            allPositions[i] = allPositions[j];
            allPositions[j] = tmp;
        }
        int[] filterPositions = Arrays.copyOf(allPositions, randomIntBetween(1, positions));
        Arrays.sort(filterPositions);
        var block = blockFactory.newIntArrayVector(IntStream.range(0, positions).toArray(), positions).asBlock();
        try (
            Page page = new Page(block);
            Page filtered = page.filter(false, filterPositions);
            Page expected = new Page(blockFactory.newIntArrayVector(filterPositions, filterPositions.length).asBlock())
        ) {
            assertThat(block.isReleased(), is(false));
            assertThat(filtered, equalTo(expected));
        }
    }

    public void testPageWithBatchMetadataSerialization() throws IOException {
        int positions = randomIntBetween(1, 100);
        long batchId = randomNonNegativeLong();
        int pageIndexInBatch = randomIntBetween(0, 50);
        boolean isLastPage = randomBoolean();

        Page basePage = new Page(
            blockFactory.newIntArrayVector(IntStream.range(0, positions).toArray(), positions).asBlock(),
            blockFactory.newLongArrayVector(LongStream.range(0, positions).toArray(), positions).asBlock()
        );
        Page origPage = basePage.withBatchMetadata(new BatchMetadata(batchId, pageIndexInBatch, isLastPage));
        basePage.releaseBlocks();
        try {
            Page deserPage = serializeDeserializePageWithVersion(origPage, TransportVersion.current());
            try {
                assertThat(deserPage.batchMetadata(), is(notNullValue()));
                BatchMetadata metadata = deserPage.batchMetadata();
                assertThat(metadata.batchId(), is(batchId));
                assertThat(metadata.pageIndexInBatch(), is(pageIndexInBatch));
                assertThat(metadata.isLastPageInBatch(), is(isLastPage));
                assertThat(deserPage.getPositionCount(), is(origPage.getPositionCount()));
                assertThat(deserPage.getBlockCount(), is(origPage.getBlockCount()));
            } finally {
                deserPage.releaseBlocks();
            }
        } finally {
            origPage.releaseBlocks();
        }
    }

    public void testTruncatedBatchMetadataReleasesTheBlocks() throws IOException {
        int positions = between(1, 100);
        try (
            Page page = new Page(blockFactory.newLongArrayVector(LongStream.range(0, positions).toArray(), positions).asBlock());
            BytesStreamOutput out = new BytesStreamOutput()
        ) {
            page.writeTo(out);
            long used = blockFactory.breaker().getUsed();
            BytesReference withoutMetadata = out.bytes().slice(0, out.size() - 1);
            expectThrows(
                EOFException.class,
                () -> new Page(new BlockStreamInput(ByteBufferStreamInput.wrap(BytesReference.toBytes(withoutMetadata)), blockFactory))
            );
            assertThat(blockFactory.breaker().getUsed(), equalTo(used));
        }
    }

    public void testBatchMarkerPageSerialization() throws IOException {
        long batchId = randomNonNegativeLong();
        int pageIndexInBatch = randomIntBetween(0, 50);

        Page origPage = Page.createBatchMarkerPage(batchId, pageIndexInBatch);
        try {
            Page deserPage = serializeDeserializePageWithVersion(origPage, TransportVersion.current());
            try {
                assertThat(deserPage.batchMetadata(), is(notNullValue()));
                BatchMetadata metadata = deserPage.batchMetadata();
                assertThat(metadata.batchId(), is(batchId));
                assertThat(metadata.pageIndexInBatch(), is(pageIndexInBatch));
                assertThat(metadata.isLastPageInBatch(), is(true));
                assertThat(deserPage.isBatchMarkerOnly(), is(true));
                assertThat(deserPage.getPositionCount(), is(0));
                assertThat(deserPage.getBlockCount(), is(0));
            } finally {
                deserPage.releaseBlocks();
            }
        } finally {
            origPage.releaseBlocks();
        }
    }

    public void testPageSerializationWithVersion() throws IOException {
        int positions = randomIntBetween(1, 100);
        Page origPage = new Page(
            blockFactory.newIntArrayVector(IntStream.range(0, positions).toArray(), positions).asBlock(),
            blockFactory.newLongArrayVector(LongStream.range(0, positions).toArray(), positions).asBlock()
        );
        try {
            Page deserPage = serializeDeserializePageWithVersion(origPage, TransportVersion.current());
            try {
                assertThat(deserPage, is(instanceOf(Page.class)));
                assertThat(deserPage.batchMetadata(), is(nullValue()));
                assertThat(deserPage.getPositionCount(), is(origPage.getPositionCount()));
                assertThat(deserPage.getBlockCount(), is(origPage.getBlockCount()));
            } finally {
                deserPage.releaseBlocks();
            }
        } finally {
            origPage.releaseBlocks();
        }
    }

    BytesRefArray bytesRefArrayOf(String... values) {
        var array = new BytesRefArray(values.length, bigArrays);
        Arrays.stream(values).map(BytesRef::new).forEach(array::append);
        return array;
    }

    float[] randomFloats(int size) {
        float[] fa = new float[size];
        IntStream.range(0, size).forEach(i -> fa[i] = randomFloat());
        return fa;
    }
}
