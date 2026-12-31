/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.swisshash.BytesRefSwissHash;
import org.elasticsearch.swisshash.LongSwissHash;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.startsWith;

public class BlockHashTests extends BlockHashTestCase {

    @ParametersFactory
    public static List<Object[]> params() {
        List<Object[]> params = new ArrayList<>();
        params.add(new Object[] { false });
        params.add(new Object[] { true });
        return params;
    }

    private final boolean forcePackedHash;

    public BlockHashTests(@Name("forcePackedHash") boolean forcePackedHash) {
        this.forcePackedHash = forcePackedHash;
    }

    public void testIntHash() {
        int[] values = new int[] { 1, 2, 3, 1, 2, 3, 1, 2, 3 };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:INT], entries=3, size="));
                assertOrds(ordsAndKeys.ords(), 0, 1, 2, 0, 1, 2, 0, 1, 2);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            } else {
                // The keys repeat after every row, so the page has no runs and is hashed row by row, which the description counts.
                assertThat(
                    ordsAndKeys.description(),
                    equalTo("IntBlockHash{channel=0, entries=3, seenNull=false, runPages=0, rowByRowPages=1}")
                );
                assertOrds(ordsAndKeys.ords(), 1, 2, 3, 1, 2, 3, 1, 2, 3);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 4)));
            }
            assertKeys(ordsAndKeys.keys(), 1, 2, 3);
        }, blockFactory.newIntArrayVector(values, values.length).asBlock());
    }

    public void testIntHashWithNulls() {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(4)) {
            builder.appendInt(0);
            builder.appendNull();
            builder.appendInt(2);
            builder.appendNull();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:INT], entries=3, size="));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 1);
                    assertKeys(ordsAndKeys.keys(), 0, null, 2);
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("IntBlockHash{channel=0, entries=2, seenNull=true}"));
                    assertOrds(ordsAndKeys.ords(), 1, 0, 2, 0);
                    assertKeys(ordsAndKeys.keys(), null, 0, 2);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            }, builder);
        }
    }

    public void testIntHashWithMultiValuedFields() {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(8)) {
            builder.appendInt(1);
            builder.beginPositionEntry();
            builder.appendInt(1);
            builder.appendInt(2);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendInt(3);
            builder.appendInt(1);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendInt(3);
            builder.appendInt(3);
            builder.endPositionEntry();
            builder.appendNull();
            builder.beginPositionEntry();
            builder.appendInt(3);
            builder.appendInt(2);
            builder.appendInt(1);
            builder.endPositionEntry();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:INT], entries=4, size="));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 0, 1 },
                        new int[] { 2, 0 },
                        new int[] { 2 },
                        new int[] { 3 },
                        new int[] { 2, 1, 0 }
                    );
                    assertKeys(ordsAndKeys.keys(), 1, 2, 3, null);
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("IntBlockHash{channel=0, entries=3, seenNull=true}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 1, 2 },
                        new int[] { 3, 1 },
                        new int[] { 3 },
                        new int[] { 0 },
                        new int[] { 3, 2, 1 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, 1, 2, 3);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, builder);
        }
    }

    public void testLongHash() {
        long[] values = new long[] { 2, 1, 4, 2, 4, 1, 3, 4 };

        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG], entries=4, size="));
                assertOrds(ordsAndKeys.ords(), 0, 1, 2, 0, 2, 1, 3, 2);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            } else {
                // The keys never repeat twice in a row, so the page has no runs and is hashed row by row, which the description counts.
                assertThat(
                    ordsAndKeys.description(),
                    equalTo("LongBlockHash{channel=0, entries=4, seenNull=false, runPages=0, rowByRowPages=1}")
                );
                assertOrds(ordsAndKeys.ords(), 1, 2, 3, 1, 3, 2, 4, 3);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 5)));
            }
            assertKeys(ordsAndKeys.keys(), 2L, 1L, 4L, 3L);
        }, blockFactory.newLongArrayVector(values, values.length).asBlock());
    }

    /**
     * Builds a {@link LongBlockHash} big enough to form a big core, then replays the keys across
     * several pages so the batched prefetch path ({@code addWithPrefetch}) is exercised and asserted
     * to produce the same ords as the scalar path. {@code shouldPrefetch} is checked once per page,
     * so a single page never reaches the prefetch path: it needs the table primed by an earlier page.
     */
    public void testLongHashHighCardinalityPrefetch() {
        assumeFalse("the packed hash has no long prefetch path", forcePackedHash);
        LongSwissHash.PREFETCH_THRESHOLD = between(1, 1024);
        int distinct = between(2_000, 8_000); // exceeds the small-core capacity so a big core (and the prefetch path) forms
        int pages = between(3, 6);
        try (BlockHash hash = new LongBlockHash(0, blockFactory)) {
            for (int page = 0; page < pages; page++) {
                long[] values = new long[distinct];
                for (int i = 0; i < distinct; i++) {
                    values[i] = i;
                }
                try (LongBlock block = blockFactory.newLongArrayVector(values, distinct).asBlock()) {
                    // value i is first seen at position i on page 0, so it always resolves to ord i + 1
                    hash(true, hash, ordsAndKeys -> {
                        IntBlock ords = ordsAndKeys.ords();
                        for (int p = 0; p < distinct; p++) {
                            assertThat(ords.getInt(p), equalTo(p + 1));
                        }
                    }, block);
                }
            }
            try (IntVector nonEmpty = hash.nonEmpty()) {
                assertThat(nonEmpty.getPositionCount(), equalTo(distinct));
            }
        }
    }

    public void testLongHashWithNulls() {
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(4)) {
            builder.appendLong(0);
            builder.appendNull();
            builder.appendLong(2);
            builder.appendNull();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG], entries=3, size="));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 1);
                    assertKeys(ordsAndKeys.keys(), 0L, null, 2L);
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("LongBlockHash{channel=0, entries=2, seenNull=true}"));
                    assertOrds(ordsAndKeys.ords(), 1, 0, 2, 0);
                    assertKeys(ordsAndKeys.keys(), null, 0L, 2L);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            }, builder);
        }
    }

    public void testLongHashWithMultiValuedFields() {
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(8)) {
            builder.appendLong(1);
            builder.beginPositionEntry();
            builder.appendLong(1);
            builder.appendLong(2);
            builder.appendLong(3);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendLong(1);
            builder.appendLong(1);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendLong(3);
            builder.endPositionEntry();
            builder.appendNull();
            builder.beginPositionEntry();
            builder.appendLong(3);
            builder.appendLong(2);
            builder.appendLong(1);
            builder.endPositionEntry();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG], entries=4, size="));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 0, 1, 2 },
                        new int[] { 0 },
                        new int[] { 2 },
                        new int[] { 3 },
                        new int[] { 2, 1, 0 }
                    );
                    assertKeys(ordsAndKeys.keys(), 1L, 2L, 3L, null);
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("LongBlockHash{channel=0, entries=3, seenNull=true}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 1, 2, 3 },
                        new int[] { 1 },
                        new int[] { 3 },
                        new int[] { 0 },
                        new int[] { 3, 2, 1 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, 1L, 2L, 3L);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, builder);
        }
    }

    public void testDoubleHash() {
        double[] values = new double[] { 2.0, 1.0, 4.0, 2.0, 4.0, 1.0, 3.0, 4.0 };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:DOUBLE], entries=4, size="));
                assertOrds(ordsAndKeys.ords(), 0, 1, 2, 0, 2, 1, 3, 2);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            } else {
                assertThat(ordsAndKeys.description(), equalTo("DoubleBlockHash{channel=0, entries=4, seenNull=false}"));
                assertOrds(ordsAndKeys.ords(), 1, 2, 3, 1, 3, 2, 4, 3);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 5)));
            }
            assertKeys(ordsAndKeys.keys(), 2.0, 1.0, 4.0, 3.0);
        }, blockFactory.newDoubleArrayVector(values, values.length).asBlock());
    }

    public void testDoubleHashWithNulls() {
        try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder(4)) {
            builder.appendDouble(0);
            builder.appendNull();
            builder.appendDouble(2);
            builder.appendNull();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:DOUBLE], entries=3, size="));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 1);
                    assertKeys(ordsAndKeys.keys(), 0.0, null, 2.0);
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("DoubleBlockHash{channel=0, entries=2, seenNull=true}"));
                    assertOrds(ordsAndKeys.ords(), 1, 0, 2, 0);
                    assertKeys(ordsAndKeys.keys(), null, 0.0, 2.0);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            }, builder);
        }
    }

    public void testDoubleHashWithMultiValuedFields() {
        try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder(8)) {
            builder.appendDouble(1);
            builder.beginPositionEntry();
            builder.appendDouble(2);
            builder.appendDouble(3);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendDouble(3);
            builder.appendDouble(2);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendDouble(1);
            builder.endPositionEntry();
            builder.appendNull();
            builder.beginPositionEntry();
            builder.appendDouble(1);
            builder.appendDouble(1);
            builder.appendDouble(2);
            builder.endPositionEntry();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:DOUBLE], entries=4, size="));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 1, 2 },
                        new int[] { 2, 1 },
                        new int[] { 0 },
                        new int[] { 3 },
                        new int[] { 0, 1 }
                    );
                    assertKeys(ordsAndKeys.keys(), 1.0, 2.0, 3.0, null);
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("DoubleBlockHash{channel=0, entries=3, seenNull=true}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 2, 3 },
                        new int[] { 3, 2 },
                        new int[] { 1 },
                        new int[] { 0 },
                        new int[] { 1, 2 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, 1.0, 2.0, 3.0);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, builder);
        }
    }

    public void testBasicBytesRefHash() {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(8)) {
            builder.appendBytesRef(new BytesRef("item-2"));
            builder.appendBytesRef(new BytesRef("item-1"));
            builder.appendBytesRef(new BytesRef("item-4"));
            builder.appendBytesRef(new BytesRef("item-2"));
            builder.appendBytesRef(new BytesRef("item-4"));
            builder.appendBytesRef(new BytesRef("item-1"));
            builder.appendBytesRef(new BytesRef("item-3"));
            builder.appendBytesRef(new BytesRef("item-4"));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 0, 2, 1, 3, 2);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=false}"));
                    assertOrds(ordsAndKeys.ords(), 1, 2, 3, 1, 3, 2, 4, 3);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 5)));
                }
                assertKeys(ordsAndKeys.keys(), "item-2", "item-1", "item-4", "item-3");
            }, builder);
        }
    }

    public void testBytesRefHashWithNulls() {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("cat"));
            builder.appendNull();
            builder.appendBytesRef(new BytesRef("dog"));
            builder.appendNull();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 1);
                    assertKeys(ordsAndKeys.keys(), "cat", null, "dog");
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=2, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(ordsAndKeys.ords(), 1, 0, 2, 0);
                    assertKeys(ordsAndKeys.keys(), null, "cat", "dog");
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            }, builder);
        }
    }

    public void testBytesRefHashWithMultiValuedFields() {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(8)) {
            builder.appendBytesRef(new BytesRef("foo"));
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("foo"));
            builder.appendBytesRef(new BytesRef("bar"));
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("bar"));
            builder.appendBytesRef(new BytesRef("bort"));
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("bort"));
            builder.appendBytesRef(new BytesRef("bar"));
            builder.endPositionEntry();
            builder.appendNull();
            builder.beginPositionEntry();
            builder.appendBytesRef(new BytesRef("bort"));
            builder.appendBytesRef(new BytesRef("bort"));
            builder.appendBytesRef(new BytesRef("bar"));
            builder.endPositionEntry();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 0, 1 },
                        new int[] { 1, 2 },
                        new int[] { 2, 1 },
                        new int[] { 3 },
                        new int[] { 2, 1 }
                    );
                    assertKeys(ordsAndKeys.keys(), "foo", "bar", "bort", null);
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 1, 2 },
                        new int[] { 2, 3 },
                        new int[] { 3, 2 },
                        new int[] { 0 },
                        new int[] { 3, 2 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, "foo", "bar", "bort");
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, builder);
        }
    }

    public void testBasicOrdinals() {
        // 8 positions and a 4-entry dictionary: not dense (needs >= 10 positions), so BytesRefBlockHash
        // hashes values in encounter order rather than dictionary order.
        assertFalse(OrdinalBytesRefBlock.isDense(8, 4));
        try (
            IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(8);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(8)
        ) {
            ords.appendInt(1);
            ords.appendInt(0);
            ords.appendInt(3);
            ords.appendInt(1);
            ords.appendInt(3);
            ords.appendInt(0);
            ords.appendInt(2);
            ords.appendInt(3);
            bytes.appendBytesRef(new BytesRef("item-1"));
            bytes.appendBytesRef(new BytesRef("item-2"));
            bytes.appendBytesRef(new BytesRef("item-3"));
            bytes.appendBytesRef(new BytesRef("item-4"));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 0, 2, 1, 3, 2);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
                    assertKeys(ordsAndKeys.keys(), "item-2", "item-1", "item-4", "item-3");
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=false}"));
                    assertOrds(ordsAndKeys.ords(), 1, 2, 3, 1, 3, 2, 4, 3);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 5)));
                    assertKeys(ordsAndKeys.keys(), "item-2", "item-1", "item-4", "item-3");
                }
            }, new OrdinalBytesRefVector(ords.build(), bytes.build()).asBlock());
        }
    }

    /**
     * A dense ordinal vector still hashes the dictionary once, in dictionary order, even when the
     * first row-seen value is not the first dictionary entry. Every dictionary entry is referenced,
     * as in a dictionary built for the page.
     */
    public void testDenseOrdinalsHashDictionary() {
        assertTrue(OrdinalBytesRefBlock.isDense(10, 4));
        try (
            IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(10);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(4)
        ) {
            // First-seen order is item-2, item-1, item-4, item-3 — not dictionary order.
            ords.appendInt(1);
            ords.appendInt(0);
            ords.appendInt(3);
            ords.appendInt(1);
            ords.appendInt(3);
            ords.appendInt(0);
            ords.appendInt(2);
            ords.appendInt(3);
            ords.appendInt(0);
            ords.appendInt(1);
            bytes.appendBytesRef(new BytesRef("item-1"));
            bytes.appendBytesRef(new BytesRef("item-2"));
            bytes.appendBytesRef(new BytesRef("item-3"));
            bytes.appendBytesRef(new BytesRef("item-4"));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 0, 2, 1, 3, 2, 1, 0);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
                    assertKeys(ordsAndKeys.keys(), "item-2", "item-1", "item-4", "item-3");
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=false}"));
                    assertOrds(ordsAndKeys.ords(), 2, 1, 4, 2, 4, 1, 3, 4, 1, 2);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 5)));
                    assertKeys(ordsAndKeys.keys(), "item-1", "item-2", "item-3", "item-4");
                }
            }, new OrdinalBytesRefVector(ords.build(), bytes.build()).asBlock());
        }
    }

    /**
     * A dense ordinal vector whose dictionary has entries no position references, as after a slice
     * or with a dictionary shared across pages. Those entries must not become groups. The referenced
     * entries are still hashed once, in dictionary order rather than first-seen order.
     */
    public void testDenseOrdinalsSkipUnreferencedDictionaryEntries() {
        assertTrue(OrdinalBytesRefBlock.isDense(10, 4));
        try (
            IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(10);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(4)
        ) {
            // Dictionary order is ghost, a, b, unused. First-seen order is b, a.
            for (int i = 0; i < 5; i++) {
                ords.appendInt(2);
                ords.appendInt(1);
            }
            bytes.appendBytesRef(new BytesRef("ghost"));
            bytes.appendBytesRef(new BytesRef("a"));
            bytes.appendBytesRef(new BytesRef("b"));
            bytes.appendBytesRef(new BytesRef("unused"));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=2, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 0, 1, 0, 1, 0, 1, 0, 1);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 2)));
                    assertKeys(ordsAndKeys.keys(), "b", "a");
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=2, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=false}"));
                    assertOrds(ordsAndKeys.ords(), 2, 1, 2, 1, 2, 1, 2, 1, 2, 1);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 3)));
                    assertKeys(ordsAndKeys.keys(), "a", "b");
                }
            }, new OrdinalBytesRefVector(ords.build(), bytes.build()).asBlock());
        }
    }

    /**
     * A page whose dictionary is the whole row group (far larger than the page) must not insert
     * dictionary entries the page never references.
     */
    public void testSparseOrdinalsDoNotHashUnreferencedDictionaryEntries() {
        int positions = 10;
        int dictionarySize = 20;
        assertFalse(OrdinalBytesRefBlock.isDense(positions, dictionarySize));
        try (
            IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(positions);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(dictionarySize)
        ) {
            // Referenced ordinals, first-seen order d5, d1, d8. The other 17 entries are unused.
            int[] used = { 5, 1, 5, 8, 1, 5, 8, 1, 5, 8 };
            for (int ord : used) {
                ords.appendInt(ord);
            }
            for (int i = 0; i < dictionarySize; i++) {
                bytes.appendBytesRef(new BytesRef("d" + i));
            }

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 0, 2, 1, 0, 2, 1, 0, 2);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=false}"));
                    assertOrds(ordsAndKeys.ords(), 1, 2, 1, 3, 2, 1, 3, 2, 1, 3);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 4)));
                }
                assertKeys(ordsAndKeys.keys(), "d5", "d1", "d8");
            }, new OrdinalBytesRefVector(ords.build(), bytes.build()).asBlock());
        }
    }

    /**
     * A nullable page is an {@link OrdinalBytesRefBlock}, not a vector. When the row-group dictionary
     * is larger than the page, only values the page actually contains become groups.
     */
    public void testSparseOrdinalBlockWithNullDoesNotHashUnreferencedDictionaryEntries() {
        // Dictionary is ghost, b, a, then three more unused entries. First-seen order is a, b.
        // 10 non-null values: isDense fails on the ratio, not on the >= 10 minimum.
        try (
            IntBlock.Builder ords = blockFactory.newIntBlockBuilder(11);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(6)
        ) {
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendNull();
            bytes.appendBytesRef(new BytesRef("ghost"));
            bytes.appendBytesRef(new BytesRef("b"));
            bytes.appendBytesRef(new BytesRef("a"));
            bytes.appendBytesRef(new BytesRef("unused-1"));
            bytes.appendBytesRef(new BytesRef("unused-2"));
            bytes.appendBytesRef(new BytesRef("unused-3"));
            OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(ords.build(), bytes.build());
            assertNull(block.asVector());
            assertFalse(block.isDense());

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 2);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
                    assertKeys(ordsAndKeys.keys(), "a", "b", null);
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=2, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(ordsAndKeys.ords(), 1, 2, 1, 2, 1, 2, 1, 2, 1, 2, 0);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
                    assertKeys(ordsAndKeys.keys(), null, "a", "b");
                }
            }, block);
        }
    }

    /**
     * A dense nullable ordinal block hashes each referenced dictionary entry once, in dictionary
     * order rather than first-seen order. An entry no row references must not become a group.
     */
    public void testDenseOrdinalBlockSkipsUnreferencedDictionaryEntries() {
        // Dictionary order is ghost, a, b. First-seen order is b, a. One null keeps this a block.
        try (
            IntBlock.Builder ords = blockFactory.newIntBlockBuilder(11);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(3)
        ) {
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.appendNull();
            bytes.appendBytesRef(new BytesRef("ghost"));
            bytes.appendBytesRef(new BytesRef("a"));
            bytes.appendBytesRef(new BytesRef("b"));
            OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(ords.build(), bytes.build());
            assertNull(block.asVector());
            assertTrue(block.isDense());

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 2);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
                    assertKeys(ordsAndKeys.keys(), "b", "a", null);
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=2, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(ordsAndKeys.ords(), 2, 1, 2, 1, 2, 1, 2, 1, 2, 1, 0);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
                    assertKeys(ordsAndKeys.keys(), null, "a", "b");
                }
            }, block);
        }
    }

    public void testOrdinalsWithNulls() {
        try (
            IntBlock.Builder ords = blockFactory.newIntBlockBuilder(4);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(2)
        ) {
            ords.appendInt(0);
            ords.appendNull();
            ords.appendInt(1);
            ords.appendNull();
            bytes.appendBytesRef(new BytesRef("cat"));
            bytes.appendBytesRef(new BytesRef("dog"));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 1);
                    assertKeys(ordsAndKeys.keys(), "cat", null, "dog");
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=2, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(ordsAndKeys.ords(), 1, 0, 2, 0);
                    assertKeys(ordsAndKeys.keys(), null, "cat", "dog");
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            }, new OrdinalBytesRefBlock(ords.build(), bytes.build()));
        }
    }

    public void testOrdinalsWithMultiValuedFields() {
        try (
            IntBlock.Builder ords = blockFactory.newIntBlockBuilder(4);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(2)
        ) {
            ords.appendInt(0);
            ords.beginPositionEntry();
            ords.appendInt(0);
            ords.appendInt(1);
            ords.endPositionEntry();
            ords.beginPositionEntry();
            ords.appendInt(1);
            ords.appendInt(2);
            ords.endPositionEntry();
            ords.beginPositionEntry();
            ords.appendInt(2);
            ords.appendInt(1);
            ords.endPositionEntry();
            ords.appendNull();
            ords.beginPositionEntry();
            ords.appendInt(2);
            ords.appendInt(2);
            ords.appendInt(1);
            ords.endPositionEntry();

            bytes.appendBytesRef(new BytesRef("foo"));
            bytes.appendBytesRef(new BytesRef("bar"));
            bytes.appendBytesRef(new BytesRef("bort"));
            OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(ords.build(), bytes.build());
            // Dense, so the multivalued positions go through the dictionary rather than per-value hashing.
            assertTrue(block.isDense());

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 0, 1 },
                        new int[] { 1, 2 },
                        new int[] { 2, 1 },
                        new int[] { 3 },
                        new int[] { 2, 1 }
                    );
                    assertKeys(ordsAndKeys.keys(), "foo", "bar", "bort", null);
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 1, 2 },
                        new int[] { 2, 3 },
                        new int[] { 3, 2 },
                        new int[] { 0 },
                        new int[] { 3, 2 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, "foo", "bar", "bort");
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, block);
        }
    }

    /**
     * A dense multivalued ordinal block whose dictionary has an entry no position references. The
     * entry must not become a group, and an entry referenced only as a later value of a multivalued
     * position ("c") must still get its own group rather than being filed under null.
     */
    public void testDenseMultiValuedOrdinalsSkipUnreferencedDictionaryEntries() {
        try (
            IntBlock.Builder ords = blockFactory.newIntBlockBuilder(8);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(4)
        ) {
            ords.appendInt(1);
            ords.beginPositionEntry();
            ords.appendInt(1);
            ords.appendInt(3);
            ords.endPositionEntry();
            ords.beginPositionEntry();
            ords.appendInt(2);
            ords.appendInt(3);
            ords.endPositionEntry();
            ords.appendInt(2);
            ords.appendNull();
            ords.beginPositionEntry();
            ords.appendInt(1);
            ords.appendInt(2);
            ords.appendInt(2);
            ords.endPositionEntry();
            ords.appendInt(1);
            ords.appendInt(2);

            bytes.appendBytesRef(new BytesRef("ghost"));
            bytes.appendBytesRef(new BytesRef("a"));
            bytes.appendBytesRef(new BytesRef("b"));
            bytes.appendBytesRef(new BytesRef("c"));
            OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(ords.build(), bytes.build());
            assertTrue(block.isDense());

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 0, 1 },
                        new int[] { 2, 1 },
                        new int[] { 2 },
                        new int[] { 3 },
                        new int[] { 0, 2 },
                        new int[] { 0 },
                        new int[] { 2 }
                    );
                    assertKeys(ordsAndKeys.keys(), "a", "c", "b", null);
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 1, 3 },
                        new int[] { 2, 3 },
                        new int[] { 2 },
                        new int[] { 0 },
                        new int[] { 1, 2 },
                        new int[] { 1 },
                        new int[] { 2 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, "a", "b", "c");
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, block);
        }
    }

    /**
     * Dense ordinal pages added to a hash that an earlier page already filled past the prefetch
     * threshold, so hashing a fully referenced dictionary takes the batched prefetch path while a
     * partly referenced one is hashed entry by entry. Both must resolve to the groups the first page
     * created and must not add a group for the unreferenced entry.
     */
    public void testDenseOrdinalsOnPrefetchingHash() {
        assumeFalse("the packed hash has no ordinals path", forcePackedHash);
        BytesRefSwissHash.PREFETCH_THRESHOLD = between(1, 1024);
        int distinct = between(2_000, 8_000); // exceeds the small-core capacity so a big core (and the prefetch path) forms
        int dictionarySize = between(3, 200);
        try (BlockHash hash = new BytesRefBlockHash(0, blockFactory)) {
            try (BytesRefVector.Builder values = blockFactory.newBytesRefVectorBuilder(distinct)) {
                for (int i = 0; i < distinct; i++) {
                    values.appendBytesRef(new BytesRef("v" + i));
                }
                try (BytesRefBlock block = values.build().asBlock()) {
                    // value i is first seen at position i, so it resolves to group i + 1
                    hash(false, hash, ordsAndKeys -> {}, block);
                }
            }
            for (boolean allReferenced : new boolean[] { true, false }) {
                // Dictionary entry d holds the value of group d + 1. When not all are referenced, entry 0 is left out.
                int firstReferenced = allReferenced ? 0 : 1;
                int referencedCount = dictionarySize - firstReferenced;
                int positions = Math.max(10, 2 * dictionarySize) + between(0, 100);
                try (
                    IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(positions);
                    BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(dictionarySize)
                ) {
                    for (int p = 0; p < positions; p++) {
                        ords.appendInt(firstReferenced + p % referencedCount);
                    }
                    for (int d = 0; d < dictionarySize; d++) {
                        bytes.appendBytesRef(new BytesRef("v" + d));
                    }
                    OrdinalBytesRefVector vector = new OrdinalBytesRefVector(ords.build(), bytes.build());
                    try (BytesRefBlock block = vector.asBlock()) {
                        assertTrue(vector.isDense());
                        hash(false, hash, ordsAndKeys -> {
                            IntBlock groupIds = ordsAndKeys.ords();
                            for (int p = 0; p < positions; p++) {
                                assertThat(groupIds.getInt(p), equalTo(firstReferenced + p % referencedCount + 1));
                            }
                        }, block);
                    }
                }
                try (IntVector nonEmpty = hash.nonEmpty()) {
                    assertThat(nonEmpty.getPositionCount(), equalTo(distinct));
                }
            }
        }
    }

    /**
     * A page that is not dense (its dictionary is the whole row group) but repeats a few entries hashes each of them
     * once, in first-seen order, and leaves the rest of the dictionary out.
     */
    public void testRepeatedSparseOrdinals() {
        int positions = 40;
        int dictionarySize = 100;
        // First-seen order d50, d0, d99, d3. Ordinal 0 is referenced.
        int[] used = { 50, 0, 99, 3 };
        assertFalse(OrdinalBytesRefBlock.isDense(positions, dictionarySize));
        try (
            IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(positions);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(dictionarySize)
        ) {
            Integer[] expectedOrds = new Integer[positions];
            for (int p = 0; p < positions; p++) {
                ords.appendInt(used[p % used.length]);
                expectedOrds[p] = p % used.length;
            }
            for (int i = 0; i < dictionarySize; i++) {
                bytes.appendBytesRef(new BytesRef("d" + i));
            }
            OrdinalBytesRefVector vector = new OrdinalBytesRefVector(ords.build(), bytes.build());
            assertNotNull(DictionaryOrdinals.distinct(vector.getOrdinalsVector()));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(ordsAndKeys.ords(), expectedOrds);
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=false}"));
                    assertOrds(ordsAndKeys.ords(), Arrays.stream(expectedOrds).map(o -> o + 1).toArray(Integer[]::new));
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 5)));
                }
                assertKeys(ordsAndKeys.keys(), "d50", "d0", "d99", "d3");
            }, vector.asBlock());
        }
    }

    /**
     * Like {@link #testRepeatedSparseOrdinals}, for a nullable, multivalued block.
     */
    public void testRepeatedSparseOrdinalBlockWithNullsAndMultivalues() {
        try (
            IntBlock.Builder ords = blockFactory.newIntBlockBuilder(12);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(30)
        ) {
            // 14 values, 3 distinct, first-seen order e20, e0, e7.
            ords.appendInt(20);
            ords.appendNull();
            ords.beginPositionEntry().appendInt(0).appendInt(20).endPositionEntry();
            ords.appendInt(7);
            ords.beginPositionEntry().appendInt(7).appendInt(7).appendInt(0).endPositionEntry();
            ords.appendInt(20);
            ords.appendNull();
            ords.appendInt(0);
            ords.beginPositionEntry().appendInt(20).appendInt(7).endPositionEntry();
            ords.appendInt(7);
            ords.appendInt(0);
            ords.appendInt(20);
            for (int i = 0; i < 30; i++) {
                bytes.appendBytesRef(new BytesRef("e" + i));
            }
            OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(ords.build(), bytes.build());
            assertFalse(block.isDense());
            assertNotNull(DictionaryOrdinals.distinct(block.getOrdinalsBlock()));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=4, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 1 },
                        new int[] { 2, 0 },
                        new int[] { 3 },
                        new int[] { 3, 2 },
                        new int[] { 0 },
                        new int[] { 1 },
                        new int[] { 2 },
                        new int[] { 0, 3 },
                        new int[] { 3 },
                        new int[] { 2 },
                        new int[] { 0 }
                    );
                    assertKeys(ordsAndKeys.keys(), "e20", null, "e0", "e7");
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=3, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b, seenNull=true}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 0 },
                        new int[] { 2, 1 },
                        new int[] { 3 },
                        new int[] { 3, 2 },
                        new int[] { 1 },
                        new int[] { 0 },
                        new int[] { 2 },
                        new int[] { 1, 3 },
                        new int[] { 3 },
                        new int[] { 2 },
                        new int[] { 1 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, "e20", "e0", "e7");
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, block);
        }
    }

    /**
     * A page that is not dense and whose values are mostly distinct, as on a high-cardinality Parquet column, is hashed
     * value by value in first-seen order.
     */
    public void testHighCardinalitySparseOrdinals() {
        int positions = 20;
        int dictionarySize = 3 * positions;
        try (
            IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(positions);
            BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(dictionarySize)
        ) {
            String[] expectedKeys = new String[positions];
            for (int p = 0; p < positions; p++) {
                int ord = dictionarySize - 1 - 3 * p;
                ords.appendInt(ord);
                expectedKeys[p] = "d" + ord;
            }
            for (int i = 0; i < dictionarySize; i++) {
                bytes.appendBytesRef(new BytesRef("d" + i));
            }
            OrdinalBytesRefVector vector = new OrdinalBytesRefVector(ords.build(), bytes.build());
            assertFalse(vector.isDense());
            assertNull(DictionaryOrdinals.distinct(vector.getOrdinalsVector()));

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BYTES_REF], entries=20, size="));
                    assertOrds(ordsAndKeys.ords(), IntStream.range(0, positions).boxed().toArray(Integer[]::new));
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, positions)));
                } else {
                    assertThat(ordsAndKeys.description(), startsWith("BytesRefBlockHash{channel=0, entries=20, size="));
                    assertOrds(ordsAndKeys.ords(), IntStream.range(1, positions + 1).boxed().toArray(Integer[]::new));
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, positions + 1)));
                }
                assertKeys(ordsAndKeys.keys(), (Object[]) expectedKeys);
            }, vector.asBlock());
        }
    }

    /**
     * Repeated, not dense ordinal pages added to a hash already past the prefetch threshold: the distinct entries are
     * hashed through the prefetching path and must resolve to the groups the first page created.
     */
    public void testRepeatedSparseOrdinalsOnPrefetchingHash() {
        assumeFalse("the packed hash has no ordinals path", forcePackedHash);
        BytesRefSwissHash.PREFETCH_THRESHOLD = between(1, 1024);
        int distinct = between(2_000, 8_000); // exceeds the small-core capacity so a big core (and the prefetch path) forms
        try (BlockHash hash = new BytesRefBlockHash(0, blockFactory)) {
            try (BytesRefVector.Builder values = blockFactory.newBytesRefVectorBuilder(distinct)) {
                for (int i = 0; i < distinct; i++) {
                    values.appendBytesRef(new BytesRef("v" + i));
                }
                try (BytesRefBlock block = values.build().asBlock()) {
                    // value i is first seen at position i, so it resolves to group i + 1
                    hash(false, hash, ordsAndKeys -> {}, block);
                }
            }
            // The dictionary is the first values; the page references a few dozen of them, each several times.
            int dictionarySize = distinct;
            int referencedCount = between(1, DictionaryOrdinals.EARLY_CHECK_VALUES / DictionaryOrdinals.MIN_AVERAGE_REPEATS);
            int positions = Math.max(DictionaryOrdinals.MIN_VALUES, referencedCount * between(4, 8));
            int stride = dictionarySize / referencedCount;
            try (
                IntVector.Builder ords = blockFactory.newIntVectorFixedBuilder(positions);
                BytesRefVector.Builder bytes = blockFactory.newBytesRefVectorBuilder(dictionarySize)
            ) {
                for (int p = 0; p < positions; p++) {
                    ords.appendInt((p % referencedCount) * stride);
                }
                for (int d = 0; d < dictionarySize; d++) {
                    bytes.appendBytesRef(new BytesRef("v" + d));
                }
                OrdinalBytesRefVector vector = new OrdinalBytesRefVector(ords.build(), bytes.build());
                try (BytesRefBlock block = vector.asBlock()) {
                    assertFalse(vector.isDense());
                    assertNotNull(DictionaryOrdinals.distinct(vector.getOrdinalsVector()));
                    hash(false, hash, ordsAndKeys -> {
                        IntBlock groupIds = ordsAndKeys.ords();
                        for (int p = 0; p < positions; p++) {
                            assertThat(groupIds.getInt(p), equalTo((p % referencedCount) * stride + 1));
                        }
                    }, block);
                }
            }
            try (IntVector nonEmpty = hash.nonEmpty()) {
                assertThat(nonEmpty.getPositionCount(), equalTo(distinct));
            }
        }
    }

    public void testBooleanHashFalseFirst() {
        boolean[] values = new boolean[] { false, true, true, true, true };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BOOLEAN], entries=2, size="));
                assertOrds(ordsAndKeys.ords(), 0, 1, 1, 1, 1);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 2)));
            } else {
                assertThat(
                    ordsAndKeys.description(),
                    equalTo("BooleanBlockHash{channel=0, seenFalse=true, seenTrue=true, seenNull=false}")
                );
                assertOrds(ordsAndKeys.ords(), 1, 2, 2, 2, 2);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 3)));
            }
            assertKeys(ordsAndKeys.keys(), false, true);
        }, blockFactory.newBooleanArrayVector(values, values.length).asBlock());
    }

    public void testBooleanHashTrueFirst() {
        boolean[] values = new boolean[] { true, false, false, true, true };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BOOLEAN], entries=2, size="));
                assertOrds(ordsAndKeys.ords(), 0, 1, 1, 0, 0);
                assertKeys(ordsAndKeys.keys(), true, false);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 2)));
            } else {
                assertThat(
                    ordsAndKeys.description(),
                    equalTo("BooleanBlockHash{channel=0, seenFalse=true, seenTrue=true, seenNull=false}")
                );
                assertOrds(ordsAndKeys.ords(), 2, 1, 1, 2, 2);
                assertKeys(ordsAndKeys.keys(), false, true);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(1, 3)));
            }
        }, blockFactory.newBooleanArrayVector(values, values.length).asBlock());
    }

    public void testBooleanHashTrueOnly() {
        boolean[] values = new boolean[] { true, true, true, true };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BOOLEAN], entries=1, size="));
                assertOrds(ordsAndKeys.ords(), 0, 0, 0, 0);
                assertKeys(ordsAndKeys.keys(), true);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(TestBlockFactory.getNonBreakingInstance().newConstantIntVector(0, 1)));
            } else {
                assertThat(
                    ordsAndKeys.description(),
                    equalTo("BooleanBlockHash{channel=0, seenFalse=false, seenTrue=true, seenNull=false}")
                );
                assertOrds(ordsAndKeys.ords(), 2, 2, 2, 2);
                assertKeys(ordsAndKeys.keys(), true);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(TestBlockFactory.getNonBreakingInstance().newConstantIntVector(2, 1)));
            }
        }, blockFactory.newBooleanArrayVector(values, values.length).asBlock());
    }

    public void testBooleanHashFalseOnly() {
        boolean[] values = new boolean[] { false, false, false, false };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BOOLEAN], entries=1, size="));
                assertOrds(ordsAndKeys.ords(), 0, 0, 0, 0);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(TestBlockFactory.getNonBreakingInstance().newConstantIntVector(0, 1)));
            } else {
                assertThat(
                    ordsAndKeys.description(),
                    equalTo("BooleanBlockHash{channel=0, seenFalse=true, seenTrue=false, seenNull=false}")
                );
                assertOrds(ordsAndKeys.ords(), 1, 1, 1, 1);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(TestBlockFactory.getNonBreakingInstance().newConstantIntVector(1, 1)));
            }
            assertKeys(ordsAndKeys.keys(), false);
        }, blockFactory.newBooleanArrayVector(values, values.length).asBlock());
    }

    public void testBooleanHashWithNulls() {
        try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(4)) {
            builder.appendBoolean(false);
            builder.appendNull();
            builder.appendBoolean(true);
            builder.appendNull();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BOOLEAN], entries=3, size="));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 1);
                    assertKeys(ordsAndKeys.keys(), false, null, true);
                } else {
                    assertThat(
                        ordsAndKeys.description(),
                        equalTo("BooleanBlockHash{channel=0, seenFalse=true, seenTrue=true, seenNull=true}")
                    );
                    assertOrds(ordsAndKeys.ords(), 1, 0, 2, 0);
                    assertKeys(ordsAndKeys.keys(), null, false, true);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            }, builder);
        }
    }

    public void testBooleanHashWithMultiValuedFields() {
        try (BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(8)) {
            builder.appendBoolean(false);
            builder.beginPositionEntry();
            builder.appendBoolean(false);
            builder.appendBoolean(true);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendBoolean(true);
            builder.appendBoolean(false);
            builder.endPositionEntry();
            builder.beginPositionEntry();
            builder.appendBoolean(true);
            builder.endPositionEntry();
            builder.appendNull();
            builder.beginPositionEntry();
            builder.appendBoolean(true);
            builder.appendBoolean(true);
            builder.appendBoolean(false);
            builder.endPositionEntry();

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:BOOLEAN], entries=3, size="));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0 },
                        new int[] { 0, 1 },
                        new int[] { 0, 1 },  // Order is not preserved
                        new int[] { 1 },
                        new int[] { 2 },
                        new int[] { 0, 1 }
                    );
                    assertKeys(ordsAndKeys.keys(), false, true, null);
                } else {
                    assertThat(
                        ordsAndKeys.description(),
                        equalTo("BooleanBlockHash{channel=0, seenFalse=true, seenTrue=true, seenNull=true}")
                    );
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 1 },
                        new int[] { 1, 2 },
                        new int[] { 1, 2 },  // Order is not preserved
                        new int[] { 2 },
                        new int[] { 0 },
                        new int[] { 1, 2 }
                    );
                    assertKeys(ordsAndKeys.keys(), null, false, true);
                }
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 3)));
            }, builder);
        }
    }

    public void testNullHash() {
        Object[] values = new Object[] { null, null, null, null };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:NULL], entries=1, size="));
            } else {
                assertThat(ordsAndKeys.description(), equalTo("NullBlockHash{channel=0, seenNull=true}"));
            }
            assertOrds(ordsAndKeys.ords(), 0, 0, 0, 0);
            assertThat(ordsAndKeys.nonEmpty(), equalTo(TestBlockFactory.getNonBreakingInstance().newConstantIntVector(0, 1)));
            assertKeys(ordsAndKeys.keys(), new Object[][] { new Object[] { null } });
        }, blockFactory.newConstantNullBlock(values.length));
    }

    public void testLongLongHash() {
        long[] values1 = new long[] { 0, 1, 0, 1, 0, 1 };
        long[] values2 = new long[] { 0, 0, 0, 1, 1, 1 };
        hash(ordsAndKeys -> {
            Object[][] expectedKeys = {
                new Object[] { 0L, 0L },
                new Object[] { 1L, 0L },
                new Object[] { 1L, 1L },
                new Object[] { 0L, 1L } };

            assertThat(
                ordsAndKeys.description(),
                forcePackedHash
                    ? startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:LONG], entries=4, size=")
                    : equalTo("LongLongBlockHash{channels=[0,1], entries=4}")
            );
            assertOrds(ordsAndKeys.ords(), 0, 1, 0, 2, 3, 2);
            assertKeys(ordsAndKeys.keys(), expectedKeys);
            assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
        },
            blockFactory.newLongArrayVector(values1, values1.length).asBlock(),
            blockFactory.newLongArrayVector(values2, values2.length).asBlock()
        );
    }

    private void append(LongBlock.Builder b1, LongBlock.Builder b2, long[] v1, long[] v2) {
        if (v1 == null) {
            b1.appendNull();
        } else if (v1.length == 1) {
            b1.appendLong(v1[0]);
        } else {
            b1.beginPositionEntry();
            for (long v : v1) {
                b1.appendLong(v);
            }
            b1.endPositionEntry();
        }
        if (v2 == null) {
            b2.appendNull();
        } else if (v2.length == 1) {
            b2.appendLong(v2[0]);
        } else {
            b2.beginPositionEntry();
            for (long v : v2) {
                b2.appendLong(v);
            }
            b2.endPositionEntry();
        }
    }

    public void testLongLongHashWithMultiValuedFields() {
        try (LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(8); LongBlock.Builder b2 = blockFactory.newLongBlockBuilder(8)) {
            append(b1, b2, new long[] { 1, 2 }, new long[] { 10, 20 });
            append(b1, b2, new long[] { 1, 2 }, new long[] { 10 });
            append(b1, b2, new long[] { 1 }, new long[] { 10, 20 });
            append(b1, b2, new long[] { 1 }, new long[] { 10 });
            append(b1, b2, null, new long[] { 10 });
            append(b1, b2, new long[] { 1 }, null);
            append(b1, b2, new long[] { 1, 1, 1 }, new long[] { 10, 10, 10 });
            append(b1, b2, new long[] { 1, 1, 2, 2 }, new long[] { 10, 20, 20 });
            append(b1, b2, new long[] { 1, 2, 3 }, new long[] { 30, 30, 10 });

            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:LONG], entries=10, size="));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0, 1, 2, 3 },
                        new int[] { 0, 2 },
                        new int[] { 0, 1 },
                        new int[] { 0 },
                        new int[] { 4 },
                        new int[] { 5 },
                        new int[] { 0 },
                        new int[] { 0, 1, 2, 3 },
                        new int[] { 6, 0, 7, 2, 8, 9 }
                    );
                    assertKeys(
                        ordsAndKeys.keys(),
                        new Object[][] {
                            new Object[] { 1L, 10L },
                            new Object[] { 1L, 20L },
                            new Object[] { 2L, 10L },
                            new Object[] { 2L, 20L },
                            new Object[] { null, 10L },
                            new Object[] { 1L, null },
                            new Object[] { 1L, 30L },
                            new Object[] { 2L, 30L },
                            new Object[] { 3L, 30L },
                            new Object[] { 3L, 10L }, }
                    );
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 10)));
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("LongLongBlockHash{channels=[0,1], entries=8}"));
                    assertOrds(
                        ordsAndKeys.ords(),
                        new int[] { 0, 1, 2, 3 },
                        new int[] { 0, 2 },
                        new int[] { 0, 1 },
                        new int[] { 0 },
                        null,
                        null,
                        new int[] { 0 },
                        new int[] { 0, 1, 2, 3 },
                        new int[] { 4, 0, 5, 2, 6, 7 }
                    );
                    assertKeys(
                        ordsAndKeys.keys(),
                        new Object[][] {
                            new Object[] { 1L, 10L },
                            new Object[] { 1L, 20L },
                            new Object[] { 2L, 10L },
                            new Object[] { 2L, 20L },
                            new Object[] { 1L, 30L },
                            new Object[] { 2L, 30L },
                            new Object[] { 3L, 30L },
                            new Object[] { 3L, 10L }, }
                    );
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 8)));
                }
            }, b1, b2);
        }
    }

    public void testLongLongHashHugeCombinatorialExplosion() {
        long[] v1 = LongStream.range(0, 5000).toArray();
        long[] v2 = LongStream.range(100, 200).toArray();

        try (
            LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(v1.length);
            LongBlock.Builder b2 = blockFactory.newLongBlockBuilder(v2.length)
        ) {
            append(b1, b2, v1, v2);
            int[] expectedEntries = new int[1];
            int pageSize = between(1000, 16 * 1024);
            hash(ordsAndKeys -> {
                int start = expectedEntries[0];
                expectedEntries[0] = Math.min(expectedEntries[0] + pageSize, v1.length * v2.length);
                assertThat(
                    ordsAndKeys.description(),
                    forcePackedHash
                        ? startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:LONG], entries=" + expectedEntries[0] + ", size=")
                        : equalTo("LongLongBlockHash{channels=[0,1], entries=" + expectedEntries[0] + "}")
                );
                assertOrds(ordsAndKeys.ords(), IntStream.range(start, expectedEntries[0]).toArray());
                assertKeys(
                    ordsAndKeys.keys(),
                    IntStream.range(0, expectedEntries[0])
                        .mapToObj(i -> new Object[] { v1[i / v2.length], v2[i % v2.length] })
                        .toArray(l -> new Object[l][])
                );
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, expectedEntries[0])));
            }, pageSize, b1, b2);

            assertThat("misconfigured test", expectedEntries[0], greaterThan(0));
        }
    }

    /**
     * The second column has enough values in a position to be deduplicated by sorting rather than
     * by copying the missing values (see {@code MultivalueDedupeLong.ALWAYS_COPY_MISSING}).
     */
    public void testLongLongHashManyValuesInSecondColumn() {
        long[] v1 = LongStream.range(0, between(1, 3)).toArray();
        long[] v2 = LongStream.range(100, 100 + between(300, 1000)).toArray();
        try (
            LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(v1.length);
            LongBlock.Builder b2 = blockFactory.newLongBlockBuilder(v2.length)
        ) {
            append(b1, b2, v1, v2);
            int entries = v1.length * v2.length;
            hash(ordsAndKeys -> {
                assertThat(
                    ordsAndKeys.description(),
                    forcePackedHash
                        ? startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:LONG], entries=" + entries + ", size=")
                        : equalTo("LongLongBlockHash{channels=[0,1], entries=" + entries + "}")
                );
                assertOrds(ordsAndKeys.ords(), IntStream.range(0, entries).toArray());
                assertKeys(
                    ordsAndKeys.keys(),
                    IntStream.range(0, entries)
                        .mapToObj(i -> new Object[] { v1[i / v2.length], v2[i % v2.length] })
                        .toArray(l -> new Object[l][])
                );
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, entries)));
            }, b1, b2);
        }
    }

    public void testIntLongHash() {
        int[] values1 = new int[] { 0, 1, 0, -1, 0, -1 };
        long[] values2 = new long[] { 0, 0, 0, 1, 1, 1 };
        Object[][] expectedKeys = { new Object[] { 0, 0L }, new Object[] { 1, 0L }, new Object[] { -1, 1L }, new Object[] { 0, 1L } };
        hash(ordsAndKeys -> {
            if (forcePackedHash) {
                assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:INT, 1:LONG], entries=4, size="));
                assertThat(ordsAndKeys.description(), endsWith("b}"));
            } else {
                assertThat(
                    ordsAndKeys.description(),
                    startsWith("LongIntBlockHash{keys=[LongKey[channel=1], IntKey[channel=0]], entries=4")
                );
                assertThat(ordsAndKeys.description(), endsWith("b}"));
            }
            assertOrds(ordsAndKeys.ords(), 0, 1, 0, 2, 3, 2);
            assertKeys(ordsAndKeys.keys(), expectedKeys);
        },
            blockFactory.newIntArrayVector(values1, values1.length).asBlock(),
            blockFactory.newLongArrayVector(values2, values2.length).asBlock()
        );
    }

    public void testLongIntHashWithNulls() {
        try (var longsBuilder = blockFactory.newLongBlockBuilder(6); var intsBuilder = blockFactory.newIntBlockBuilder(6)) {
            longsBuilder.appendLong(2);
            longsBuilder.appendNull();
            longsBuilder.appendLong(3);
            longsBuilder.appendLong(2);
            longsBuilder.appendNull();
            longsBuilder.appendLong(1);
            longsBuilder.appendLong(3);

            intsBuilder.appendInt(-1);
            intsBuilder.appendInt(1);
            intsBuilder.appendInt(5);
            intsBuilder.appendNull();
            intsBuilder.appendNull();
            intsBuilder.appendInt(-10);
            intsBuilder.appendInt(5);
            Object[][] expectedKeys = {
                new Object[] { 2L, -1 },
                new Object[] { null, 1 },
                new Object[] { 3L, 5 },
                new Object[] { 2L, null },
                new Object[] { null, null },
                new Object[] { 1L, -10 } };
            hash(ordsAndKeys -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:INT], entries=6, size="));
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                } else {
                    assertThat(
                        ordsAndKeys.description(),
                        startsWith("LongIntBlockHash{keys=[LongKey[channel=0], IntKey[channel=1]], entries=6, size=")
                    );
                    assertThat(ordsAndKeys.description(), endsWith("b}"));
                }
                assertOrds(ordsAndKeys.ords(), 0, 1, 2, 3, 4, 5, 2);
                assertKeys(ordsAndKeys.keys(), expectedKeys);
            }, longsBuilder.build(), intsBuilder.build());
        }
    }

    public void testLongDoubleHash() {
        long[] values1 = new long[] { 0, 1, 0, 1, 0, 1 };
        double[] values2 = new double[] { 0, 0, 0, 1, 1, 1 };
        Object[][] expectedKeys = { new Object[] { 0L, 0d }, new Object[] { 1L, 0d }, new Object[] { 1L, 1d }, new Object[] { 0L, 1d } };
        hash((OrdsAndKeys ordsAndKeys) -> {
            assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:DOUBLE], entries=4, size="));
            assertThat(ordsAndKeys.description(), endsWith("b}"));
            assertOrds(ordsAndKeys.ords(), 0, 1, 0, 2, 3, 2);
            assertKeys(ordsAndKeys.keys(), expectedKeys);
        },
            blockFactory.newLongArrayVector(values1, values1.length).asBlock(),
            blockFactory.newDoubleArrayVector(values2, values2.length).asBlock()
        );
    }

    public void testIntBooleanHash() {
        int[] values1 = new int[] { 0, 1, 0, 1, 0, 1 };
        boolean[] values2 = new boolean[] { false, false, false, true, true, true };
        Object[][] expectedKeys = {
            new Object[] { 0, false },
            new Object[] { 1, false },
            new Object[] { 1, true },
            new Object[] { 0, true } };
        hash((OrdsAndKeys ordsAndKeys) -> {
            assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:INT, 1:BOOLEAN], entries=4, size="));
            assertThat(ordsAndKeys.description(), endsWith("b}"));
            assertOrds(ordsAndKeys.ords(), 0, 1, 0, 2, 3, 2);
            assertKeys(ordsAndKeys.keys(), expectedKeys);
        },
            blockFactory.newIntArrayVector(values1, values1.length).asBlock(),
            blockFactory.newBooleanArrayVector(values2, values2.length).asBlock()
        );
    }

    public void testLongLongHashWithNull() {
        try (LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(2); LongBlock.Builder b2 = blockFactory.newLongBlockBuilder(2)) {
            b1.appendLong(1);
            b2.appendLong(0);
            b1.appendNull();
            b2.appendNull();
            b1.appendLong(0);
            b2.appendLong(1);
            b1.appendLong(0);
            b2.appendNull();
            b1.appendNull();
            b2.appendLong(0);

            hash((OrdsAndKeys ordsAndKeys) -> {
                if (forcePackedHash) {
                    assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:LONG], entries=5, size="));
                    assertOrds(ordsAndKeys.ords(), 0, 1, 2, 3, 4);
                    assertKeys(
                        ordsAndKeys.keys(),
                        new Object[][] {
                            new Object[] { 1L, 0L },
                            new Object[] { null, null },
                            new Object[] { 0L, 1L },
                            new Object[] { 0L, null },
                            new Object[] { null, 0L }, }
                    );
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 5)));
                } else {
                    assertThat(ordsAndKeys.description(), equalTo("LongLongBlockHash{channels=[0,1], entries=2}"));
                    assertOrds(ordsAndKeys.ords(), 0, null, 1, null, null);
                    assertKeys(ordsAndKeys.keys(), new Object[][] { new Object[] { 1L, 0L }, new Object[] { 0L, 1L } });
                    assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 2)));
                }
            }, b1, b2);
        }
    }

    public void testLongBytesRefHash() {
        try (
            LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(8);
            BytesRefBlock.Builder b2 = blockFactory.newBytesRefBlockBuilder(8)
        ) {
            append(b1, b2, new long[] { 0 }, new String[] { "cat" });
            append(b1, b2, new long[] { 1 }, new String[] { "cat" });
            append(b1, b2, new long[] { 0 }, new String[] { "cat" });
            append(b1, b2, new long[] { 1 }, new String[] { "dog" });
            append(b1, b2, new long[] { 0 }, new String[] { "dog" });
            append(b1, b2, new long[] { 1 }, new String[] { "dog" });
            Object[][] expectedKeys = {
                new Object[] { 0L, "cat" },
                new Object[] { 1L, "cat" },
                new Object[] { 1L, "dog" },
                new Object[] { 0L, "dog" } };

            hash((OrdsAndKeys ordsAndKeys) -> {
                assertThat(
                    ordsAndKeys.description(),
                    startsWith(
                        forcePackedHash
                            ? "PackedValuesBlockHash{groups=[0:LONG, 1:BYTES_REF], entries=4, size="
                            : "LongBytesRefBlockHash{keys=[LongKey[channel=0], BytesRefKey[channel=1]], entries=4, size="
                    )
                );
                assertOrds(ordsAndKeys.ords(), 0, 1, 0, 2, 3, 2);
                assertKeys(ordsAndKeys.keys(), expectedKeys);
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
            }, b1, b2);
        }
    }

    public void testLongBytesRefHashWithNull() {
        try (
            LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(2);
            BytesRefBlock.Builder b2 = blockFactory.newBytesRefBlockBuilder(2)
        ) {
            append(b1, b2, new long[] { 1 }, new String[] { "cat" });
            append(b1, b2, null, null);
            append(b1, b2, new long[] { 0 }, new String[] { "dog" });
            append(b1, b2, new long[] { 0 }, null);
            append(b1, b2, null, new String[] { "nn" });

            // Either path (packed or adaptive) handles nulls correctly: the adaptive hash sees a non-vector
            // page and migrates to PackedValuesBlockHash before doing any work, so ord assignment matches.
            hash((OrdsAndKeys ordsAndKeys) -> {
                assertThat(
                    ordsAndKeys.description(),
                    startsWith(
                        forcePackedHash
                            ? "PackedValuesBlockHash{groups=[0:LONG, 1:BYTES_REF], entries=5, size="
                            : "LongBytesRefBlockHash{keys=[LongKey[channel=0], BytesRefKey[channel=1]], entries=5, size="
                    )
                );
                assertOrds(ordsAndKeys.ords(), 0, 1, 2, 3, 4);
                assertKeys(
                    ordsAndKeys.keys(),
                    new Object[][] {
                        new Object[] { 1L, "cat" },
                        new Object[] { null, null },
                        new Object[] { 0L, "dog" },
                        new Object[] { 0L, null },
                        new Object[] { null, "nn" } }
                );
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 5)));
            }, b1, b2);
        }
    }

    private void append(LongBlock.Builder b1, BytesRefBlock.Builder b2, long[] v1, String[] v2) {
        if (v1 == null) {
            b1.appendNull();
        } else if (v1.length == 1) {
            b1.appendLong(v1[0]);
        } else {
            b1.beginPositionEntry();
            for (long v : v1) {
                b1.appendLong(v);
            }
            b1.endPositionEntry();
        }
        if (v2 == null) {
            b2.appendNull();
        } else if (v2.length == 1) {
            b2.appendBytesRef(new BytesRef(v2[0]));
        } else {
            b2.beginPositionEntry();
            for (String v : v2) {
                b2.appendBytesRef(new BytesRef(v));
            }
            b2.endPositionEntry();
        }
    }

    // Returns the size of the bytesRefBlockHash depending on the underlying implementation.
    static String byteRefBlockHashSize() {
        if (HashImplFactory.SWISS_HASH_AVAILABLE) {
            return "35144b";
        }
        return "531b";
    }

    public void testLongBytesRefHashWithMultiValuedFields() {
        try (
            LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(8);
            BytesRefBlock.Builder b2 = blockFactory.newBytesRefBlockBuilder(8)
        ) {
            append(b1, b2, new long[] { 1, 2 }, new String[] { "a", "b" });
            append(b1, b2, new long[] { 1, 2 }, new String[] { "a" });
            append(b1, b2, new long[] { 1 }, new String[] { "a", "b" });
            append(b1, b2, new long[] { 1 }, new String[] { "a" });
            append(b1, b2, null, new String[] { "a" });
            append(b1, b2, new long[] { 1 }, null);
            append(b1, b2, new long[] { 1, 1, 1 }, new String[] { "a", "a", "a" });
            append(b1, b2, new long[] { 1, 1, 2, 2 }, new String[] { "a", "b", "b" });
            append(b1, b2, new long[] { 1, 2, 3 }, new String[] { "c", "c", "a" });

            // MV inputs cannot be vectors, so the adaptive hash migrates to PackedValuesBlockHash on
            // the first page. Ord assignment then matches the forced-packed branch exactly.
            hash((OrdsAndKeys ordsAndKeys) -> {
                assertThat(
                    ordsAndKeys.description(),
                    startsWith(
                        forcePackedHash
                            ? "PackedValuesBlockHash{groups=[0:LONG, 1:BYTES_REF], entries=10, size="
                            : "LongBytesRefBlockHash{keys=[LongKey[channel=0], BytesRefKey[channel=1]], entries=10, size="
                    )
                );
                assertOrds(
                    ordsAndKeys.ords(),
                    new int[] { 0, 1, 2, 3 },
                    new int[] { 0, 2 },
                    new int[] { 0, 1 },
                    new int[] { 0 },
                    new int[] { 4 },
                    new int[] { 5 },
                    new int[] { 0 },
                    new int[] { 0, 1, 2, 3 },
                    new int[] { 6, 0, 7, 2, 8, 9 }
                );
                assertKeys(
                    ordsAndKeys.keys(),
                    new Object[][] {
                        new Object[] { 1L, "a" },
                        new Object[] { 1L, "b" },
                        new Object[] { 2L, "a" },
                        new Object[] { 2L, "b" },
                        new Object[] { null, "a" },
                        new Object[] { 1L, null },
                        new Object[] { 1L, "c" },
                        new Object[] { 2L, "c" },
                        new Object[] { 3L, "c" },
                        new Object[] { 3L, "a" }, }
                );
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 10)));
            }, b1, b2);
        }
    }

    public void testBytesRefLongHashHugeCombinatorialExplosion() {
        long[] v1 = LongStream.range(0, 3000).toArray();
        String[] v2 = LongStream.range(100, 200).mapToObj(l -> "a" + l).toArray(String[]::new);

        try (
            LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(v1.length);
            BytesRefBlock.Builder b2 = blockFactory.newBytesRefBlockBuilder(v2.length);
        ) {
            append(b1, b2, v1, v2);
            int[] expectedEntries = new int[1];
            int pageSize = between(1000, 16 * 1024);
            // The single MV row forces both paths through PackedValuesBlockHash (the adaptive hash
            // migrates immediately on a non-vector page), so ords/keys are identical.
            hash(ordsAndKeys -> {
                int start = expectedEntries[0];
                expectedEntries[0] = Math.min(expectedEntries[0] + pageSize, v1.length * v2.length);
                assertThat(
                    ordsAndKeys.description(),
                    startsWith(
                        forcePackedHash
                            ? "PackedValuesBlockHash{groups=[0:LONG, 1:BYTES_REF], entries=" + expectedEntries[0] + ", size="
                            : "LongBytesRefBlockHash{keys=[LongKey[channel=0], BytesRefKey[channel=1]], entries="
                                + expectedEntries[0]
                                + ", size="
                    )
                );
                assertOrds(ordsAndKeys.ords(), IntStream.range(start, expectedEntries[0]).toArray());
                assertKeys(
                    ordsAndKeys.keys(),
                    IntStream.range(0, expectedEntries[0])
                        .mapToObj(i -> new Object[] { v1[i / v2.length], v2[i % v2.length] })
                        .toArray(l -> new Object[l][])
                );
                assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, expectedEntries[0])));
            }, pageSize, b1, b2);

            assertThat("misconfigured test", expectedEntries[0], greaterThan(0));
        }
    }

    public void testLongNull() {
        long[] values = new long[] { 0, 1, 0, 2, 3, 1 };
        hash(ordsAndKeys -> {
            Object[][] expectedKeys = {
                new Object[] { 0L, null },
                new Object[] { 1L, null },
                new Object[] { 2L, null },
                new Object[] { 3L, null } };

            assertThat(ordsAndKeys.description(), startsWith("PackedValuesBlockHash{groups=[0:LONG, 1:NULL], entries=4, size="));
            assertOrds(ordsAndKeys.ords(), 0, 1, 0, 2, 3, 1);
            assertKeys(ordsAndKeys.keys(), expectedKeys);
            assertThat(ordsAndKeys.nonEmpty(), equalTo(intRange(0, 4)));
        }, blockFactory.newLongArrayVector(values, values.length).asBlock(), blockFactory.newConstantNullBlock(values.length));
    }

    public void test2BytesRefsHighCardinalityKey() {
        final Page page;
        int positions1 = 10;
        int positions2 = 100_000;
        if (randomBoolean()) {
            positions1 = 100_000;
            positions2 = 10;
        }
        final int totalPositions = positions1 * positions2;
        try (
            BytesRefBlock.Builder builder1 = blockFactory.newBytesRefBlockBuilder(totalPositions);
            BytesRefBlock.Builder builder2 = blockFactory.newBytesRefBlockBuilder(totalPositions);
        ) {
            for (int i = 0; i < positions1; i++) {
                for (int p = 0; p < positions2; p++) {
                    builder1.appendBytesRef(new BytesRef("abcdef" + i));
                    builder2.appendBytesRef(new BytesRef("abcdef" + p));
                }
            }
            page = new Page(builder1.build(), builder2.build());
        }
        record Output(int offset, IntBlock block, IntVector vector) implements Releasable {
            @Override
            public void close() {
                Releasables.close(block, vector);
            }
        }
        List<Output> output = new ArrayList<>();

        try (BlockHash hash1 = new BytesRef2BlockHash(blockFactory, 0, 1, totalPositions);) {
            hash1.add(page, new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    groupIds.incRef();
                    output.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    groupIds.incRef();
                    output.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    groupIds.incRef();
                    output.add(new Output(positionOffset, null, groupIds));
                }

                @Override
                public void close() {
                    fail("hashes should not close AddInput");
                }
            });

            try (IntVector nonEmpty = hash1.nonEmpty()) {
                Block[] keys = hash1.getKeys(nonEmpty);
                try {
                    Set<String> distinctKeys = new HashSet<>();
                    BytesRefBlock block0 = (BytesRefBlock) keys[0];
                    BytesRefBlock block1 = (BytesRefBlock) keys[1];
                    BytesRef scratch = new BytesRef();
                    StringBuilder builder = new StringBuilder();
                    for (int i = 0; i < totalPositions; i++) {
                        builder.setLength(0);
                        builder.append(BytesRefs.toString(block0.getBytesRef(i, scratch)));
                        builder.append("#");
                        builder.append(BytesRefs.toString(block1.getBytesRef(i, scratch)));
                        distinctKeys.add(builder.toString());
                    }
                    assertThat(distinctKeys.size(), equalTo(totalPositions));
                } finally {
                    Releasables.close(keys);
                }
            }
        } finally {
            Releasables.close(output);
            page.releaseBlocks();
        }
    }

    public void test2BytesRefs() {
        final Page page;
        final int positions = randomIntBetween(1, 1000);
        final boolean generateVector = randomBoolean();
        try (
            BytesRefBlock.Builder builder1 = blockFactory.newBytesRefBlockBuilder(positions);
            BytesRefBlock.Builder builder2 = blockFactory.newBytesRefBlockBuilder(positions);
        ) {
            List<BytesRefBlock.Builder> builders = List.of(builder1, builder2);
            for (int p = 0; p < positions; p++) {
                for (BytesRefBlock.Builder builder : builders) {
                    int valueCount = generateVector ? 1 : between(0, 3);
                    switch (valueCount) {
                        case 0 -> builder.appendNull();
                        case 1 -> builder.appendBytesRef(new BytesRef(Integer.toString(between(1, 100))));
                        default -> {
                            builder.beginPositionEntry();
                            for (int v = 0; v < valueCount; v++) {
                                builder.appendBytesRef(new BytesRef(Integer.toString(between(1, 100))));
                            }
                            builder.endPositionEntry();
                        }
                    }
                }
            }
            page = new Page(builder1.build(), builder2.build());
        }
        final int emitBatchSize = between(positions, 10 * 1024);
        var groupSpecs = List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF), new BlockHash.GroupSpec(1, ElementType.BYTES_REF));
        record Output(int offset, IntBlock block, IntVector vector) implements Releasable {
            @Override
            public void close() {
                Releasables.close(block, vector);
            }
        }
        List<Output> output1 = new ArrayList<>();
        List<Output> output2 = new ArrayList<>();
        try (
            BlockHash hash1 = new BytesRef2BlockHash(blockFactory, 0, 1, emitBatchSize);
            BlockHash hash2 = new PackedValuesBlockHash(groupSpecs, blockFactory, emitBatchSize)
        ) {
            hash1.add(page, new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    groupIds.incRef();
                    output1.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    groupIds.incRef();
                    output1.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    groupIds.incRef();
                    output1.add(new Output(positionOffset, null, groupIds));
                }

                @Override
                public void close() {
                    fail("hashes should not close AddInput");
                }
            });
            hash2.add(page, new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    groupIds.incRef();
                    output2.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    groupIds.incRef();
                    output2.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    groupIds.incRef();
                    output2.add(new Output(positionOffset, null, groupIds));
                }

                @Override
                public void close() {
                    fail("hashes should not close AddInput");
                }
            });
            assertThat(output1.size(), equalTo(output2.size()));
            for (int i = 0; i < output1.size(); i++) {
                Output o1 = output1.get(i);
                Output o2 = output2.get(i);
                assertThat(o1.offset, equalTo(o2.offset));
                if (o1.vector != null) {
                    assertNull(o1.block);
                    assertThat(o1.vector, equalTo(o2.vector != null ? o2.vector : o2.block.asVector()));
                } else {
                    assertNull(o2.vector);
                    assertThat(o1.block, equalTo(o2.block));
                }
            }
        } finally {
            Releasables.close(output1);
            Releasables.close(output2);
            page.releaseBlocks();
        }
    }

    public void test3BytesRefs() {
        final Page page;
        final int positions = randomIntBetween(1, 1000);
        final boolean generateVector = randomBoolean();
        try (
            BytesRefBlock.Builder builder1 = blockFactory.newBytesRefBlockBuilder(positions);
            BytesRefBlock.Builder builder2 = blockFactory.newBytesRefBlockBuilder(positions);
            BytesRefBlock.Builder builder3 = blockFactory.newBytesRefBlockBuilder(positions)
        ) {
            List<BytesRefBlock.Builder> builders = List.of(builder1, builder2, builder3);
            for (int p = 0; p < positions; p++) {
                for (BytesRefBlock.Builder builder : builders) {
                    int valueCount = generateVector ? 1 : between(0, 3);
                    switch (valueCount) {
                        case 0 -> builder.appendNull();
                        case 1 -> builder.appendBytesRef(new BytesRef(Integer.toString(between(1, 100))));
                        default -> {
                            builder.beginPositionEntry();
                            for (int v = 0; v < valueCount; v++) {
                                builder.appendBytesRef(new BytesRef(Integer.toString(between(1, 100))));
                            }
                            builder.endPositionEntry();
                        }
                    }
                }
            }
            page = new Page(builder1.build(), builder2.build(), builder3.build());
        }
        final int emitBatchSize = between(positions, 10 * 1024);
        var groupSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.BYTES_REF),
            new BlockHash.GroupSpec(1, ElementType.BYTES_REF),
            new BlockHash.GroupSpec(2, ElementType.BYTES_REF)
        );
        record Output(int offset, IntBlock block, IntVector vector) implements Releasable {
            @Override
            public void close() {
                Releasables.close(block, vector);
            }
        }
        List<Output> output1 = new ArrayList<>();
        List<Output> output2 = new ArrayList<>();
        try (
            BlockHash hash1 = new BytesRef3BlockHash(blockFactory, 0, 1, 2, emitBatchSize);
            BlockHash hash2 = new PackedValuesBlockHash(groupSpecs, blockFactory, emitBatchSize)
        ) {
            hash1.add(page, new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    groupIds.incRef();
                    output1.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    groupIds.incRef();
                    output1.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    groupIds.incRef();
                    output1.add(new Output(positionOffset, null, groupIds));
                }

                @Override
                public void close() {
                    fail("hashes should not close AddInput");
                }
            });
            hash2.add(page, new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    groupIds.incRef();
                    output2.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    groupIds.incRef();
                    output2.add(new Output(positionOffset, groupIds, null));
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    groupIds.incRef();
                    output2.add(new Output(positionOffset, null, groupIds));
                }

                @Override
                public void close() {
                    fail("hashes should not close AddInput");
                }
            });
            assertThat(output1.size(), equalTo(output2.size()));
            for (int i = 0; i < output1.size(); i++) {
                Output o1 = output1.get(i);
                Output o2 = output2.get(i);
                assertThat(o1.offset, equalTo(o2.offset));
                if (o1.vector != null) {
                    assertNull(o1.block);
                    assertThat(o1.vector, equalTo(o2.vector != null ? o2.vector : o2.block.asVector()));
                } else {
                    assertNull(o2.vector);
                    assertThat(o1.block, equalTo(o2.block));
                }
            }
        } finally {
            Releasables.close(output1);
            Releasables.close(output2);
            page.releaseBlocks();
        }
    }

    public void testTimeSeriesBlockHash() throws Exception {
        long endTime = randomLongBetween(10_000_000, 20_000_000);
        var hash1 = new TimeSeriesBlockHash(0, 1, false, randomBoolean(), blockFactory);
        var hash2 = BlockHash.build(
            List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF), new BlockHash.GroupSpec(1, ElementType.LONG)),
            blockFactory,
            32 * 1024,
            forcePackedHash
        );
        int numPages = between(1, 100);
        int globalTsid = -1;
        long timestamp = endTime;
        try (hash1; hash2) {
            for (int p = 0; p < numPages; p++) {
                int numRows = between(1, 1000);
                if (randomBoolean()) {
                    timestamp -= between(0, 100);
                }
                try (
                    BytesRefVector.Builder dictBuilder = blockFactory.newBytesRefVectorBuilder(numRows);
                    IntVector.Builder ordinalBuilder = blockFactory.newIntVectorBuilder(numRows);
                    LongVector.Builder timestampsBuilder = blockFactory.newLongVectorBuilder(numRows)
                ) {
                    int perPageOrd = -1;
                    for (int i = 0; i < numRows; i++) {
                        boolean newGroup = globalTsid == -1 || randomInt(100) < 10;
                        if (newGroup) {
                            globalTsid++;
                            timestamp = endTime;
                            if (randomBoolean()) {
                                timestamp -= between(0, 1000);
                            }
                        }
                        if (perPageOrd == -1 || newGroup) {
                            perPageOrd++;
                            dictBuilder.appendBytesRef(new BytesRef(String.format(Locale.ROOT, "id-%06d", globalTsid)));
                        }
                        ordinalBuilder.appendInt(perPageOrd);
                        if (randomInt(100) < 20) {
                            timestamp -= between(1, 10);
                        }
                        timestampsBuilder.appendLong(timestamp);
                    }
                    try (
                        var tsidBlock = new OrdinalBytesRefVector(ordinalBuilder.build(), dictBuilder.build()).asBlock();
                        var timestampBlock = timestampsBuilder.build().asBlock()
                    ) {
                        Page page = new Page(tsidBlock, timestampBlock);
                        IntVector[] ords1 = new IntVector[1];
                        hash1.add(page, new GroupingAggregatorFunction.AddInput() {
                            @Override
                            public void add(int positionOffset, IntArrayBlock groupIds) {
                                throw new AssertionError("time-series block hash should emit a vector");
                            }

                            @Override
                            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                                throw new AssertionError("time-series block hash should emit a vector");
                            }

                            @Override
                            public void add(int positionOffset, IntVector groupIds) {
                                groupIds.incRef();
                                ords1[0] = groupIds;
                            }

                            @Override
                            public void close() {

                            }
                        });
                        IntVector[] ords2 = new IntVector[1];
                        hash2.add(page, new GroupingAggregatorFunction.AddInput() {
                            private void addBlock(int positionOffset, IntBlock groupIds) {
                                // TODO: check why PackedValuesBlockHash doesn't emit a vector?
                                IntVector vector = groupIds.asVector();
                                assertNotNull("should emit a vector", vector);
                                vector.incRef();
                                ords2[0] = vector;
                            }

                            @Override
                            public void add(int positionOffset, IntArrayBlock groupIds) {
                                addBlock(positionOffset, groupIds);
                            }

                            @Override
                            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                                addBlock(positionOffset, groupIds);
                            }

                            @Override
                            public void add(int positionOffset, IntVector groupIds) {
                                groupIds.incRef();
                                ords2[0] = groupIds;
                            }

                            @Override
                            public void close() {

                            }
                        });
                        try {
                            assertThat("input=" + page, ords1[0], equalTo(ords2[0]));
                        } finally {
                            Releasables.close(ords1[0], ords2[0]);
                        }
                    }
                }
            }
            Block[] keys1 = null;
            Block[] keys2 = null;
            try (IntVector nonEmpty1 = hash1.nonEmpty(); IntVector nonEmpty2 = hash2.nonEmpty()) {
                keys1 = hash1.getKeys(nonEmpty1);
                keys2 = hash2.getKeys(nonEmpty2);
                assertThat(keys1, equalTo(keys2));
            } finally {
                Releasables.close(keys1);
                Releasables.close(keys2);
            }
        }
    }

    public void testTimeSeriesBlockHashReverseOutput() throws Exception {
        long endTime = randomLongBetween(10_000_000, 20_000_000);
        var hash1 = new TimeSeriesBlockHash(0, 1, false, randomBoolean(), blockFactory);
        var hash2 = new TimeSeriesBlockHash(0, 1, true, randomBoolean(), blockFactory);
        int numPages = between(1, 100);
        int globalTsid = -1;
        long timestamp = endTime;
        try (hash1; hash2) {
            for (int p = 0; p < numPages; p++) {
                int numRows = between(1, 1000);
                if (randomBoolean()) {
                    timestamp -= between(0, 100);
                }
                try (
                    BytesRefVector.Builder dictBuilder = blockFactory.newBytesRefVectorBuilder(numRows);
                    IntVector.Builder ordinalBuilder = blockFactory.newIntVectorBuilder(numRows);
                    LongVector.Builder timestampsBuilder = blockFactory.newLongVectorBuilder(numRows)
                ) {
                    int perPageOrd = -1;
                    for (int i = 0; i < numRows; i++) {
                        boolean newGroup = globalTsid == -1 || randomInt(100) < 10;
                        if (newGroup) {
                            globalTsid++;
                            timestamp = endTime;
                            if (randomBoolean()) {
                                timestamp -= between(0, 1000);
                            }
                        }
                        if (perPageOrd == -1 || newGroup) {
                            perPageOrd++;
                            dictBuilder.appendBytesRef(new BytesRef(String.format(Locale.ROOT, "id-%06d", globalTsid)));
                        }
                        ordinalBuilder.appendInt(perPageOrd);
                        if (randomInt(100) < 20) {
                            timestamp -= between(1, 10);
                        }
                        timestampsBuilder.appendLong(timestamp);
                    }
                    try (
                        var tsidBlock = new OrdinalBytesRefVector(ordinalBuilder.build(), dictBuilder.build()).asBlock();
                        var timestampBlock = timestampsBuilder.build().asBlock()
                    ) {
                        Page page = new Page(tsidBlock, timestampBlock);
                        IntVector[] ords1 = new IntVector[1];
                        hash1.add(page, new GroupingAggregatorFunction.AddInput() {
                            @Override
                            public void add(int positionOffset, IntArrayBlock groupIds) {
                                throw new AssertionError("time-series block hash should emit a vector");
                            }

                            @Override
                            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                                throw new AssertionError("time-series block hash should emit a vector");
                            }

                            @Override
                            public void add(int positionOffset, IntVector groupIds) {
                                groupIds.incRef();
                                ords1[0] = groupIds;
                            }

                            @Override
                            public void close() {

                            }
                        });
                        IntVector[] ords2 = new IntVector[1];
                        hash2.add(page, new GroupingAggregatorFunction.AddInput() {
                            @Override
                            public void add(int positionOffset, IntArrayBlock groupIds) {
                                throw new AssertionError("time-series block hash should emit a vector");
                            }

                            @Override
                            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                                throw new AssertionError("time-series block hash should emit a vector");
                            }

                            @Override
                            public void add(int positionOffset, IntVector groupIds) {
                                groupIds.incRef();
                                ords2[0] = groupIds;
                            }

                            @Override
                            public void close() {

                            }
                        });
                        try {
                            assertThat("input=" + page, ords1[0], equalTo(ords2[0]));
                        } finally {
                            Releasables.close(ords1[0], ords2[0]);
                        }
                    }
                }
            }
            Block[] keys1 = null;
            Block[] keys2 = null;
            try (IntVector nonEmpty1 = hash1.nonEmpty(); IntVector nonEmpty2 = hash2.nonEmpty()) {
                keys1 = hash1.getKeys(nonEmpty1);
                keys2 = hash2.getKeys(nonEmpty2);
                // reverseOutput should swap the two key blocks
                assertThat(keys1.length, equalTo(2));
                assertThat(keys2.length, equalTo(2));
                assertThat(keys1[0], equalTo(keys2[1]));
                assertThat(keys1[1], equalTo(keys2[0]));
            } finally {
                Releasables.close(keys1);
                Releasables.close(keys2);
            }
        }
    }

    /**
     * The page-local tsid dictionary built for a chunked page must contain each referenced tsid exactly once, even when
     * the tsids referenced by the page are not contiguous by group id (which happens, for example, for groups added by
     * window expansion). This verifies the ordinals are remapped through a lookup rather than relying on the previous
     * ordinal of the iteration.
     */
    public void testTimeSeriesBlockHashChunkedPageDeduplicatesUnsortedTsids() {
        BytesRef tsidA = new BytesRef("id-a");
        BytesRef tsidB = new BytesRef("id-b");
        int pairs = 10;
        try (var hash = new TimeSeriesBlockHash(0, 1, false, false, blockFactory)) {
            // Interleave two tsids across single-row pages so the tsid ordinals alternate by group id (A, B, A, B, ...).
            for (int t = 0; t < pairs; t++) {
                addSingleTsidRow(hash, tsidA, t);
                addSingleTsidRow(hash, tsidB, t);
            }
            int totalGroups = 2 * pairs;
            int pageSize = totalGroups - 1; // a strict subset, so we take the chunked page-local dictionary path
            Block[] keys = null;
            try (IntVector selected = blockFactory.newIntRangeVector(0, pageSize)) {
                keys = hash.getKeys(selected);
                BytesRefBlock tsids = (BytesRefBlock) keys[0];
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < pageSize; p++) {
                    assertThat(tsids.getBytesRef(p, scratch), equalTo(p % 2 == 0 ? tsidA : tsidB));
                }
                OrdinalBytesRefBlock ordinals = tsids.asOrdinals();
                assertNotNull("a dense page should be ordinal-encoded", ordinals);
                assertThat(
                    "page-local dictionary must hold each referenced tsid once",
                    ordinals.getDictionaryVector().getPositionCount(),
                    equalTo(2)
                );
            } finally {
                Releasables.close(keys);
            }
        }
    }

    /**
     * Final mode uses {@code reverseOutput == true}: the output key order is swapped to (timestamp, tsid). A chunked
     * page (a strict subset of groups) must build a correct page-local tsid dictionary and then apply the reverse swap,
     * so the tsid ends up as the second key block, is ordinal-encoded, and its page-local dictionary holds each
     * referenced tsid exactly once.
     */
    public void testTimeSeriesBlockHashReverseOutputChunkedPageDeduplicatesTsids() {
        BytesRef tsidA = new BytesRef("id-a");
        BytesRef tsidB = new BytesRef("id-b");
        int pairs = 10;
        try (var hash = new TimeSeriesBlockHash(0, 1, true, false, blockFactory)) {
            // Interleave two tsids across single-row pages so the tsid ordinals alternate by group id (A, B, A, B, ...).
            for (int t = 0; t < pairs; t++) {
                addSingleTsidRow(hash, tsidA, t);
                addSingleTsidRow(hash, tsidB, t);
            }
            int totalGroups = 2 * pairs;
            int pageSize = totalGroups - 1; // a strict subset, so we take the chunked page-local dictionary path
            Block[] keys = null;
            try (IntVector selected = blockFactory.newIntRangeVector(0, pageSize)) {
                keys = hash.getKeys(selected);
                // reverseOutput swaps the key order to (timestamp, tsid): the tsid is now the second key block.
                assertThat(keys.length, equalTo(2));
                BytesRefBlock tsids = (BytesRefBlock) keys[1];
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < pageSize; p++) {
                    assertThat(tsids.getBytesRef(p, scratch), equalTo(p % 2 == 0 ? tsidA : tsidB));
                }
                OrdinalBytesRefBlock ordinals = tsids.asOrdinals();
                assertNotNull("a dense page should be ordinal-encoded", ordinals);
                assertThat(
                    "page-local dictionary must hold each referenced tsid once",
                    ordinals.getDictionaryVector().getPositionCount(),
                    equalTo(2)
                );
            } finally {
                Releasables.close(keys);
            }
        }
    }

    /**
     * Regression for #164417: emitted full-dictionary keys must not share the hash's mutable
     * {@code BytesRefArray}, since clearing the hash after a regular partial flush truncates it
     * before downstream operators have necessarily consumed those keys.
     */
    public void testTimeSeriesBlockHashKeysSurviveHashClear() {
        BytesRef tsidA = new BytesRef("id-a");
        BytesRef tsidB = new BytesRef("id-b");
        TimeSeriesBlockHash hash = new TimeSeriesBlockHash(0, 1, false, false, blockFactory);
        Block[] keys = null;
        try {
            addSingleTsidRow(hash, tsidA, 1L);
            addSingleTsidRow(hash, tsidB, 2L);
            addSingleTsidRow(hash, tsidA, 3L);
            try (IntVector selected = blockFactory.newIntRangeVector(0, 3)) {
                keys = hash.getKeys(selected);
            }
            BytesRefBlock tsids = (BytesRefBlock) keys[0];
            BytesRef scratch = new BytesRef();
            assertThat(tsids.getBytesRef(0, scratch), equalTo(tsidA));
            assertThat(tsids.getBytesRef(1, scratch), equalTo(tsidB));
            assertThat(tsids.getBytesRef(2, scratch), equalTo(tsidA));

            hash.clear();

            assertThat(tsids.getBytesRef(0, scratch), equalTo(tsidA));
            assertThat(tsids.getBytesRef(1, scratch), equalTo(tsidB));
            assertThat(tsids.getBytesRef(2, scratch), equalTo(tsidA));

            BytesRef tsidC = new BytesRef("id-c");
            addSingleTsidRow(hash, tsidC, 4L);
            try (IntVector selected = blockFactory.newIntRangeVector(0, 1)) {
                Block[] nextKeys = hash.getKeys(selected);
                try {
                    assertThat(((BytesRefBlock) nextKeys[0]).getBytesRef(0, scratch), equalTo(tsidC));
                } finally {
                    Releasables.close(nextKeys);
                }
            }
        } finally {
            Releasables.close(hash);
            Releasables.close(keys);
        }
    }

    private void addSingleTsidRow(TimeSeriesBlockHash hash, BytesRef tsid, long timestamp) {
        try (
            BytesRefVector.Builder tsidBuilder = blockFactory.newBytesRefVectorBuilder(1);
            LongVector.Builder timestampBuilder = blockFactory.newLongVectorBuilder(1)
        ) {
            tsidBuilder.appendBytesRef(tsid);
            timestampBuilder.appendLong(timestamp);
            try (var tsidBlock = tsidBuilder.build().asBlock(); var timestampBlock = timestampBuilder.build().asBlock()) {
                hash.add(new Page(tsidBlock, timestampBlock), new GroupingAggregatorFunction.AddInput() {
                    @Override
                    public void add(int positionOffset, IntArrayBlock groupIds) {}

                    @Override
                    public void add(int positionOffset, IntBigArrayBlock groupIds) {}

                    @Override
                    public void add(int positionOffset, IntVector groupIds) {}

                    @Override
                    public void close() {}
                });
            }
        }
    }

    /**
     * Hash some values into a single block of group ids. If the hash produces
     * more than one block of group ids this will fail.
     */
    private void hash(Consumer<OrdsAndKeys> callback, Block.Builder... values) {
        hash(callback, Block.Builder.buildAll(values));
    }

    /**
     * Hash some values into a single block of group ids. If the hash produces
     * more than one block of group ids this will fail.
     */
    private void hash(Consumer<OrdsAndKeys> callback, Block... values) {
        boolean[] called = new boolean[] { false };
        try (BlockHash hash = buildBlockHash(16 * 1024, values)) {
            hash(true, hash, ordsAndKeys -> {
                if (called[0]) {
                    throw new IllegalStateException("hash produced more than one block");
                }
                called[0] = true;
                callback.accept(ordsAndKeys);
                if (hash instanceof LongLongBlockHash == false && hash instanceof BytesRef3BlockHash == false) {
                    try (ReleasableIterator<IntBlock> lookup = hash.lookup(new Page(values), ByteSizeValue.ofKb(between(1, 100)))) {
                        assertThat(lookup.hasNext(), equalTo(true));
                        try (IntBlock ords = lookup.next()) {
                            assertThat(ords, equalTo(ordsAndKeys.ords()));
                        }
                    }
                }
            }, values);
        } finally {
            Releasables.close(values);
        }
    }

    private void hash(Consumer<OrdsAndKeys> callback, int emitBatchSize, Block.Builder... values) {
        Block[] blocks = Block.Builder.buildAll(values);
        try (BlockHash hash = buildBlockHash(emitBatchSize, blocks)) {
            hash(true, hash, callback, blocks);
        } finally {
            Releasables.closeExpectNoException(blocks);
        }
    }

    private BlockHash buildBlockHash(int emitBatchSize, Block... values) {
        List<BlockHash.GroupSpec> specs = new ArrayList<>(values.length);
        for (int c = 0; c < values.length; c++) {
            specs.add(new BlockHash.GroupSpec(c, values[c].elementType()));
        }
        return forcePackedHash
            ? new PackedValuesBlockHash(specs, blockFactory, emitBatchSize)
            : BlockHash.build(specs, blockFactory, emitBatchSize, true);
    }
}
