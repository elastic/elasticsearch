/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/**
 * {@link SharedDocColumns} loads a field once for the docs a window has in play and answers the later nodes of the window,
 * which ask for fewer docs, from what it loaded.
 */
public class SharedDocColumnsTests extends ComputeTestCase {
    private SourcePassFixture index;
    private BlockFactory factory;
    private Counting delegate;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        factory = blockFactory();
        delegate = new Counting(new SourcePassFixture.Columns(factory));
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testALaterNodeWithFewerDocsIsAnsweredWithoutLoadingAgain() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        int[] all = range(0, 200);
        int[] fewer = everyOther(all);
        try (SharedDocColumns columns = new SharedDocColumns(delegate)) {
            try (LongBlock first = (LongBlock) columns.load("quantity", leaf, all)) {
                assertValues(first, leaf, all);
            }
            try (LongBlock second = (LongBlock) columns.load("quantity", leaf, fewer)) {
                assertValues(second, leaf, fewer);
            }
        }
        assertThat(delegate.loads, equalTo(List.of("quantity:200")));
    }

    public void testTheSameDocsShareTheLoadedBlock() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(1);
        int[] docs = range(10, 90);
        try (SharedDocColumns columns = new SharedDocColumns(delegate)) {
            try (LongBlock first = (LongBlock) columns.load("quantity", leaf, docs); Block second = columns.load("quantity", leaf, docs)) {
                assertValues(first, leaf, docs);
                assertValues((LongBlock) second, leaf, docs);
            }
        }
        assertThat(delegate.loads, equalTo(List.of("quantity:80")));
    }

    public void testDocsThatAreNotASubsetAreLoadedAgain() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        int[] window = range(0, 100);
        int[] next = range(100, 200);
        int[] overlapping = range(50, 150);
        try (SharedDocColumns columns = new SharedDocColumns(delegate)) {
            for (int[] docs : List.of(window, next, overlapping)) {
                try (LongBlock block = (LongBlock) columns.load("quantity", leaf, docs)) {
                    assertValues(block, leaf, docs);
                }
            }
        }
        assertThat(delegate.loads, equalTo(List.of("quantity:100", "quantity:100", "quantity:100")));
    }

    public void testAnotherLeafIsLoadedAgain() throws IOException {
        int[] docs = range(0, 50);
        try (SharedDocColumns columns = new SharedDocColumns(delegate)) {
            for (LeafReaderContext leaf : index.reader.leaves()) {
                try (LongBlock block = (LongBlock) columns.load("quantity", leaf, docs)) {
                    assertValues(block, leaf, docs);
                }
            }
        }
        assertThat(delegate.loads.size(), equalTo(index.reader.leaves().size()));
    }

    public void testEachFieldIsCachedOnItsOwn() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        int[] all = range(0, 120);
        int[] fewer = everyOther(all);
        try (SharedDocColumns columns = new SharedDocColumns(delegate)) {
            columns.load("quantity", leaf, all).close();
            columns.load("price", leaf, all).close();
            columns.load("quantity", leaf, fewer).close();
            columns.load("price", leaf, fewer).close();
        }
        assertThat(delegate.loads, equalTo(List.of("quantity:120", "price:120")));
    }

    public void testATreeOfTwoNodesReadingTheSameFieldLoadsItOnce() throws IOException {
        SourcePassFixture.Columns recording = new SourcePassFixture.Columns(factory);
        try (
            SharedDocColumns columns = new SharedDocColumns(recording);
            PassStage tree = new AndStage(
                new ExpressionStage(new SourcePassFixture.ProductGreaterThan(factory, 1), List.of("price", "quantity"), columns),
                new ExpressionStage(
                    new SourcePassFixture.ProductGreaterThan(factory, SourcePassFixture.THRESHOLD),
                    List.of("price", "quantity"),
                    columns
                )
            )
        ) {
            LeafReaderContext leaf = index.reader.leaves().get(0);
            FixedBitSet inPlay = new FixedBitSet(300);
            inPlay.set(0, 300);
            tree.filter(new DocWindow(leaf, 0, 300), inPlay);

            List<Integer> expected = new ArrayList<>();
            for (int doc = 0; doc < 300; doc++) {
                if (index.expensive(doc) && index.price[doc] != null) {
                    expected.add(doc);
                }
            }
            List<Integer> passing = new ArrayList<>();
            for (int bit = inPlay.nextSetBit(0); bit != -1 && bit < 300; bit = bit + 1 < 300 ? inPlay.nextSetBit(bit + 1) : -1) {
                passing.add(bit);
            }
            assertThat(passing, equalTo(expected));
            assertThat(recording.loaded, hasSize(300));
        }
    }

    public void testDocsOfTheSameLengthThatDifferAreNotTakenForTheCachedOnes() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        int[] loaded = range(0, 100);
        int[] shifted = range(1, 101);
        try (SharedDocColumns columns = new SharedDocColumns(delegate)) {
            columns.load("quantity", leaf, loaded).close();
            for (int[] docs : List.of(everyOther(loaded), everyOther(loaded), shifted)) {
                try (LongBlock block = (LongBlock) columns.load("quantity", leaf, docs)) {
                    assertValues(block, leaf, docs);
                }
            }
        }
        assertThat(delegate.loads, equalTo(List.of("quantity:100", "quantity:100")));
    }

    public void testTwoFieldsLoadedForTheSameDocsAreEachAnsweredForTheSameSubset() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(1);
        int[] all = range(0, 150);
        int[] subset = everyOther(all);
        try (SharedDocColumns columns = new SharedDocColumns(delegate)) {
            columns.load("quantity", leaf, all).close();
            columns.load("price", leaf, all).close();
            try (
                LongBlock quantity = (LongBlock) columns.load("quantity", leaf, subset);
                LongBlock price = (LongBlock) columns.load("price", leaf, subset)
            ) {
                assertValues(quantity, leaf, subset);
                assertThat(price.getPositionCount(), equalTo(subset.length));
                for (int position = 0; position < subset.length; position++) {
                    Long expected = index.price[leaf.docBase + subset[position]];
                    assertThat(price.isNull(position), is(expected == null));
                }
            }
        }
        assertThat(delegate.loads, equalTo(List.of("quantity:150", "price:150")));
    }

    public void testClosingTwiceClosesTheDelegateOnce() throws IOException {
        AtomicInteger closes = new AtomicInteger();
        DocColumns closing = new DocColumns() {
            @Override
            public Block load(String field, LeafReaderContext leaf, int[] docs) throws IOException {
                return delegate.load(field, leaf, docs);
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        SharedDocColumns columns = new SharedDocColumns(closing);
        columns.load("quantity", index.reader.leaves().get(0), range(0, 10)).close();
        columns.close();
        columns.close();

        assertThat(closes.get(), equalTo(1));
    }

    public void testATrippedBreakerLeavesNothingCharged() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        int[] all = range(0, 300);
        int[] fewer = everyOther(all);
        int tripped = 0;
        for (long limit : new long[] { 1, 64, 512, 2048, 4096, 8192, 16384 }) {
            BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(limit));
            try (SharedDocColumns columns = new SharedDocColumns(new SourcePassFixture.Columns(limited))) {
                columns.load("quantity", leaf, all).close();
                columns.load("quantity", leaf, fewer).close();
            } catch (CircuitBreakingException e) {
                tripped++;
            }
            assertThat("breaker after limit [" + limit + "]", limited.breaker().getUsed(), equalTo(0L));
        }
        assertThat(tripped, greaterThan(0));
    }

    public void testACrankyBreakerNeverLeaks() {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        int[] all = range(0, 300);
        int[] fewer = everyOther(all);
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try (SharedDocColumns columns = new SharedDocColumns(new SourcePassFixture.Columns(cranky))) {
                    columns.load("quantity", leaf, all).close();
                    columns.load("quantity", leaf, fewer).close();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    private void assertValues(LongBlock block, LeafReaderContext leaf, int[] docs) {
        assertThat(block.getPositionCount(), equalTo(docs.length));
        for (int position = 0; position < docs.length; position++) {
            assertFalse(block.isNull(position));
            assertThat(block.getLong(block.getFirstValueIndex(position)), equalTo(index.quantity[leaf.docBase + docs[position]]));
        }
    }

    private static int[] range(int from, int to) {
        int[] docs = new int[to - from];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = from + i;
        }
        return docs;
    }

    private static int[] everyOther(int[] docs) {
        int[] kept = new int[(docs.length + 1) / 2];
        for (int i = 0; i < kept.length; i++) {
            kept[i] = docs[i * 2];
        }
        return kept;
    }

    private static final class Counting implements DocColumns {
        private final DocColumns delegate;
        final List<String> loads = new ArrayList<>();

        private Counting(DocColumns delegate) {
            this.delegate = delegate;
        }

        @Override
        public Block load(String field, LeafReaderContext leaf, int[] docs) throws IOException {
            loads.add(field + ":" + docs.length);
            return delegate.load(field, leaf, docs);
        }
    }
}
