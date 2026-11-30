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
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.BatchColumns;
import org.elasticsearch.compute.pass.Selection;
import org.elasticsearch.compute.pass.Window;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;

/**
 * A {@link Batch} loads each column once for the docs in play and answers a later, smaller selection from what it loaded.
 */
public class BatchTests extends ComputeTestCase {
    private SourcePassFixture index;
    private BlockFactory factory;
    private Counting source;
    private LeafReaderContext leaf;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        factory = blockFactory();
        source = new Counting(new SourcePassFixture.Columns(factory));
        leaf = index.reader.leaves().get(0);
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testAColumnIsLoadedOnceForTheSelection() throws IOException {
        try (Batch batch = batch(source, 0, 200)) {
            try (LongBlock first = (LongBlock) batch.column("quantity"); LongBlock second = (LongBlock) batch.column("quantity")) {
                assertValues(first, batch);
                assertValues(second, batch);
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:200")));
    }

    public void testANarrowedSelectionIsAnsweredFromWhatWasLoaded() throws IOException {
        try (Batch batch = batch(source, 0, 200)) {
            batch.column("quantity").close();
            batch.selection().narrowTo(every(batch.selection().count(), 2));
            try (LongBlock narrowed = (LongBlock) batch.column("quantity")) {
                assertValues(narrowed, batch);
                assertThat(narrowed.getPositionCount(), equalTo(100));
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:200")));
    }

    public void testSeveralNarrowingsBetweenLoadsAreComposed() throws IOException {
        try (Batch batch = batch(source, 0, 300)) {
            batch.column("quantity").close();
            batch.selection().narrowTo(every(batch.selection().count(), 2));
            batch.selection().narrowTo(every(batch.selection().count(), 3));
            try (LongBlock narrowed = (LongBlock) batch.column("quantity")) {
                assertValues(narrowed, batch);
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:300")));
    }

    public void testAFieldAskedForAfterNarrowingIsLoadedOnlyForTheSurvivors() throws IOException {
        try (Batch batch = batch(source, 0, 200)) {
            batch.selection().narrowTo(every(batch.selection().count(), 4));
            try (LongBlock price = (LongBlock) batch.column("price")) {
                assertThat(price.getPositionCount(), equalTo(50));
            }
        }
        assertThat(source.loads, equalTo(List.of("price:50")));
    }

    public void testEachFieldIsAnsweredOnItsOwn() throws IOException {
        try (Batch batch = batch(source, 0, 200)) {
            batch.column("quantity").close();
            batch.column("price").close();
            batch.selection().narrowTo(every(batch.selection().count(), 2));
            try (LongBlock quantity = (LongBlock) batch.column("quantity"); LongBlock price = (LongBlock) batch.column("price")) {
                assertValues(quantity, batch);
                for (int position = 0; position < price.getPositionCount(); position++) {
                    int doc = batch.selection().docs()[position];
                    assertThat(price.isNull(position), is(index.price[leaf.docBase + doc] == null));
                }
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:200", "price:200")));
    }

    public void testASelectionNarrowedByABitSetIsStillAnsweredFromWhatWasLoaded() throws IOException {
        try (Batch batch = batch(source, 0, 200)) {
            batch.column("quantity").close();
            Selection selection = batch.selection();
            FixedBitSet odd = new FixedBitSet(selection.bits().length());
            for (int doc : selection.docs()) {
                if (doc % 2 == 1) {
                    odd.set(doc - selection.from());
                }
            }
            selection.and(odd);
            try (LongBlock narrowed = (LongBlock) batch.column("quantity")) {
                assertValues(narrowed, batch);
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:200")));
    }

    public void testANewWindowLoadsAgainAndReleasesTheLastOne() throws IOException {
        try (Batch batch = batch(source, 0, 100)) {
            batch.column("quantity").close();
            batch.reset(new DocWindow(leaf, 100, 200), null);
            try (LongBlock next = (LongBlock) batch.column("quantity")) {
                assertValues(next, batch);
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:100", "quantity:100")));
    }

    public void testReplacingTheBitsWithTheSameDocsStillFindsThemInWhatWasLoaded() throws IOException {
        try (Batch batch = batch(source, 0, 100)) {
            batch.column("quantity").close();
            FixedBitSet same = new FixedBitSet(batch.selection().bits().length());
            same.set(0, 100);
            batch.selection().replaceBits(same);
            try (LongBlock found = (LongBlock) batch.column("quantity")) {
                assertValues(found, batch);
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:100")));
    }

    public void testDocsThatAreNotAmongTheLoadedOnesAreLoadedAgain() throws IOException {
        try (Batch batch = batch(source, 0, 100)) {
            batch.column("quantity").close();
            FixedBitSet other = new FixedBitSet(batch.selection().bits().length());
            other.set(100, 150);
            batch.selection().replaceBits(other);
            try (LongBlock loadedAgain = (LongBlock) batch.column("quantity")) {
                assertValues(loadedAgain, batch);
            }
        }
        assertThat(source.loads, equalTo(List.of("quantity:100", "quantity:50")));
    }

    public void testClosingTwiceClosesTheSourceOnce() throws IOException {
        AtomicInteger closes = new AtomicInteger();
        BatchColumns closing = new BatchColumns() {
            @Override
            public Block load(String field, Window window, int[] docs) throws IOException {
                return source.load(field, window, docs);
            }

            @Override
            public void close() {
                closes.incrementAndGet();
            }
        };
        Batch batch = batch(closing, 0, 10);
        batch.column("quantity").close();
        batch.close();
        batch.close();

        assertThat(closes.get(), equalTo(1));
    }

    public void testATrippedBreakerLeavesNothingCharged() throws IOException {
        int tripped = 0;
        for (long limit : new long[] { 1, 64, 512, 2048, 4096, 8192, 16384 }) {
            BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(limit));
            try (Batch batch = batch(new SourcePassFixture.Columns(limited), 0, 300)) {
                batch.column("quantity").close();
                batch.selection().narrowTo(every(batch.selection().count(), 2));
                batch.column("quantity").close();
            } catch (CircuitBreakingException e) {
                tripped++;
            }
            assertThat("breaker after limit [" + limit + "]", limited.breaker().getUsed(), equalTo(0L));
        }
        assertThat(tripped, greaterThan(0));
    }

    public void testACrankyBreakerNeverLeaks() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try (Batch batch = batch(new SourcePassFixture.Columns(cranky), 0, 300)) {
                    batch.column("quantity").close();
                    batch.selection().narrowTo(every(batch.selection().count(), 2));
                    batch.column("quantity").close();
                    batch.column("price").close();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    private Batch batch(BatchColumns columns, int from, int to) {
        Batch batch = new Batch(512, columns);
        batch.reset(new DocWindow(leaf, from, to), null);
        return batch;
    }

    private void assertValues(LongBlock block, Batch batch) {
        int[] docs = batch.selection().docs();
        assertThat(block.getPositionCount(), equalTo(docs.length));
        for (int position = 0; position < docs.length; position++) {
            assertThat(block.getLong(block.getFirstValueIndex(position)), equalTo(index.quantity[leaf.docBase + docs[position]]));
        }
    }

    private static int[] every(int length, int step) {
        int[] kept = new int[(length + step - 1) / step];
        for (int i = 0; i < kept.length; i++) {
            kept[i] = i * step;
        }
        return kept;
    }

    private static final class Counting implements BatchColumns {
        private final BatchColumns delegate;
        final List<String> loads = new ArrayList<>();

        private Counting(BatchColumns delegate) {
            this.delegate = delegate;
        }

        @Override
        public Block load(String field, Window window, int[] docs) throws IOException {
            loads.add(field + ":" + docs.length);
            return delegate.load(field, window, docs);
        }
    }
}
