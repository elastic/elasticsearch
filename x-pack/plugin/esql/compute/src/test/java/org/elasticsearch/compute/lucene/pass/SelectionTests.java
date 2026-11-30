/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.compute.pass.Selection;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * A {@link Selection} is the docs a window still has in play. Its docs and its bits always describe the same docs, and a stage that
 * narrows it by position leaves the positions it kept, so what was loaded for the docs before can be remapped without merging.
 */
public class SelectionTests extends ESTestCase {
    public void testEveryShapeOfBitSetListsItsSetBitsAsDocIds() {
        for (int attempt = 0; attempt < 200; attempt++) {
            int length = randomFrom(1, 63, 64, 65, 127, 128, 129, between(1, 5000));
            int from = randomFrom(0, 1, 63, between(0, 1_000_000));
            double density = randomFrom(0.0, 0.01, 0.5, 0.99, 1.0);
            FixedBitSet bits = new FixedBitSet(length);
            List<Integer> expected = new ArrayList<>();
            for (int bit = 0; bit < length; bit++) {
                if (random().nextDouble() < density) {
                    bits.set(bit);
                    expected.add(from + bit);
                }
            }
            Selection selection = new Selection(length);
            selection.reset(new DocWindow(null, from, from + length), null);

            selection.replaceBits(bits);

            assertThat(toList(selection.docs()), equalTo(expected));
            assertThat(selection.count(), equalTo(expected.size()));
        }
    }

    public void testAWindowStartsWithEveryLiveDocInPlay() {
        int from = randomIntBetween(0, 1000);
        int length = between(1, 300);
        Bits live = randomLive(length);
        Selection selection = new Selection(length + between(0, 70));

        selection.reset(new DocWindow(null, from, from + length), live);

        List<Integer> expected = new ArrayList<>();
        for (int i = 0; i < length; i++) {
            if (live == null || live.get(from + i)) {
                expected.add(from + i);
            }
        }
        assertThat(toList(selection.docs()), equalTo(expected));
        assertThat(selection.count(), equalTo(expected.size()));
        assertThat(selection.bits().cardinality(), equalTo(expected.size()));
        assertThat(selection.from(), equalTo(from));
    }

    public void testLiveDocsAreAppliedWithOneMaskAndNotOneDocAtATime() {
        int from = randomIntBetween(0, 1000);
        int length = between(1, 300);
        FixedBitSet liveBits = new FixedBitSet(from + length);
        for (int doc = 0; doc < from + length; doc++) {
            if (randomInt(9) != 0) {
                liveBits.set(doc);
            }
        }
        CountingLive live = new CountingLive(liveBits);
        Selection selection = new Selection(length + between(0, 70));

        selection.reset(new DocWindow(null, from, from + length), live);

        List<Integer> expected = new ArrayList<>();
        for (int i = 0; i < length; i++) {
            if (liveBits.get(from + i)) {
                expected.add(from + i);
            }
        }
        assertThat(toList(selection.docs()), equalTo(expected));
        assertThat(live.gets, equalTo(0));
        assertThat(live.masks, equalTo(1));
    }

    public void testNarrowingByPositionKeepsDocsBitsAndLineageInStep() {
        Selection selection = filled(between(2, 400));
        int[] before = selection.docs();
        int[] kept = every(before.length, between(2, 5));

        selection.narrowTo(kept);

        int[] after = selection.docs();
        assertThat(after.length, equalTo(kept.length));
        for (int i = 0; i < kept.length; i++) {
            assertThat(after[i], equalTo(before[kept[i]]));
        }
        assertThat(selection.count(), equalTo(kept.length));
        assertThat(selection.bits().cardinality(), equalTo(kept.length));
        for (int doc : after) {
            assertThat(selection.bits().get(doc - selection.from()), is(true));
        }
        assertThat(selection.positionsFrom(before), equalTo(kept));
    }

    public void testSeveralNarrowingsComposeTheirPositions() {
        Selection selection = filled(between(30, 400));
        int[] first = selection.docs();
        selection.narrowTo(every(first.length, 2));
        int[] second = selection.docs();
        selection.narrowTo(every(second.length, between(2, 3)));
        int[] third = selection.docs();

        int[] fromFirst = selection.positionsFrom(first);
        int[] fromSecond = selection.positionsFrom(second);

        assertThat(fromFirst.length, equalTo(third.length));
        for (int i = 0; i < third.length; i++) {
            assertThat(first[fromFirst[i]], equalTo(third[i]));
            assertThat(second[fromSecond[i]], equalTo(third[i]));
        }
    }

    public void testTheDocsNowAreTheirOwnPositions() {
        Selection selection = filled(between(1, 100));
        int[] docs = selection.docs();

        assertThat(selection.positionsFrom(docs), equalTo(every(docs.length, 1)));
    }

    public void testDocsThatNeverWereInPlayHaveNoPositions() {
        Selection selection = filled(between(2, 100));
        selection.narrowTo(every(selection.docs().length, 2));

        assertThat(selection.positionsFrom(new int[] { 1, 2, 3 }), nullValue());
    }

    public void testBitsReflectEveryNarrowingByPositionWhenTheyAreAskedFor() {
        Selection selection = filled(between(30, 600));
        for (int step = 0; step < 3 && selection.count() > 2; step++) {
            selection.narrowTo(every(selection.count(), between(2, 3)));
        }

        FixedBitSet bits = selection.bits();

        assertThat(bits.cardinality(), equalTo(selection.count()));
        List<Integer> fromBits = new ArrayList<>();
        for (int bit = bits.nextSetBit(0); bit != -1 && bit < bits.length(); bit = bit + 1 < bits.length()
            ? bits.nextSetBit(bit + 1)
            : -1) {
            fromBits.add(selection.from() + bit);
        }
        assertThat(fromBits, equalTo(toList(selection.docs())));
    }

    public void testNarrowingAgainAfterTheBitsWereReadKeepsThemInStep() {
        Selection selection = filled(between(30, 600));
        selection.narrowTo(every(selection.count(), 2));
        selection.bits();
        selection.narrowTo(every(selection.count(), 2));

        assertThat(selection.bits().cardinality(), equalTo(selection.count()));
        for (int doc : selection.docs()) {
            assertThat(selection.bits().get(doc - selection.from()), is(true));
        }
    }

    public void testNarrowingByEveryPositionChangesNothing() {
        Selection selection = filled(between(1, 200));
        int[] before = selection.docs();

        selection.narrowTo(every(before.length, 1));

        assertThat(selection.docs(), sameInstance(before));
    }

    public void testNarrowingToNothingEmptiesTheSelection() {
        Selection selection = filled(between(1, 200));

        selection.narrowTo(new int[0]);

        assertThat(selection.isEmpty(), is(true));
        assertThat(selection.docs().length, equalTo(0));
        assertThat(selection.bits().cardinality(), equalTo(0));
    }

    public void testAndWithABitSetDropsTheDocsItDoesNotHaveAndForgetsTheLineage() {
        Selection selection = filled(between(2, 300));
        int[] earlier = selection.docs();
        selection.narrowTo(every(selection.docs().length, 2));
        FixedBitSet other = new FixedBitSet(selection.bits().length());
        for (int doc : selection.docs()) {
            if (doc % 3 == 0) {
                other.set(doc - selection.from());
            }
        }

        selection.and(other);

        List<Integer> expected = new ArrayList<>();
        for (int bit = other.nextSetBit(0); bit != -1 && bit < other.length(); bit = bit + 1 < other.length()
            ? other.nextSetBit(bit + 1)
            : -1) {
            expected.add(selection.from() + bit);
        }
        assertThat(toList(selection.docs()), equalTo(expected));
        assertThat(selection.positionsFrom(earlier), nullValue());
    }

    public void testReplacingTheBitsListsTheNewDocs() {
        Selection selection = filled(between(2, 300));
        int[] earlier = selection.docs();
        FixedBitSet replacement = new FixedBitSet(selection.bits().length());
        replacement.set(0);
        replacement.set(selection.bits().length() - 1);

        selection.replaceBits(replacement);

        assertThat(toList(selection.docs()), equalTo(List.of(selection.from(), selection.from() + selection.bits().length() - 1)));
        assertThat(selection.positionsFrom(earlier), nullValue());
    }

    private Selection filled(int length) {
        int from = randomIntBetween(0, 1000);
        Selection selection = new Selection(length);
        selection.reset(new DocWindow(null, from, from + length), null);
        return selection;
    }

    private static Bits randomLive(int length) {
        if (randomBoolean()) {
            return null;
        }
        boolean[] live = new boolean[length];
        for (int i = 0; i < length; i++) {
            live[i] = randomInt(9) != 0;
        }
        return new Bits() {
            @Override
            public boolean get(int index) {
                return live[index % length];
            }

            @Override
            public int length() {
                return length;
            }
        };
    }

    private static int[] every(int length, int step) {
        int[] kept = new int[(length + step - 1) / step];
        for (int i = 0; i < kept.length; i++) {
            kept[i] = i * step;
        }
        return kept;
    }

    private static List<Integer> toList(int[] docs) {
        List<Integer> list = new ArrayList<>(docs.length);
        for (int doc : docs) {
            list.add(doc);
        }
        return list;
    }

    /** Live docs that count how they are read: one doc at a time, or masked in bulk. */
    private static final class CountingLive implements Bits {
        private final FixedBitSet live;
        int gets;
        int masks;

        CountingLive(FixedBitSet live) {
            this.live = live;
        }

        @Override
        public boolean get(int index) {
            gets++;
            return live.get(index);
        }

        @Override
        public int length() {
            return live.length();
        }

        @Override
        public void applyMask(FixedBitSet bitSet, int offset) {
            masks++;
            for (int bit = bitSet.nextSetBit(0); bit != DocIdSetIterator.NO_MORE_DOCS; bit = bit + 1 >= bitSet.length()
                ? DocIdSetIterator.NO_MORE_DOCS
                : bitSet.nextSetBit(bit + 1)) {
                if (live.get(offset + bit) == false) {
                    bitSet.clear(bit);
                }
            }
        }
    }
}
