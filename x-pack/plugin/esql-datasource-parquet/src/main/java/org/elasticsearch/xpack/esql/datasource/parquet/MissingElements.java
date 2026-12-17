/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.nio.ByteBuffer;
import java.util.stream.IntStream;

/**
 * What one leaf below a list says, entry by entry, of the fields the leaves of the list share: the list and its element.
 * For each definition level up to the one from which an entry is an element, it keeps which entries are below it. So an
 * entry of a null list, of an empty list and of a null element are told apart, and two leaves can be compared: every leaf
 * says the same in a file that is not damaged. A {@link ChildPageReader} fills this from the leaf's definition levels, in
 * one pass over each page, and owns it.
 */
final class MissingElements implements Releasable {

    private final ChildPageReader.Levels levels;
    /** For the definition level {@code i + 1}, the entries below it. */
    private final EntryBits[] below;
    private final int listLevel;

    private MissingElements(int elementDefLevel, int listLevel, CircuitBreaker breaker) {
        this.levels = new ChildPageReader.Levels("definition", IntStream.rangeClosed(1, elementDefLevel).toArray(), breaker);
        this.below = new EntryBits[elementDefLevel];
        for (int i = 0; i < below.length; i++) {
            below[i] = new EntryBits(breaker);
        }
        this.listLevel = listLevel;
    }

    static MissingElements of(ExpansionPlan plan, CircuitBreaker breaker) {
        // A null element is one level below an element; without null elements an entry without one has no list.
        int listLevel = plan.innermost().elementOptional() ? plan.elementDefLevel() - 1 : plan.elementDefLevel();
        return new MissingElements(plan.elementDefLevel(), listLevel, breaker);
    }

    void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {
        levels.init(definitionLevels, maxDefLevel, lengthPrefixed);
    }

    void readChunk(int count) {
        levels.read(count);
    }

    /** Takes the {@code word}th 64 levels of the chunk, of which {@code entries} are entries of the list. */
    void append(int word, long entries) {
        for (int i = 0; i < below.length; i++) {
            below[i].appendSelected(levels.word(i, word), entries);
        }
    }

    /** Which entries are of a null or empty list. */
    EntryBits withoutList() {
        return below[listLevel - 1];
    }

    /** Whether {@code entry} has no element. */
    boolean isMissing(int entry) {
        return below[below.length - 1].get(entry);
    }

    /**
     * The first of {@code count} entries that {@code other} does not say the same of, at any level, or a number from
     * {@code count} on.
     */
    int firstDifference(MissingElements other, int count) {
        int first = count;
        for (int i = 0; i < below.length; i++) {
            first = Math.min(first, below[i].firstDifference(other.below[i], count));
        }
        return first;
    }

    void drop(int count) {
        for (EntryBits bits : below) {
            bits.drop(count);
        }
    }

    @Override
    public void close() {
        Releasables.close(Releasables.wrap(below), levels);
    }
}
