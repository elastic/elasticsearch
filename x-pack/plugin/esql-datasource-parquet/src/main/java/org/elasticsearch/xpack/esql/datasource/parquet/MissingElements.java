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
 * <p>
 * A leaf in a struct of the element that another leaf read is in too keeps the same for the levels of those structs, so that
 * the two can be compared there as well. A leaf that shares no such struct keeps nothing more.
 */
final class MissingElements implements Releasable {

    private final ChildPageReader.Levels levels;
    /** For the definition level {@code i + 1}, the entries below it. */
    private final EntryBits[] below;
    private final int listLevel;
    /** For the definition level {@code below.length + i + 1}, of a struct in the element, the entries below it. */
    private final EntryBits[] belowStructs;
    /** Which of the levels' thresholds is that of a list inside the element, or -1 when the leaf is in none. */
    private final int innerList;

    private MissingElements(int elementDefLevel, int listLevel, int structDefLevel, int innerListDefLevel, CircuitBreaker breaker) {
        assert structDefLevel >= elementDefLevel : structDefLevel + " is above the element at " + elementDefLevel;
        assert innerListDefLevel == 0 || innerListDefLevel > structDefLevel : innerListDefLevel + " is not inside " + structDefLevel;
        IntStream thresholds = IntStream.rangeClosed(1, structDefLevel);
        this.innerList = innerListDefLevel == 0 ? -1 : structDefLevel;
        this.levels = new ChildPageReader.Levels(
            "definition",
            (innerListDefLevel == 0 ? thresholds : IntStream.concat(thresholds, IntStream.of(innerListDefLevel))).toArray(),
            breaker
        );
        this.below = new EntryBits[elementDefLevel];
        for (int i = 0; i < below.length; i++) {
            below[i] = new EntryBits(breaker);
        }
        this.listLevel = listLevel;
        this.belowStructs = new EntryBits[structDefLevel - elementDefLevel];
        for (int i = 0; i < belowStructs.length; i++) {
            belowStructs[i] = new EntryBits(breaker);
        }
    }

    /** For the leaf that is read for its levels only, which may be inside a list of the element. */
    static MissingElements of(ExpansionPlan plan, CircuitBreaker breaker) {
        return of(plan.innermost(), plan.elementDefLevel(), plan.innerListDefLevel(), breaker);
    }

    /**
     * @param list           the list the leaf is a child of
     * @param structDefLevel the definition level of the innermost struct of the element that the leaf shares with another
     *                       leaf read, or the element's when it shares none
     */
    static MissingElements of(ExpansionPlan.Step list, int structDefLevel, CircuitBreaker breaker) {
        return of(list, structDefLevel, 0, breaker);
    }

    private static MissingElements of(ExpansionPlan.Step list, int structDefLevel, int innerListDefLevel, CircuitBreaker breaker) {
        // A null element is one level below an element; without null elements an entry without one has no list.
        int listLevel = list.elementOptional() ? list.elementDefLevel() - 1 : list.elementDefLevel();
        return new MissingElements(list.elementDefLevel(), listLevel, structDefLevel, innerListDefLevel, breaker);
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
        for (int i = 0; i < belowStructs.length; i++) {
            belowStructs[i].appendSelected(levels.word(below.length + i, word), entries);
        }
    }

    /** Whether the levels are read for a list inside the element, which a leaf in one needs. */
    boolean knowsInnerList() {
        return innerList >= 0;
    }

    /**
     * Of the {@code word}th 64 levels of the chunk, those where the list inside the element has no entry: where it or
     * something above it is null, or it is empty. None when the leaf is in no such list.
     */
    long withoutInnerEntry(int word) {
        return innerList < 0 ? 0 : levels.word(innerList, word);
    }

    /** Which entries are of a null or empty list. */
    EntryBits withoutList() {
        return below[listLevel - 1];
    }

    /** Whether {@code entry} has no element. */
    boolean isMissing(int entry) {
        return below[below.length - 1].get(entry);
    }

    /** The first of {@code count} entries that {@code other} does not say the same of, at any level, or {@code count}. */
    int firstDifference(MissingElements other, int count) {
        int first = count;
        for (int i = 0; i < below.length; i++) {
            first = Math.min(first, below[i].firstDifference(other.below[i], count));
        }
        return first;
    }

    /**
     * The first of {@code count} entries that {@code other} does not say the same of at a struct both leaves are in, or
     * {@code count}.
     *
     * @param structDefLevel the definition level of the innermost struct both are in
     */
    int firstDifferenceInStructs(MissingElements other, int structDefLevel, int count) {
        int first = count;
        for (int i = 0; i < structDefLevel - below.length; i++) {
            first = Math.min(first, belowStructs[i].firstDifference(other.belowStructs[i], count));
        }
        return first;
    }

    void drop(int count) {
        for (EntryBits bits : below) {
            bits.drop(count);
        }
        for (EntryBits bits : belowStructs) {
            bits.drop(count);
        }
    }

    @Override
    public void close() {
        Releasables.close(Releasables.wrap(below), Releasables.wrap(belowStructs), levels);
    }
}
