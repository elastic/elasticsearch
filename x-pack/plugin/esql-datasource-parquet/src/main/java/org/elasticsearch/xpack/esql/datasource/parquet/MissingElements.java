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

/**
 * Which entries of a list have no element: those of a null list, an empty list and a null element, as one leaf of the
 * element says it. A {@link ChildPageReader} fills this from the leaf's definition levels, page by page. Every leaf says the
 * same in a file that is not damaged.
 */
final class MissingElements implements ChildPageReader.DefinitionLevels, Releasable {

    private final int elementDefLevel;
    private final ChildPageReader.Levels noElement;
    private final EntryBits missing;

    private MissingElements(int elementDefLevel, CircuitBreaker breaker) {
        this.elementDefLevel = elementDefLevel;
        this.noElement = new ChildPageReader.Levels("definition", breaker);
        this.missing = new EntryBits(breaker);
    }

    static MissingElements of(ExpansionPlan plan, CircuitBreaker breaker) {
        return new MissingElements(plan.elementDefLevel(), breaker);
    }

    @Override
    public void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {
        noElement.init(definitionLevels, maxDefLevel, elementDefLevel, lengthPrefixed);
    }

    @Override
    public void readChunk(int levels) {
        noElement.read(levels);
    }

    @Override
    public void append(int word, long entries) {
        missing.appendSelected(noElement.word(word), entries);
    }

    boolean isMissing(int entry) {
        return missing.get(entry);
    }

    /** The first missing one in {@code [from, to)}, or {@code to}. */
    int nextMissing(int from, int to) {
        return missing.nextSet(from, to);
    }

    /** The first of {@code count} entries that {@code other} does not say the same of, or a number from {@code count} on. */
    int firstDifference(MissingElements other, int count) {
        return missing.firstDifference(other.missing, count);
    }

    void drop(int count) {
        missing.drop(count);
    }

    @Override
    public void close() {
        Releasables.close(missing, noElement);
    }
}
