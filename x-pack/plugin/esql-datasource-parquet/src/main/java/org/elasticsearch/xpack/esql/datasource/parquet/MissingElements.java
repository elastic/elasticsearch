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
 * Which entries of a list have no element: those of a null list, an empty list and a null element. Every leaf of the element
 * says the same, so a {@link ChildPageReader} fills this from the definition levels of only one, page by page.
 * <p>
 * This is for a list whose elements cannot be null; {@link WithNullElements} also tells the null elements from the others.
 */
class MissingElements implements ChildPageReader.DefinitionLevels, Releasable {

    private final int elementDefLevel;
    private final ChildPageReader.Levels noElement;
    private final EntryBits missing;

    private MissingElements(int elementDefLevel, CircuitBreaker breaker) {
        this.elementDefLevel = elementDefLevel;
        this.noElement = new ChildPageReader.Levels("definition", breaker);
        this.missing = new EntryBits(breaker);
    }

    static MissingElements of(ExpansionPlan plan, CircuitBreaker breaker) {
        return plan.elementOptional()
            ? new WithNullElements(plan.elementDefLevel(), breaker)
            : new MissingElements(plan.elementDefLevel(), breaker);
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

    /** Whether any of the first {@code count} is a null element. */
    boolean hasNullElement(int count) {
        return false;
    }

    boolean isNullElement(int entry) {
        return false;
    }

    void drop(int count) {
        missing.drop(count);
    }

    @Override
    public void close() {
        Releasables.close(missing, noElement);
    }

    private static final class WithNullElements extends MissingElements {

        private final ChildPageReader.Levels noListEntry;
        private final EntryBits nullElements;

        private WithNullElements(int elementDefLevel, CircuitBreaker breaker) {
            super(elementDefLevel, breaker);
            this.noListEntry = new ChildPageReader.Levels("definition", breaker);
            this.nullElements = new EntryBits(breaker);
        }

        @Override
        public void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {
            super.startPage(definitionLevels, maxDefLevel, lengthPrefixed);
            // A null element is one level below an element.
            noListEntry.init(definitionLevels, maxDefLevel, super.elementDefLevel - 1, lengthPrefixed);
        }

        @Override
        public void readChunk(int levels) {
            super.readChunk(levels);
            noListEntry.read(levels);
        }

        @Override
        public void append(int word, long entries) {
            super.append(word, entries);
            nullElements.appendSelected(super.noElement.word(word) & ~noListEntry.word(word), entries);
        }

        @Override
        boolean hasNullElement(int count) {
            return nullElements.nextSet(0, count) < count;
        }

        @Override
        boolean isNullElement(int entry) {
            return nullElements.get(entry);
        }

        @Override
        void drop(int count) {
            super.drop(count);
            nullElements.drop(count);
        }

        @Override
        public void close() {
            Releasables.close(super::close, nullElements, noListEntry);
        }
    }
}
