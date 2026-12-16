/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.nio.ByteBuffer;

/**
 * Which entries of a list have no element: those of a null list, an empty list and a null element. Every leaf of the element
 * says the same, so a {@link ChildPageReader} fills this from the definition levels of only one, page by page.
 */
final class MissingElements implements Releasable {

    private final int elementDefLevel;
    private final EntryBits missing;
    /** The missing ones that are null elements; {@code null} when the file's schema rules them out. */
    @Nullable
    private final EntryBits nullElements;

    private final ChildPageReader.Levels noElement = new ChildPageReader.Levels();
    private final ChildPageReader.Levels noListEntry = new ChildPageReader.Levels();

    MissingElements(ExpansionPlan plan, CircuitBreaker breaker) {
        this.elementDefLevel = plan.elementDefLevel();
        this.missing = new EntryBits(breaker);
        this.nullElements = plan.elementOptional() ? new EntryBits(breaker) : null;
    }

    void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {
        noElement.init(definitionLevels, maxDefLevel, elementDefLevel, lengthPrefixed);
        if (nullElements != null) {
            noListEntry.init(definitionLevels, maxDefLevel, elementDefLevel - 1, lengthPrefixed);
        }
    }

    void readChunk(int levels) {
        noElement.read(levels);
        if (nullElements != null) {
            noListEntry.read(levels);
        }
    }

    /** Appends the {@code word}th 64 levels of the chunk, of which {@code entries} are entries of the list. */
    void append(int word, long entries) {
        missing.appendSelected(noElement.word(word), entries);
        if (nullElements != null) {
            nullElements.appendSelected(noElement.word(word) & ~noListEntry.word(word), entries);
        }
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
        return nullElements != null && nullElements.nextSet(0, count) < count;
    }

    boolean isNullElement(int entry) {
        return nullElements != null && nullElements.get(entry);
    }

    void drop(int count) {
        missing.drop(count);
        if (nullElements != null) {
            nullElements.drop(count);
        }
    }

    @Override
    public void close() {
        Releasables.close(missing, nullElements);
    }
}
