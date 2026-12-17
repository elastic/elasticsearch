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
    /** The entries of a null or empty list, when they are told apart from those of a null element. */
    private final ListsWithoutEntries lists;

    private MissingElements(int elementDefLevel, ListsWithoutEntries lists, CircuitBreaker breaker) {
        this.elementDefLevel = elementDefLevel;
        this.noElement = new ChildPageReader.Levels("definition", breaker);
        this.missing = new EntryBits(breaker);
        this.lists = lists;
    }

    /** For a leaf that is only compared with another. */
    static MissingElements of(ExpansionPlan plan, CircuitBreaker breaker) {
        return new MissingElements(plan.elementDefLevel(), ListsWithoutEntries.NOT_KEPT, breaker);
    }

    /** For the leaf that says where the lists are, which also keeps the entries of a null or empty list. */
    static MissingElements withLists(ExpansionPlan plan, CircuitBreaker breaker) {
        // Without null elements, an entry without an element is one of a null or empty list.
        ListsWithoutEntries lists = plan.innermost().elementOptional()
            ? new ListsWithoutEntries.Kept(plan.elementDefLevel() - 1, breaker)
            : ListsWithoutEntries.NOT_KEPT;
        return new MissingElements(plan.elementDefLevel(), lists, breaker);
    }

    /** Which entries are of a null or empty list. Only after {@link #withLists}. */
    EntryBits withoutList() {
        return lists.orElse(missing);
    }

    @Override
    public void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {
        noElement.init(definitionLevels, maxDefLevel, elementDefLevel, lengthPrefixed);
        lists.startPage(definitionLevels, maxDefLevel, lengthPrefixed);
    }

    @Override
    public void readChunk(int levels) {
        noElement.read(levels);
        lists.readChunk(levels);
    }

    @Override
    public void append(int word, long entries) {
        missing.appendSelected(noElement.word(word), entries);
        lists.append(word, entries);
    }

    boolean isMissing(int entry) {
        return missing.get(entry);
    }

    /** The first of {@code count} entries that {@code other} does not say the same of, or a number from {@code count} on. */
    int firstDifference(MissingElements other, int count) {
        return missing.firstDifference(other.missing, count);
    }

    void drop(int count) {
        missing.drop(count);
        lists.drop(count);
    }

    @Override
    public void close() {
        Releasables.close(missing, noElement, lists);
    }

    /** The entries below the level of the repeated field: a null or empty list has one, and its row has no other. */
    private static class ListsWithoutEntries implements Releasable {
        static final ListsWithoutEntries NOT_KEPT = new ListsWithoutEntries();

        void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {}

        void readChunk(int levels) {}

        void append(int word, long entries) {}

        void drop(int count) {}

        EntryBits orElse(EntryBits missing) {
            return missing;
        }

        @Override
        public void close() {}

        static final class Kept extends ListsWithoutEntries {
            private final int listDefLevel;
            private final ChildPageReader.Levels noList;
            private final EntryBits without;

            Kept(int listDefLevel, CircuitBreaker breaker) {
                this.listDefLevel = listDefLevel;
                this.noList = new ChildPageReader.Levels("definition", breaker);
                this.without = new EntryBits(breaker);
            }

            @Override
            void startPage(ByteBuffer definitionLevels, int maxDefLevel, boolean lengthPrefixed) {
                noList.init(definitionLevels, maxDefLevel, listDefLevel, lengthPrefixed);
            }

            @Override
            void readChunk(int levels) {
                noList.read(levels);
            }

            @Override
            void append(int word, long entries) {
                without.appendSelected(noList.word(word), entries);
            }

            @Override
            void drop(int count) {
                without.drop(count);
            }

            @Override
            EntryBits orElse(EntryBits missing) {
                return without;
            }

            @Override
            public void close() {
                Releasables.close(without, noList);
            }
        }
    }
}
