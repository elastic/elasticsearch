/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.pass;

import org.elasticsearch.compute.pass.RowTable.RowWindow;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

public class AndStageTests extends ComputeTestCase {
    public void testEveryChildRunsOnWhatTheOneBeforeKept() throws IOException {
        List<List<Integer>> seen = new ArrayList<>();
        PassStage keepOdd = batch -> {
            seen.add(toList(batch.selection().docs()));
            batch.selection().narrowTo(new int[] { 1, 3, 5, 7, 9 });
        };
        PassStage keepFirstTwo = batch -> {
            seen.add(toList(batch.selection().docs()));
            batch.selection().narrowTo(new int[] { 0, 1 });
        };
        PassStage last = batch -> seen.add(toList(batch.selection().docs()));

        try (Batch batch = batch()) {
            new AndStage(keepOdd, keepFirstTwo, last).run(batch);

            assertThat(seen, contains(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9), List.of(1, 3, 5, 7, 9), List.of(1, 3)));
            assertThat(toList(batch.selection().docs()), contains(1, 3));
        }
    }

    public void testItStopsAsSoonAsNothingIsLeftInPlay() throws IOException {
        List<String> ran = new ArrayList<>();
        PassStage rejectAll = batch -> {
            ran.add("rejectAll");
            batch.selection().narrowTo(new int[0]);
        };
        PassStage never = batch -> ran.add("never");

        try (Batch batch = batch()) {
            new AndStage(rejectAll, never).run(batch);

            assertThat(ran, contains("rejectAll"));
            assertTrue(batch.selection().isEmpty());
        }
    }

    public void testItRunsNothingWhenTheWindowStartsEmpty() throws IOException {
        List<String> ran = new ArrayList<>();

        try (Batch batch = new Batch(10, (field, window, positions) -> null)) {
            batch.reset(new RowWindow(0, 10), null);
            batch.selection().narrowTo(new int[0]);
            new AndStage(b -> ran.add("never")).run(batch);

            assertThat(ran, is(empty()));
        }
    }

    public void testAnAndWithoutChildrenKeepsEverything() throws IOException {
        try (Batch batch = batch()) {
            new AndStage().run(batch);

            assertThat(batch.selection().count(), is(10));
        }
    }

    public void testTheChildrenAreExposedInTheOrderTheyRun() {
        PassStage first = batch -> {};
        PassStage second = batch -> {};

        AndStage and = new AndStage(first, second);

        assertThat(and.children().get(0), sameInstance(first));
        assertThat(and.children().get(1), sameInstance(second));
        assertThat(and.children(), hasSize(2));
    }

    public void testClosingClosesEveryChildEvenWhenOneFails() {
        List<String> closed = new ArrayList<>();
        AndStage and = new AndStage(
            closing("a", closed, null),
            closing("b", closed, new IllegalStateException("b failed")),
            closing("c", closed, null)
        );

        IllegalStateException e = expectThrows(IllegalStateException.class, and::close);

        assertThat(e.getMessage(), is("b failed"));
        assertThat(closed, contains("a", "b", "c"));
    }

    private static PassStage closing(String name, List<String> closed, RuntimeException failure) {
        return new PassStage() {
            @Override
            public void run(Batch batch) {}

            @Override
            public void close() {
                closed.add(name);
                if (failure != null) {
                    throw failure;
                }
            }
        };
    }

    private static Batch batch() {
        Batch batch = new Batch(10, (field, window, positions) -> null);
        batch.reset(new RowWindow(0, 10), null);
        return batch;
    }

    private static List<Integer> toList(int[] docs) {
        return Arrays.stream(docs).boxed().toList();
    }
}
