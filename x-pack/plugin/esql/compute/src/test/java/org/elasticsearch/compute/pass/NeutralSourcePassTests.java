/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.pass.RowTable.RowWindow;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasables;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;

/**
 * The pass over a source that is not Lucene, to show that nothing in {@code org.elasticsearch.compute.pass} depends on how a source
 * numbers its positions or loads its columns.
 */
public class NeutralSourcePassTests extends ComputeTestCase {
    private static final int ROWS = 20;
    private static final int WINDOW_SIZE = 8;

    public void testWindowLengthIsTheNumberOfPositions() {
        assertThat(new RowWindow(4, 10).length(), is(6));
    }

    public void testTwoStagesNarrowTheRowsOfEveryWindowAndTheCarriedColumnsFollow() throws IOException {
        BlockFactory factory = blockFactory();
        RowTable table = table(factory);
        PassStage first = new ExpressionStage(RowTable.compare(factory, true, 9), List.of("v"));
        PassStage second = new ExpressionStage(RowTable.compare(factory, false, 113), List.of("w"));
        List<List<Integer>> carriedV = new ArrayList<>();
        List<List<Integer>> carriedW = new ArrayList<>();

        try (
            SourcePass pass = new SourcePass(
                new AndStage(first, second),
                table,
                List.of("v", "w"),
                List.of(ElementType.INT, ElementType.INT)
            )
        ) {
            Batch batch = pass.batch(WINDOW_SIZE);
            for (int from = 0; from < ROWS; from += WINDOW_SIZE) {
                batch.reset(new RowWindow(from, Math.min(ROWS, from + WINDOW_SIZE)), null);
                pass.root().run(batch);
                if (batch.selection().isEmpty() == false) {
                    Block[] carried = pass.carry(batch);
                    try {
                        carriedV.add(ints(carried[0]));
                        carriedW.add(ints(carried[1]));
                    } finally {
                        Releasables.close(carried);
                    }
                }
            }
        }

        assertThat(carriedV, contains(List.of(10, 11, 12)));
        assertThat(carriedW, contains(List.of(110, 111, 112)));
        assertThat(table.closes, is(1));
    }

    public void testEachFieldIsLoadedOnceForTheRowsStillInPlayWhenItIsFirstAskedFor() throws IOException {
        BlockFactory factory = blockFactory();
        RowTable table = table(factory);
        PassStage first = new ExpressionStage(RowTable.compare(factory, true, 9), List.of("v"));
        PassStage second = new ExpressionStage(RowTable.compare(factory, false, 113), List.of("w"));

        try (
            SourcePass pass = new SourcePass(
                new AndStage(first, second),
                table,
                List.of("v", "w"),
                List.of(ElementType.INT, ElementType.INT)
            )
        ) {
            Batch batch = pass.batch(WINDOW_SIZE);
            for (int from = 0; from < ROWS; from += WINDOW_SIZE) {
                batch.reset(new RowWindow(from, Math.min(ROWS, from + WINDOW_SIZE)), null);
                pass.root().run(batch);
                if (batch.selection().isEmpty() == false) {
                    Releasables.close(pass.carry(batch));
                }
            }
        }

        assertThat(table.loadsOf("v"), contains(range(0, 7), range(8, 15), range(16, 19)));
        assertThat(table.loadsOf("w"), contains(range(10, 15), range(16, 19)));
    }

    public void testAPassWithoutColumnsRejectsAStageThatReadsOne() {
        BlockFactory factory = blockFactory();
        try (SourcePass pass = SourcePass.of(new ExpressionStage(RowTable.compare(factory, true, 0), List.of("x")))) {
            Batch batch = pass.batch(WINDOW_SIZE);
            batch.reset(new RowWindow(0, WINDOW_SIZE), null);

            IllegalStateException e = expectThrows(IllegalStateException.class, () -> pass.root().run(batch));

            assertThat(e.getMessage(), containsString("no columns to read [x]"));
        }
    }

    public void testEveryTypeNeedsACarriedFieldToBeNamed() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new SourcePass(new AndStage(), new RowTable(blockFactory(), Map.of()), List.of("v"), List.of())
        );

        assertThat(e.getMessage(), containsString("a type is needed for each carried field"));
    }

    private static RowTable table(BlockFactory factory) {
        return new RowTable(
            factory,
            Map.of("v", IntStream.range(0, ROWS).toArray(), "w", IntStream.range(0, ROWS).map(row -> 100 + row).toArray())
        );
    }

    private static List<Integer> range(int first, int last) {
        return IntStream.rangeClosed(first, last).boxed().toList();
    }

    private static List<Integer> ints(Block block) {
        IntBlock ints = (IntBlock) block;
        List<Integer> values = new ArrayList<>();
        for (int position = 0; position < ints.getPositionCount(); position++) {
            values.add(ints.getInt(ints.getFirstValueIndex(position)));
        }
        return values;
    }
}
