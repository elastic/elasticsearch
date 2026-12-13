/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.AlwaysReferencedIndexedByShardId;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/**
 * Which docs {@link ExpressionStage} keeps for each shape of Boolean result. The rule is the one
 * {@link org.elasticsearch.compute.operator.FilterOperator} applies: only a position holding exactly one value, and that
 * value true, passes.
 */
public class ExpressionStageTests extends ComputeTestCase {
    private static final Boolean[] NULL = null;

    public void testOnlyASingleTrueValuePasses() throws IOException {
        List<Boolean[]> results = Arrays.asList(
            new Boolean[] { true },
            new Boolean[] { false },
            NULL,
            new Boolean[] { true, false },
            new Boolean[] { false, true },
            new Boolean[] { true, true },
            new Boolean[] { false, false }
        );

        assertThat(passing(results), equalTo(List.of(0)));
    }

    public void testAMultivaluedResultIsRejectedWhateverItsFirstValueIs() throws IOException {
        assertThat(passing(one(true, false)), equalTo(List.of()));
        assertThat(passing(one(false, true)), equalTo(List.of()));
        assertThat(passing(one(true, true)), equalTo(List.of()));
    }

    public void testSingleValuesAndNullsAroundAMultivaluedResultKeepTheirOwnVerdict() throws IOException {
        List<Boolean[]> results = Arrays.asList(
            new Boolean[] { true },
            new Boolean[] { true, false },
            new Boolean[] { true },
            NULL,
            new Boolean[] { false },
            new Boolean[] { true }
        );

        assertThat(passing(results), equalTo(List.of(0, 2, 5)));
    }

    public void testAStageThatReadsDocsGetsTheDocsStillInPlayAsTheLastBlock() throws IOException {
        List<Boolean[]> firstVerdicts = Arrays.asList(
            new Boolean[] { true },
            new Boolean[] { false },
            new Boolean[] { true },
            new Boolean[] { false },
            new Boolean[] { true }
        );
        List<int[]> docsSeen = new ArrayList<>();
        try (
            Batch batch = new Batch(firstVerdicts.size(), withDocs());
            ExpressionStage first = new ExpressionStage(new Fixed(firstVerdicts), List.of());
            ExpressionStage readsDocs = new ExpressionStage(new RecordsDocs(docsSeen), List.of(), true)
        ) {
            batch.reset(new DocWindow(null, 0, firstVerdicts.size()), null);
            first.run(batch);
            readsDocs.run(batch);
        }

        assertThat(docsSeen, hasSize(1));
        assertThat(docsSeen.get(0), equalTo(new int[] { 0, 2, 4 }));
    }

    public void testAStageThatDoesNotReadDocsGetsOnlyItsColumns() throws IOException {
        List<int[]> docsSeen = new ArrayList<>();
        try (Batch batch = new Batch(3, withDocs()); ExpressionStage stage = new ExpressionStage(new RecordsDocs(docsSeen), List.of())) {
            batch.reset(new DocWindow(null, 0, 3), null);
            stage.run(batch);
        }

        assertThat(docsSeen, is(empty()));
    }

    private DocColumns withDocs() {
        return new DocColumns() {
            @Override
            public Block load(String field, LeafReaderContext leaf, int[] docs) {
                throw new AssertionError("no column is read for [" + field + "]");
            }

            @Override
            public Block docs(LeafReaderContext leaf, int[] docs) {
                return new DocVector(
                    AlwaysReferencedIndexedByShardId.INSTANCE,
                    blockFactory().newConstantIntVector(0, docs.length),
                    blockFactory().newConstantIntVector(0, docs.length),
                    blockFactory().newIntArrayVector(docs.clone(), docs.length),
                    DocVector.config().singleSegmentNonDecreasing(true)
                ).asBlock();
            }
        };
    }

    /** Keeps every doc, and records the doc ids it finds in the last block of the page, if that block holds docs. */
    private final class RecordsDocs implements ExpressionEvaluator {
        private final List<int[]> docsSeen;

        private RecordsDocs(List<int[]> docsSeen) {
            this.docsSeen = docsSeen;
        }

        @Override
        public Block eval(Page page) {
            if (page.getBlockCount() > 0 && page.getBlock(page.getBlockCount() - 1) instanceof DocBlock docBlock) {
                IntVector docs = docBlock.asVector().docs();
                int[] ids = new int[docs.getPositionCount()];
                for (int i = 0; i < ids.length; i++) {
                    ids[i] = docs.getInt(i);
                }
                docsSeen.add(ids);
            }
            return blockFactory().newConstantBooleanBlockWith(true, page.getPositionCount());
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    public void testKeepingUnknownRejectsOnlyASingleFalse() throws IOException {
        List<Boolean[]> results = Arrays.asList(
            new Boolean[] { true },
            new Boolean[] { false },
            NULL,
            new Boolean[] { true, false },
            new Boolean[] { false, false },
            new Boolean[] { false },
            new Boolean[] { true }
        );

        assertThat(passing(results, true), equalTo(List.of(0, 2, 3, 4, 6)));
    }

    public void testKeepingUnknownAgreesWithTheOrdinaryStageWhereNoResultIsUnknown() throws IOException {
        List<Boolean[]> results = Arrays.asList(
            new Boolean[] { true },
            new Boolean[] { false },
            new Boolean[] { true },
            new Boolean[] { false }
        );

        assertThat(passing(results, true), equalTo(passing(results, false)));
        assertThat(passing(results, true), equalTo(List.of(0, 2)));
    }

    public void testKeepingUnknownKeepsEveryDocOfAConstantTrueAndNoneOfAConstantFalse() throws IOException {
        assertThat(passing(Arrays.asList(new Boolean[] { true }, new Boolean[] { true }), true), equalTo(List.of(0, 1)));
        assertThat(passing(Arrays.asList(new Boolean[] { false }, new Boolean[] { false }), true), equalTo(List.of()));
    }

    private static List<Boolean[]> one(Boolean... values) {
        return List.<Boolean[]>of(values);
    }

    private List<Integer> passing(List<Boolean[]> results) throws IOException {
        return passing(results, false);
    }

    private List<Integer> passing(List<Boolean[]> results, boolean keepUnknown) throws IOException {
        int count = results.size();
        try (
            Batch batch = new Batch(count, noColumns());
            ExpressionStage stage = keepUnknown
                ? ExpressionStage.keepingUnknown(new Fixed(results), List.of())
                : new ExpressionStage(new Fixed(results), List.of())
        ) {
            batch.reset(new DocWindow(null, 0, count), null);
            stage.run(batch);
            List<Integer> passing = new ArrayList<>();
            for (int doc : batch.selection().docs()) {
                passing.add(doc);
            }
            return passing;
        }
    }

    private static DocColumns noColumns() {
        return (field, leaf, docs) -> { throw new AssertionError("no column is read for [" + field + "]"); };
    }

    /** Answers one prepared Boolean result per position, a null array being a null position. */
    private final class Fixed implements ExpressionEvaluator {
        private final List<Boolean[]> results;

        private Fixed(List<Boolean[]> results) {
            this.results = results;
        }

        @Override
        public Block eval(Page page) {
            try (BooleanBlock.Builder builder = blockFactory().newBooleanBlockBuilder(results.size())) {
                for (Boolean[] values : results) {
                    if (values == null) {
                        builder.appendNull();
                    } else if (values.length == 1) {
                        builder.appendBoolean(values[0]);
                    } else {
                        builder.beginPositionEntry();
                        for (boolean value : values) {
                            builder.appendBoolean(value);
                        }
                        builder.endPositionEntry();
                    }
                }
                return builder.build();
            }
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }
}
