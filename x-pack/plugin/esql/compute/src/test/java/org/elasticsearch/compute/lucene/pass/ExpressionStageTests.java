/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.BatchColumns;
import org.elasticsearch.compute.pass.ExpressionStage;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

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

    private static List<Boolean[]> one(Boolean... values) {
        return List.<Boolean[]>of(values);
    }

    private List<Integer> passing(List<Boolean[]> results) throws IOException {
        int count = results.size();
        try (Batch batch = new Batch(count, noColumns()); ExpressionStage stage = new ExpressionStage(new Fixed(results), List.of())) {
            batch.reset(new DocWindow(null, 0, count), null);
            stage.run(batch);
            List<Integer> passing = new ArrayList<>();
            for (int doc : batch.selection().docs()) {
                passing.add(doc);
            }
            return passing;
        }
    }

    private static BatchColumns noColumns() {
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
