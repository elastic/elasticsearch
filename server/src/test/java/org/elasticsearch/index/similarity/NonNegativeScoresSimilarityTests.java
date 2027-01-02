/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.similarity;

import org.apache.lucene.index.FieldInvertState;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.search.similarities.Similarity.BulkSimScorer;
import org.apache.lucene.search.similarities.Similarity.SimScorer;
import org.elasticsearch.test.ESTestCase;
import org.hamcrest.Matchers;

public class NonNegativeScoresSimilarityTests extends ESTestCase {

    public void testBasics() {
        Similarity negativeScoresSim = new Similarity() {

            @Override
            public long computeNorm(FieldInvertState state) {
                return state.getLength();
            }

            @Override
            public SimScorer scorer(float boost, CollectionStatistics collectionStats, TermStatistics... termStats) {
                return new SimScorer() {
                    @Override
                    public float score(float freq, long norm) {
                        return freq - 5;
                    }
                };
            }
        };
        Similarity assertingSimilarity = new NonNegativeScoresSimilarity(negativeScoresSim);
        SimScorer scorer = assertingSimilarity.scorer(1f, null);
        assertEquals(2f, scorer.score(7f, 1L), 0f);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> scorer.score(2f, 1L));
        assertThat(e.getMessage(), Matchers.containsString("Similarities must not produce negative scores"));
    }

    private static Similarity similarityReturning(SimScorer scorer) {
        return new Similarity() {
            @Override
            public long computeNorm(FieldInvertState state) {
                return state.getLength();
            }

            @Override
            public SimScorer scorer(float boost, CollectionStatistics collectionStats, TermStatistics... termStats) {
                return scorer;
            }
        };
    }

    public void testBulkScorerDelegatesToCustomBulkScorer() {
        int[] bulkCalls = new int[1];
        SimScorer delegateScorer = new SimScorer() {
            @Override
            public float score(float freq, long norm) {
                return freq * 2;
            }

            @Override
            public BulkSimScorer asBulkSimScorer() {
                return (size, freqs, norms, scores) -> {
                    bulkCalls[0]++;
                    for (int i = 0; i < size; i++) {
                        scores[i] = freqs[i] * 2;
                    }
                };
            }
        };
        SimScorer scorer = new NonNegativeScoresSimilarity(similarityReturning(delegateScorer)).scorer(1f, null);
        float[] scores = new float[2];
        scorer.asBulkSimScorer().score(2, new float[] { 3f, 4f }, new long[] { 1L, 1L }, scores);
        assertEquals(1, bulkCalls[0]);
        assertEquals(6f, scores[0], 0f);
        assertEquals(8f, scores[1], 0f);
    }

    public void testBulkScorerThrowsOnNegativeScore() {
        SimScorer delegateScorer = new SimScorer() {
            @Override
            public float score(float freq, long norm) {
                return freq - 5;
            }

            @Override
            public BulkSimScorer asBulkSimScorer() {
                return (size, freqs, norms, scores) -> {
                    for (int i = 0; i < size; i++) {
                        scores[i] = freqs[i] - 5;
                    }
                };
            }
        };
        SimScorer scorer = new NonNegativeScoresSimilarity(similarityReturning(delegateScorer)).scorer(1f, null);
        // Score in place (freqs == scores), which is legal for bulk scorers:
        // the original frequencies must survive for the diagnostics.
        float[] freqsAndScores = new float[] { 7f, 2f };
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> scorer.asBulkSimScorer().score(2, freqsAndScores, new long[] { 1L, 1L }, freqsAndScores)
        );
        assertThat(e.getMessage(), Matchers.containsString("Similarities must not produce negative scores"));
    }

    public void testDefaultBulkAdapterPreservesScalarErrorOrder() {
        // With Lucene's default bulk adapter the guard must keep scalar
        // semantics: the negative score on the first document is reported
        // even though scoring the second document would throw.
        SimScorer delegateScorer = new SimScorer() {
            @Override
            public float score(float freq, long norm) {
                if (freq == 2f) {
                    throw new IllegalStateException("delegate boom");
                }
                return freq - 5;
            }
        };
        SimScorer scorer = new NonNegativeScoresSimilarity(similarityReturning(delegateScorer)).scorer(1f, null);
        float[] scores = new float[2];
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> scorer.asBulkSimScorer().score(2, new float[] { 1f, 2f }, new long[] { 1L, 1L }, scores)
        );
        assertThat(e.getMessage(), Matchers.containsString("Similarities must not produce negative scores"));
    }

}
