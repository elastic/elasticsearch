/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;

import java.util.Objects;

/**
 * Documents in {@code [from, to)} that are a whole number of {@code step}s from {@code from}, found for nothing, so
 * that what leads the query costs next to nothing and the filter behind it is what is measured.
 */
final class SteppedLeaderQuery extends Query {
    private final int from;
    private final int to;
    private final int step;

    SteppedLeaderQuery(int from, int to, int step) {
        this.from = from;
        this.to = to;
        this.step = step;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
        return new ConstantScoreWeight(this, boost) {
            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) {
                final int end = Math.min(to, context.reader().maxDoc());
                final DocIdSetIterator iterator = new DocIdSetIterator() {
                    private int doc = -1;

                    @Override
                    public int docID() {
                        return doc;
                    }

                    @Override
                    public int nextDoc() {
                        return advance(doc + 1);
                    }

                    @Override
                    public int advance(int target) {
                        // In long, since asked to advance to NO_MORE_DOCS a step count times the step overflows an int.
                        final long at = Math.max(target, from);
                        final long next = from + ((at - from + step - 1) / step) * step;
                        return doc = next >= end ? NO_MORE_DOCS : (int) next;
                    }

                    @Override
                    public long cost() {
                        return Math.max(0, (end - from) / step);
                    }
                };
                return ConstantScoreScorerSupplier.fromIterator(iterator, score(), scoreMode, context.reader().maxDoc());
            }

            @Override
            public boolean isCacheable(LeafReaderContext ctx) {
                return false;
            }
        };
    }

    @Override
    public void visit(QueryVisitor visitor) {
        visitor.visitLeaf(this);
    }

    @Override
    public String toString(String field) {
        return "leader[" + from + "," + to + ")/" + step;
    }

    @Override
    public boolean equals(Object other) {
        return sameClassAs(other)
            && from == ((SteppedLeaderQuery) other).from
            && to == ((SteppedLeaderQuery) other).to
            && step == ((SteppedLeaderQuery) other).step;
    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), from, to, step);
    }
}
