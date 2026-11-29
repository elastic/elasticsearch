/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TotalHitCountCollectorManager;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Who closes the tree a {@link SourcePassQuery} builds. Lucene gives a {@code BulkScorer} no release hook and the source
 * operator only drops it, so the scorer closes its tree when its segment is exhausted or when it fails, and the query
 * closes every tree still open.
 */
public class SourcePassQueryLifecycleTests extends ESTestCase {
    private SourcePassFixture index;
    private List<Counting> trees;
    private SourcePassQuery query;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        trees = new ArrayList<>();
        query = new SourcePassQuery(() -> {
            Counting tree = new Counting(index, false);
            trees.add(tree);
            return tree;
        }, randomFrom(37, 64, 128), "lifecycle");
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testEveryTreeIsClosedOnceWhenItsSegmentIsExhausted() throws IOException {
        index.searcher.search(query, new TotalHitCountCollectorManager(index.searcher.getSlices()));

        assertThat(trees, hasSize(SourcePassFixture.SEGMENTS));
        assertThat(closes(), equalTo(List.of(1, 1, 1)));
    }

    public void testAClosedQueryDoesNotCloseAnExhaustedTreeAgain() throws IOException {
        index.searcher.search(query, new TotalHitCountCollectorManager(index.searcher.getSlices()));
        query.close();
        query.close();

        assertThat(closes(), equalTo(List.of(1, 1, 1)));
    }

    public void testATreeIsClosedWhenTheCollectorFails() throws IOException {
        BulkScorer scorer = bulkScorer(0);
        IllegalStateException failure = expectThrows(
            IllegalStateException.class,
            () -> scorer.score(new Collecting(new ArrayList<>(), 1), null, 0, DocIdSetIterator.NO_MORE_DOCS)
        );

        assertThat(failure.getMessage(), equalTo("the collector stops"));
        assertThat(closes(), equalTo(List.of(1)));
        query.close();
        assertThat(closes(), equalTo(List.of(1)));
    }

    public void testATreeIsClosedWhenItsFilterFails() throws IOException {
        List<Counting> failing = new ArrayList<>();
        SourcePassQuery broken = new SourcePassQuery(() -> {
            Counting tree = new Counting(index, true);
            failing.add(tree);
            return tree;
        }, 64, "broken");
        BulkScorer scorer = bulkScorer(broken, 0);

        expectThrows(
            IllegalStateException.class,
            () -> scorer.score(new Collecting(new ArrayList<>(), -1), null, 0, DocIdSetIterator.NO_MORE_DOCS)
        );

        assertThat(failing.get(0).closes, equalTo(1));
    }

    public void testAFailingCloseDoesNotMaskTheScorerFailure() throws IOException {
        SourcePassQuery query = new SourcePassQuery(() -> new Counting(index, false) {
            @Override
            public void close() {
                super.close();
                throw new IllegalArgumentException("close fails");
            }
        }, 64, "close fails");
        BulkScorer scorer = bulkScorer(query, 0);

        IllegalStateException failure = expectThrows(
            IllegalStateException.class,
            () -> scorer.score(new Collecting(new ArrayList<>(), 1), null, 0, DocIdSetIterator.NO_MORE_DOCS)
        );

        assertThat(failure.getMessage(), equalTo("the collector stops"));
    }

    public void testAScorerThatFailedCannotBeUsedAgain() throws IOException {
        BulkScorer scorer = bulkScorer(0);
        expectThrows(
            IllegalStateException.class,
            () -> scorer.score(new Collecting(new ArrayList<>(), 1), null, 0, DocIdSetIterator.NO_MORE_DOCS)
        );

        expectThrows(IllegalStateException.class, () -> scorer.score(new Collecting(new ArrayList<>(), -1), null, 0, 10));
    }

    public void testAnUnfinishedScorerIsClosedByTheQuery() throws IOException {
        BulkScorer scorer = bulkScorer(0);
        int next = scorer.score(new Collecting(new ArrayList<>(), -1), null, 0, 10);

        assertThat(next, equalTo(10));
        assertThat(closes(), equalTo(List.of(0)));
        query.close();
        assertThat(closes(), equalTo(List.of(1)));
        query.close();
        assertThat(closes(), equalTo(List.of(1)));
    }

    public void testAScorerThatNeverScoredIsClosedByTheQuery() throws IOException {
        bulkScorer(0);
        bulkScorer(1);

        assertThat(closes(), contains(0, 0));
        query.close();
        assertThat(closes(), contains(1, 1));
    }

    public void testAnExhaustedScorerKeepsAnsweringNoMoreDocs() throws IOException {
        BulkScorer scorer = bulkScorer(0);
        int maxDoc = index.reader.leaves().get(0).reader().maxDoc();
        List<Integer> docs = new ArrayList<>();

        assertThat(scorer.score(new Collecting(docs, -1), null, 0, DocIdSetIterator.NO_MORE_DOCS), equalTo(DocIdSetIterator.NO_MORE_DOCS));
        assertThat(
            scorer.score(new Collecting(docs, -1), null, maxDoc, DocIdSetIterator.NO_MORE_DOCS),
            equalTo(DocIdSetIterator.NO_MORE_DOCS)
        );
        assertThat(closes(), equalTo(List.of(1)));
    }

    private BulkScorer bulkScorer(int leaf) throws IOException {
        return bulkScorer(query, leaf);
    }

    private BulkScorer bulkScorer(SourcePassQuery filterQuery, int leaf) throws IOException {
        Weight weight = filterQuery.createWeight(index.searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
        LeafReaderContext context = index.reader.leaves().get(leaf);
        return weight.scorerSupplier(context).bulkScorer();
    }

    private List<Integer> closes() {
        return trees.stream().map(tree -> tree.closes).toList();
    }

    /** A tree over category {@code "a"} that counts how often it is closed, and can be made to fail on its first window. */
    private static class Counting implements PassStage {
        private final PassStage delegate;
        private final boolean failing;
        int closes;

        Counting(SourcePassFixture index, boolean failing) {
            try {
                this.delegate = index.category("a");
            } catch (IOException e) {
                throw new AssertionError(e);
            }
            this.failing = failing;
        }

        @Override
        public void filter(DocWindow window, FixedBitSet inPlay) throws IOException {
            if (failing) {
                throw new IllegalStateException("the filter fails");
            }
            delegate.filter(window, inPlay);
        }

        @Override
        public void close() {
            closes++;
            delegate.close();
        }
    }

    /** Records the docs it is given and, once {@code failAfter} docs are in, fails. A negative value never fails. */
    private static final class Collecting implements LeafCollector {
        private final List<Integer> docs;
        private final int failAfter;

        Collecting(List<Integer> docs, int failAfter) {
            this.docs = docs;
            this.failAfter = failAfter;
        }

        @Override
        public void setScorer(Scorable scorer) {}

        @Override
        public void collect(int doc) {
            docs.add(doc);
            if (failAfter >= 0 && docs.size() >= failAfter) {
                throw new IllegalStateException("the collector stops");
            }
        }
    }
}
