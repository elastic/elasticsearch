/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * A native leaf that matches few docs tells the pass where the next candidate is, so the windows with no candidate are not read,
 * evaluated or collected, and the cost the query reports is the cost of that leaf, not of the segment.
 */
public class SparseWindowsTests extends ComputeTestCase {
    private SourcePassFixture index;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testOnlyTheWindowsWithAMatchAreRun() throws IOException {
        TreeSet<Integer> matching = matchingDocs(between(1, 6));
        WindowCounter windows = new WindowCounter();
        List<Integer> collected = collect(new RootCounter(new AndStage(nativeLeaf(matching)), windows), 37);

        assertThat(new TreeSet<>(collected), equalTo(liveMatches(matching)));
        assertThat(windows.runs, lessThanOrEqualTo(matching.size()));
    }

    public void testAnAndSkipsToTheFurthestOfItsNativeLeaves() throws IOException {
        TreeSet<Integer> first = matchingDocs(between(2, 8));
        TreeSet<Integer> second = new TreeSet<>(first);
        second.removeIf(doc -> randomBoolean());
        second.add(between(0, index.category.length - 1));
        WindowCounter windows = new WindowCounter();
        List<Integer> collected = collect(new RootCounter(new AndStage(nativeLeaf(first), nativeLeaf(second)), windows), 64);

        TreeSet<Integer> both = new TreeSet<>(first);
        both.retainAll(second);
        assertThat(new TreeSet<>(collected), equalTo(liveMatches(both)));
        assertThat(windows.runs, lessThanOrEqualTo(first.size() + second.size()));
    }

    public void testAnOrSkipsOnlyWhereEveryChildSkips() throws IOException {
        TreeSet<Integer> matching = matchingDocs(between(1, 4));
        WindowCounter windows = new WindowCounter();
        List<Integer> collected = collect(new OrStage(nativeLeaf(matching), windows), 128);

        int expectedWindows = 0;
        for (int leaf = 0; leaf < index.reader.leaves().size(); leaf++) {
            int maxDoc = index.reader.leaves().get(leaf).reader().maxDoc();
            expectedWindows += (maxDoc + 127) / 128;
        }
        assertThat(windows.runs, equalTo(expectedWindows));
        TreeSet<Integer> everyDoc = new TreeSet<>();
        for (int doc = 0; doc < index.category.length; doc++) {
            everyDoc.add(doc);
        }
        assertThat(new TreeSet<>(collected), equalTo(liveMatches(everyDoc)));
    }

    public void testAnExpressionAloneRunsEveryWindow() throws IOException {
        WindowCounter windows = new WindowCounter();
        collect(windows, 100);

        int expectedWindows = 0;
        for (LeafReaderContext leaf : index.reader.leaves()) {
            expectedWindows += (leaf.reader().maxDoc() + 99) / 100;
        }
        assertThat(windows.runs, equalTo(expectedWindows));
    }

    public void testAnExhaustedCompetitiveIteratorEndsTheScan() throws IOException {
        WindowCounter windows = new WindowCounter();
        LeafReaderContext leaf = index.reader.leaves().get(0);
        BulkScorer scorer = scorer(windows, leaf, 32);
        TreeSet<Integer> competitive = new TreeSet<>(List.of(1, 2, 3));

        scorer.score(
            new Collector(new ArrayList<>(), iterator(competitive)),
            leaf.reader().getLiveDocs(),
            0,
            DocIdSetIterator.NO_MORE_DOCS
        );

        assertThat(windows.runs, lessThanOrEqualTo(1));
    }

    public void testTheQueryReportsTheCostItIsGiven() throws IOException {
        long cost = between(1, 1000);
        SourcePassQuery query = new SourcePassQuery(() -> SourcePass.of(new WindowCounter()), leaf -> cost, 64, "cost");
        Weight weight = query.createWeight(index.searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);

        for (LeafReaderContext leaf : index.reader.leaves()) {
            assertThat(weight.scorerSupplier(leaf).cost(), equalTo(cost));
        }
    }

    public void testTheCostIsTheSegmentWhenNoneIsGiven() throws IOException {
        SourcePassQuery query = new SourcePassQuery(() -> SourcePass.of(new WindowCounter()), 64, "cost");
        Weight weight = query.createWeight(index.searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);

        for (LeafReaderContext leaf : index.reader.leaves()) {
            ScorerSupplier supplier = weight.scorerSupplier(leaf);
            assertThat(supplier.cost(), equalTo((long) leaf.reader().maxDoc()));
        }
    }

    private List<Integer> collect(PassStage root, int windowSize) throws IOException {
        List<Integer> collected = new ArrayList<>();
        for (LeafReaderContext leaf : index.reader.leaves()) {
            List<Integer> leafDocs = new ArrayList<>();
            scorer(root, leaf, windowSize).score(
                new Collector(leafDocs, null),
                leaf.reader().getLiveDocs(),
                0,
                DocIdSetIterator.NO_MORE_DOCS
            );
            for (int doc : leafDocs) {
                collected.add(leaf.docBase + doc);
            }
        }
        return collected;
    }

    private BulkScorer scorer(PassStage root, LeafReaderContext leaf, int windowSize) throws IOException {
        SourcePassQuery query = new SourcePassQuery(() -> SourcePass.of(root), windowSize, "sparse");
        return query.createWeight(index.searcher, ScoreMode.COMPLETE_NO_SCORES, 1f).scorerSupplier(leaf).bulkScorer();
    }

    private NativeStage nativeLeaf(TreeSet<Integer> globalDocs) throws IOException {
        BooleanQuery.Builder query = new BooleanQuery.Builder();
        for (int doc : globalDocs) {
            query.add(new TermQuery(new Term("id", Integer.toString(doc))), BooleanClause.Occur.SHOULD);
        }
        Query built = globalDocs.isEmpty() ? new BooleanQuery.Builder().build() : query.build();
        return NativeStage.of(index.searcher, built);
    }

    private TreeSet<Integer> matchingDocs(int count) {
        TreeSet<Integer> docs = new TreeSet<>();
        while (docs.size() < count) {
            docs.add(between(0, index.category.length - 1));
        }
        return docs;
    }

    private TreeSet<Integer> liveMatches(TreeSet<Integer> globalDocs) {
        TreeSet<Integer> live = new TreeSet<>();
        for (int doc : globalDocs) {
            if (index.deleted[doc] == false) {
                live.add(doc);
            }
        }
        return live;
    }

    private static DocIdSetIterator iterator(TreeSet<Integer> docs) {
        int[] sorted = docs.stream().mapToInt(Integer::intValue).toArray();
        return new DocIdSetIterator() {
            private int position = -1;

            @Override
            public int docID() {
                return position < 0 ? -1 : position >= sorted.length ? NO_MORE_DOCS : sorted[position];
            }

            @Override
            public int nextDoc() {
                position++;
                return docID();
            }

            @Override
            public int advance(int target) {
                int doc;
                do {
                    doc = nextDoc();
                } while (doc < target);
                return doc;
            }

            @Override
            public long cost() {
                return sorted.length;
            }
        };
    }

    /** Delegates to {@code inner}, and counts the windows the pass runs the whole tree on, whether or not a doc is left in them. */
    private static final class RootCounter implements PassStage {
        private final PassStage inner;
        private final WindowCounter windows;

        RootCounter(PassStage inner, WindowCounter windows) {
            this.inner = inner;
            this.windows = windows;
        }

        @Override
        public void run(Batch batch) throws IOException {
            windows.runs++;
            inner.run(batch);
        }

        @Override
        public int nextCandidate(LeafReaderContext leaf, int from) throws IOException {
            return inner.nextCandidate(leaf, from);
        }

        @Override
        public void close() {
            inner.close();
        }
    }

    /** Keeps every doc and counts the windows it is run on. */
    private static final class WindowCounter implements PassStage {
        int runs;

        @Override
        public void run(Batch batch) {
            runs++;
        }

        @Override
        public void close() {}
    }

    private static final class Collector implements LeafCollector {
        private final List<Integer> collected;
        private final DocIdSetIterator competitive;

        Collector(List<Integer> collected, DocIdSetIterator competitive) {
            this.collected = collected;
            this.competitive = competitive;
        }

        @Override
        public void setScorer(Scorable scorer) {}

        @Override
        public void collect(DocIdStream stream) throws IOException {
            stream.forEach(collected::add);
        }

        @Override
        public void collect(int doc) {
            collected.add(doc);
        }

        @Override
        public DocIdSetIterator competitiveIterator() {
            return competitive;
        }
    }
}
