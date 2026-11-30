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
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;

/**
 * A collector can tell a scorer which docs are still competitive, as the operator of a top N does once it holds enough rows. A pass
 * must then neither evaluate nor load nor emit the docs outside that iterator, and must emit exactly the docs its stages keep among
 * the competitive ones.
 */
public class CompetitiveDocsTests extends ComputeTestCase {
    private BlockFactory factory;
    private SourcePassFixture index;

    @Before
    public void buildIndex() throws IOException {
        factory = blockFactory();
        index = new SourcePassFixture();
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testOnlyTheCompetitiveDocsOfAWindowStayInPlay() throws IOException {
        int length = between(20, 200);
        try (Batch batch = new Batch(256, new SourcePassFixture.Columns(factory))) {
            TreeSet<Integer> competitive = randomDocs(0, length);
            batch.reset(new DocWindow(index.reader.leaves().get(0), 0, length), null);
            batch.restrictTo(iteratorOver(competitive));

            assertThat(docsInPlay(batch), equalTo(competitive));
        }
    }

    public void testAnIteratorPastTheWindowLeavesNothingInPlay() throws IOException {
        try (Batch batch = new Batch(256, new SourcePassFixture.Columns(factory))) {
            batch.reset(new DocWindow(index.reader.leaves().get(0), 0, 100), null);
            batch.restrictTo(iteratorOver(new TreeSet<>(List.of(150, 200))));

            assertThat(batch.selection().isEmpty(), is(true));
        }
    }

    public void testAnIteratorBehindTheWindowIsAdvancedToIt() throws IOException {
        try (Batch batch = new Batch(256, new SourcePassFixture.Columns(factory))) {
            TreeSet<Integer> competitive = new TreeSet<>(List.of(3, 40, 120, 130, 400));
            DocIdSetIterator iterator = iteratorOver(competitive);
            batch.reset(new DocWindow(index.reader.leaves().get(0), 100, 200), null);
            batch.restrictTo(iterator);

            assertThat(docsInPlay(batch), equalTo(new TreeSet<>(List.of(120, 130))));
        }
    }

    public void testTheDocsOutsideTheIteratorAreNotLoadedByAStage() throws IOException {
        SourcePassFixture.Columns columns = new SourcePassFixture.Columns(factory);
        try (Batch batch = new Batch(256, columns)) {
            TreeSet<Integer> competitive = randomDocs(0, 200);
            batch.reset(new DocWindow(index.reader.leaves().get(0), 0, 200), null);
            batch.restrictTo(iteratorOver(competitive));
            if (batch.selection().isEmpty() == false) {
                batch.column("price").close();
            }

            assertThat(new TreeSet<>(columns.loaded), equalTo(competitive));
        }
    }

    public void testTheScorerOnlyEvaluatesAndCollectsTheCompetitiveDocs() throws IOException {
        Counting counting = new Counting();
        List<Integer> collected = new ArrayList<>();
        LeafReaderContext leaf = index.reader.leaves().get(0);
        TreeSet<Integer> competitive = randomDocs(0, leaf.reader().maxDoc());
        BulkScorer scorer = scorer(counting, leaf);

        scorer.score(new Collecting(collected, iteratorOver(competitive)), leaf.reader().getLiveDocs(), 0, DocIdSetIterator.NO_MORE_DOCS);

        TreeSet<Integer> live = new TreeSet<>();
        for (int doc : competitive) {
            if (index.deleted[leaf.docBase + doc] == false) {
                live.add(doc);
            }
        }
        assertThat(new TreeSet<>(collected), equalTo(live));
        assertThat(collected.size(), equalTo(live.size()));
        assertThat(counting.seen, equalTo(live.size()));
        assertThat(counting.seen, lessThan(leaf.reader().maxDoc() - 1));
    }

    public void testOneIteratorServesConsecutiveRangesOfTheSameSegment() throws IOException {
        Counting counting = new Counting();
        List<Integer> collected = new ArrayList<>();
        LeafReaderContext leaf = index.reader.leaves().get(0);
        TreeSet<Integer> competitive = randomDocs(0, leaf.reader().maxDoc());
        DocIdSetIterator iterator = iteratorOver(competitive);
        BulkScorer scorer = scorer(counting, leaf);
        Collecting collector = new Collecting(collected, iterator);

        int position = 0;
        while (position != DocIdSetIterator.NO_MORE_DOCS) {
            position = scorer.score(
                collector,
                leaf.reader().getLiveDocs(),
                position,
                Math.min(leaf.reader().maxDoc(), position + between(1, 150))
            );
        }

        TreeSet<Integer> live = new TreeSet<>();
        for (int doc : competitive) {
            if (index.deleted[leaf.docBase + doc] == false) {
                live.add(doc);
            }
        }
        assertThat(new TreeSet<>(collected), equalTo(live));
        assertThat(collected.size(), equalTo(live.size()));
    }

    public void testWithoutAnIteratorEveryLiveDocIsEvaluated() throws IOException {
        Counting counting = new Counting();
        List<Integer> collected = new ArrayList<>();
        LeafReaderContext leaf = index.reader.leaves().get(0);

        scorer(counting, leaf).score(new Collecting(collected, null), leaf.reader().getLiveDocs(), 0, DocIdSetIterator.NO_MORE_DOCS);

        int live = 0;
        for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
            if (index.deleted[leaf.docBase + doc] == false) {
                live++;
            }
        }
        assertThat(collected.size(), equalTo(live));
        assertThat(counting.seen, equalTo(live));
        assertThat(live, greaterThan(0));
    }

    private BulkScorer scorer(PassStage stage, LeafReaderContext leaf) throws IOException {
        SourcePassQuery query = new SourcePassQuery(() -> SourcePass.of(stage), randomFrom(37, 64, 128, 4096), "competitive");
        Weight weight = query.createWeight(index.searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
        return weight.scorerSupplier(leaf).bulkScorer();
    }

    private TreeSet<Integer> randomDocs(int from, int to) {
        TreeSet<Integer> docs = new TreeSet<>();
        for (int doc = from; doc < to; doc++) {
            if (randomInt(3) == 0) {
                docs.add(doc);
            }
        }
        return docs;
    }

    private static TreeSet<Integer> docsInPlay(Batch batch) {
        TreeSet<Integer> docs = new TreeSet<>();
        for (int doc : batch.selection().docs()) {
            docs.add(doc);
        }
        return docs;
    }

    private static DocIdSetIterator iteratorOver(TreeSet<Integer> docs) {
        int[] sorted = docs.stream().mapToInt(Integer::intValue).toArray();
        return new DocIdSetIterator() {
            private int index = -1;

            @Override
            public int docID() {
                return index < 0 ? -1 : index >= sorted.length ? NO_MORE_DOCS : sorted[index];
            }

            @Override
            public int nextDoc() {
                index++;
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

    /** Keeps every doc and counts the docs it is shown. */
    private static final class Counting implements PassStage {
        int seen;

        @Override
        public void run(Batch batch) {
            seen += batch.selection().count();
        }

        @Override
        public void close() {}
    }

    private static final class Collecting implements LeafCollector {
        private final List<Integer> collected;
        private final DocIdSetIterator competitive;

        Collecting(List<Integer> collected, DocIdSetIterator competitive) {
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
