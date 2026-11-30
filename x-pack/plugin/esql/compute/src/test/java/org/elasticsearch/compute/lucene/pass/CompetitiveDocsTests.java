/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.PassStage;
import org.elasticsearch.compute.pass.SourcePass;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.List;
import java.util.TreeSet;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The collector of the source operator can tell the pass which docs are still competitive, from the minimum competitive bound a top N
 * publishes. A pass must then neither evaluate nor load nor emit the docs outside that iterator, and must emit exactly the docs its
 * stages keep among the competitive ones.
 */
public class CompetitiveDocsTests extends ComputeTestCase {
    private final CompetitiveDocs competitiveDocs = new CompetitiveDocs();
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
            competitiveDocs.restrict(batch, iteratorOver(competitive));

            assertThat(docsInPlay(batch), equalTo(competitive));
        }
    }

    public void testAnIteratorPastTheWindowLeavesNothingInPlay() throws IOException {
        try (Batch batch = new Batch(256, new SourcePassFixture.Columns(factory))) {
            batch.reset(new DocWindow(index.reader.leaves().get(0), 0, 100), null);
            competitiveDocs.restrict(batch, iteratorOver(new TreeSet<>(List.of(150, 200))));

            assertThat(batch.selection().isEmpty(), is(true));
        }
    }

    public void testAnIteratorBehindTheWindowIsAdvancedToIt() throws IOException {
        try (Batch batch = new Batch(256, new SourcePassFixture.Columns(factory))) {
            TreeSet<Integer> competitive = new TreeSet<>(List.of(3, 40, 120, 130, 400));
            DocIdSetIterator iterator = iteratorOver(competitive);
            batch.reset(new DocWindow(index.reader.leaves().get(0), 100, 200), null);
            competitiveDocs.restrict(batch, iterator);

            assertThat(docsInPlay(batch), equalTo(new TreeSet<>(List.of(120, 130))));
        }
    }

    public void testTheDocsOutsideTheIteratorAreNotLoadedByAStage() throws IOException {
        SourcePassFixture.Columns columns = new SourcePassFixture.Columns(factory);
        try (Batch batch = new Batch(256, columns)) {
            TreeSet<Integer> competitive = randomDocs(0, 200);
            batch.reset(new DocWindow(index.reader.leaves().get(0), 0, 200), null);
            competitiveDocs.restrict(batch, iteratorOver(competitive));
            if (batch.selection().isEmpty() == false) {
                batch.column("price").close();
            }

            assertThat(new TreeSet<>(columns.loaded), equalTo(competitive));
        }
    }

    public void testThePassOnlyEvaluatesAndCollectsTheCompetitiveLiveDocs() throws IOException {
        for (LeafReaderContext leaf : index.reader.leaves()) {
            TreeSet<Integer> competitive = randomDocs(0, leaf.reader().maxDoc());
            Counting counting = new Counting();
            TreeSet<Integer> collected = new TreeSet<>();
            run(leaf, counting, iteratorOver(competitive), collected);

            TreeSet<Integer> expected = new TreeSet<>();
            for (int doc : competitive) {
                if (index.deleted[leaf.docBase + doc] == false) {
                    expected.add(doc);
                }
            }
            assertThat(collected, equalTo(expected));
            assertThat(counting.seen, equalTo(expected.size()));
        }
    }

    public void testAnExhaustedIteratorEndsTheRun() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        Counting counting = new Counting();

        int next = run(leaf, counting, iteratorOver(new TreeSet<>(List.of(1, 2, 3))), new TreeSet<>());

        assertThat(next, equalTo(DocIdSetIterator.NO_MORE_DOCS));
        assertThat(counting.windows, lessThanOrEqualTo(1));
    }

    public void testWithoutAnIteratorEveryLiveDocIsEvaluated() throws IOException {
        int live = 0;
        for (LeafReaderContext leaf : index.reader.leaves()) {
            Counting counting = new Counting();
            TreeSet<Integer> collected = new TreeSet<>();
            run(leaf, counting, null, collected);
            assertThat(counting.seen, equalTo(collected.size()));
            live += collected.size();
        }
        assertThat(live, equalTo(index.expected(doc -> true).size()));
        assertThat(live, greaterThan(0));
    }

    private int run(LeafReaderContext leaf, PassStage stage, DocIdSetIterator competitive, TreeSet<Integer> collected) throws IOException {
        Weight weight = index.searcher.createWeight(index.searcher.rewrite(Queries.ALL_DOCS_INSTANCE), ScoreMode.COMPLETE_NO_SCORES, 1f);
        try (PassBatches batches = new PassBatches(weight, SourcePass.of(stage), randomFrom(37, 64, 128, 4096))) {
            batches.prepare(leaf);
            return batches.run(leaf, leaf.reader().getLiveDocs(), 0, DocIdSetIterator.NO_MORE_DOCS, competitive, (passing, carried) -> {
                for (int doc : passing.docs()) {
                    collected.add(doc);
                }
                return true;
            });
        }
    }

    /** Keeps every doc and counts the docs and the windows it is shown. */
    private static final class Counting implements PassStage {
        int seen;
        int windows;

        @Override
        public void run(Batch batch) {
            windows++;
            seen += batch.selection().count();
        }

        @Override
        public void close() {}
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

}
