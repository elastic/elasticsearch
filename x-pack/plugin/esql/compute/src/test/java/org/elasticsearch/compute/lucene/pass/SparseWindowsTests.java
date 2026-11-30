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
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.pass.AndStage;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.PassStage;
import org.elasticsearch.compute.pass.SourcePass;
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
 * evaluated or collected.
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
        List<Integer> collected = collect(nativeQuery(matching), new RootCounter(new AndStage(), windows), 37);

        assertThat(new TreeSet<>(collected), equalTo(liveMatches(matching)));
        assertThat(windows.runs, lessThanOrEqualTo(matching.size()));
    }

    public void testAnAndSkipsToTheFurthestOfItsNativeLeaves() throws IOException {
        TreeSet<Integer> first = matchingDocs(between(2, 8));
        TreeSet<Integer> second = new TreeSet<>(first);
        second.removeIf(doc -> randomBoolean());
        second.add(between(0, index.category.length - 1));
        WindowCounter windows = new WindowCounter();
        List<Integer> collected = collect(both(nativeQuery(first), nativeQuery(second)), new RootCounter(new AndStage(), windows), 64);

        TreeSet<Integer> both = new TreeSet<>(first);
        both.retainAll(second);
        assertThat(new TreeSet<>(collected), equalTo(liveMatches(both)));
        assertThat(windows.runs, lessThanOrEqualTo(first.size() + second.size()));
    }

    public void testAnExpressionAloneRunsEveryWindow() throws IOException {
        WindowCounter windows = new WindowCounter();
        collect(Queries.ALL_DOCS_INSTANCE, windows, 100);

        int expectedWindows = 0;
        for (LeafReaderContext leaf : index.reader.leaves()) {
            expectedWindows += (leaf.reader().maxDoc() + 99) / 100;
        }
        assertThat(windows.runs, equalTo(expectedWindows));
    }

    private List<Integer> collect(Query query, PassStage root, int windowSize) throws IOException {
        Weight weight = index.searcher.createWeight(index.searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1f);
        List<Integer> collected = new ArrayList<>();
        for (LeafReaderContext leaf : index.reader.leaves()) {
            try (PassBatches batches = new PassBatches(weight, SourcePass.of(root), windowSize)) {
                batches.prepare(leaf);
                batches.run(leaf, leaf.reader().getLiveDocs(), 0, leaf.reader().maxDoc(), null, (passing, carried) -> {
                    for (int doc : passing.docs()) {
                        collected.add(leaf.docBase + doc);
                    }
                    return true;
                });
            }
        }
        return collected;
    }

    private static Query both(Query first, Query second) {
        return new BooleanQuery.Builder().add(first, BooleanClause.Occur.FILTER).add(second, BooleanClause.Occur.FILTER).build();
    }

    private static Query nativeQuery(TreeSet<Integer> globalDocs) {
        BooleanQuery.Builder query = new BooleanQuery.Builder();
        for (int doc : globalDocs) {
            query.add(new TermQuery(new Term("id", Integer.toString(doc))), BooleanClause.Occur.SHOULD);
        }
        return query.build();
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

    /** Delegates to {@code inner}, and counts the windows the pass runs the whole root on, whether or not a doc is left in them. */
    private static final class RootCounter implements SegmentStage {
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
            return SegmentStages.nextCandidate(inner, leaf, from);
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
}
