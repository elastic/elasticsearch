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
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasable;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

/**
 * A {@link SourcePassQuery} weight is shared by every driver reading a shard, but the tree of a scorer needs the
 * {@link DriverContext} of the driver that builds it. The driver binds a {@link SourcePassScope} while it builds its bulk
 * scorers, and closing the scope closes the trees that driver built and no one else's.
 */
public class SourcePassScopeTests extends ComputeTestCase {
    private SourcePassFixture index;
    private List<DriverContext> seen;
    private List<Tree> trees;
    private Weight weight;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        seen = new ArrayList<>();
        trees = new ArrayList<>();
        SourcePassQuery query = new SourcePassQuery(context -> {
            seen.add(context);
            Tree tree = new Tree();
            trees.add(tree);
            return tree;
        }, 64, "scoped");
        weight = query.createWeight(index.searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testATreeIsBuiltWithTheDriverContextOfTheBoundScope() throws IOException {
        DriverContext driver = newContext();
        try (SourcePassScope scope = new SourcePassScope(driver); Releasable bound = scope.bind()) {
            weight.bulkScorer(leaf(0));
        }

        assertThat(seen.size(), equalTo(1));
        assertThat(seen.get(0), sameInstance(driver));
    }

    public void testTwoScopesOnOneWeightEachBuildWithTheirOwnContext() throws IOException {
        DriverContext first = newContext();
        DriverContext second = newContext();
        try (SourcePassScope scope = new SourcePassScope(first); Releasable bound = scope.bind()) {
            weight.bulkScorer(leaf(0));
        }
        try (SourcePassScope scope = new SourcePassScope(second); Releasable bound = scope.bind()) {
            weight.bulkScorer(leaf(0));
        }

        assertThat(seen.size(), equalTo(2));
        assertThat(seen.get(0), sameInstance(first));
        assertThat(seen.get(1), sameInstance(second));
    }

    public void testBuildingATreeWithoutABoundScopeFails() {
        IllegalStateException failure = expectThrows(IllegalStateException.class, () -> weight.bulkScorer(leaf(0)));

        assertThat(failure.getMessage(), equalTo("a source pass tree needs the driver that builds it, but no scope is bound"));
        assertThat(trees.size(), equalTo(0));
    }

    public void testTheBindingEndsWhenItsReleasableCloses() throws IOException {
        try (SourcePassScope scope = new SourcePassScope(newContext())) {
            try (Releasable bound = scope.bind()) {
                weight.bulkScorer(leaf(0));
            }
            expectThrows(IllegalStateException.class, () -> weight.bulkScorer(leaf(1)));
        }
    }

    public void testANestedBindingIsRestoredWhenItEnds() throws IOException {
        DriverContext outer = newContext();
        DriverContext inner = newContext();
        try (SourcePassScope outerScope = new SourcePassScope(outer); SourcePassScope innerScope = new SourcePassScope(inner)) {
            try (Releasable outerBound = outerScope.bind()) {
                try (Releasable innerBound = innerScope.bind()) {
                    weight.bulkScorer(leaf(0));
                }
                weight.bulkScorer(leaf(1));
            }
        }

        assertThat(seen, contains(sameInstance(inner), sameInstance(outer)));
    }

    public void testClosingAScopeClosesOnlyTheTreesItBuilt() throws IOException {
        SourcePassScope first = new SourcePassScope(newContext());
        SourcePassScope second = new SourcePassScope(newContext());
        try (Releasable bound = first.bind()) {
            weight.bulkScorer(leaf(0));
        }
        try (Releasable bound = second.bind()) {
            weight.bulkScorer(leaf(1));
        }

        first.close();
        assertThat(closes(), equalTo(List.of(1, 0)));
        first.close();
        assertThat(closes(), equalTo(List.of(1, 0)));
        second.close();
        assertThat(closes(), equalTo(List.of(1, 1)));
    }

    public void testAScopeDoesNotCloseAnExhaustedTreeAgain() throws IOException {
        SourcePassScope scope = new SourcePassScope(newContext());
        BulkScorer scorer;
        try (Releasable bound = scope.bind()) {
            scorer = weight.bulkScorer(leaf(0));
        }
        scorer.score(new Ignoring(), null, 0, DocIdSetIterator.NO_MORE_DOCS);
        assertThat(closes(), equalTo(List.of(1)));

        scope.close();

        assertThat(closes(), equalTo(List.of(1)));
    }

    private DriverContext newContext() {
        return new DriverContext(nonBreakingBigArrays(), blockFactory(), null);
    }

    private LeafReaderContext leaf(int ordinal) {
        return index.reader.leaves().get(ordinal);
    }

    private List<Integer> closes() {
        return trees.stream().map(tree -> tree.closes).toList();
    }

    private static final class Tree implements PassStage {
        int closes;

        @Override
        public void filter(DocWindow window, FixedBitSet inPlay) {}

        @Override
        public void close() {
            closes++;
        }
    }

    private static final class Ignoring implements LeafCollector {
        @Override
        public void setScorer(Scorable scorer) {}

        @Override
        public void collect(int doc) {}
    }
}
