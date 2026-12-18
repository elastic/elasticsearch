/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/** The parts of {@link OrStage} that need no segment to read: what it passes on to its branches and how it closes them. */
public class OrStageTests extends ComputeTestCase {
    private SourcePassFixture index;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testEveryBranchIsPreparedForTheSegment() throws IOException {
        List<Recording> branches = List.of(new Recording(10), new Recording(20), new Recording(30));
        try (OrStage or = new OrStage(branches.toArray(Recording[]::new))) {
            or.prepare(index.reader.leaves().get(0));
        }
        for (Recording branch : branches) {
            assertThat(branch.prepared.get(), equalTo(1));
        }
    }

    public void testTheNextCandidateIsTheNearestOfTheBranches() throws IOException {
        try (OrStage or = new OrStage(new Recording(50), new Recording(20), new Recording(70))) {
            assertThat(or.nextCandidate(index.reader.leaves().get(0), 0), equalTo(20));
        }
    }

    public void testAnOrWithNoCandidateInAnyBranchHasNone() throws IOException {
        try (OrStage or = new OrStage(new Recording(DocIdSetIterator.NO_MORE_DOCS), new Recording(DocIdSetIterator.NO_MORE_DOCS))) {
            assertThat(or.nextCandidate(index.reader.leaves().get(0), 0), equalTo(DocIdSetIterator.NO_MORE_DOCS));
        }
    }

    public void testEveryBranchIsClosedOnce() {
        List<Recording> branches = new ArrayList<>(List.of(new Recording(1), new Recording(2)));
        new OrStage(branches.toArray(Recording[]::new)).close();
        for (Recording branch : branches) {
            assertThat(branch.closed.get(), is(1));
        }
    }

    private static final class Recording implements PassStage {
        private final int candidate;
        final AtomicInteger prepared = new AtomicInteger();
        final AtomicInteger closed = new AtomicInteger();

        Recording(int candidate) {
            this.candidate = candidate;
        }

        @Override
        public void run(Batch batch) {}

        @Override
        public void prepare(LeafReaderContext leaf) {
            prepared.incrementAndGet();
        }

        @Override
        public int nextCandidate(LeafReaderContext leaf, int from) {
            return candidate;
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }
}
