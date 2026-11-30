/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.elasticsearch.compute.pass.AndStage;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.PassStage;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;

public class SegmentStagesTests extends ESTestCase {
    public void testPrepareReachesTheSegmentStagesNestedInAnds() throws IOException {
        try (SourcePassFixture index = new SourcePassFixture()) {
            LeafReaderContext leaf = index.reader.leaves().get(0);
            List<String> prepared = new ArrayList<>();
            PassStage plain = batch -> {};

            SegmentStages.prepare(
                new AndStage(segment("a", 0, prepared), new AndStage(segment("b", 0, prepared), plain), segment("c", 0, prepared)),
                leaf
            );

            assertThat(prepared, contains("a", "b", "c"));
        }
    }

    public void testAStageThatIsNotASegmentStageIsLeftAlone() throws IOException {
        try (SourcePassFixture index = new SourcePassFixture()) {
            LeafReaderContext leaf = index.reader.leaves().get(0);
            PassStage plain = batch -> {};

            SegmentStages.prepare(plain, leaf);

            assertThat(SegmentStages.nextCandidate(plain, leaf, 7), is(7));
        }
    }

    public void testNextCandidateIsTheFurthestOfTheSegmentStages() throws IOException {
        try (SourcePassFixture index = new SourcePassFixture()) {
            LeafReaderContext leaf = index.reader.leaves().get(0);
            PassStage plain = batch -> {};

            int candidate = SegmentStages.nextCandidate(
                new AndStage(segment("a", 15, null), new AndStage(segment("b", 30, null), plain), segment("c", 20, null)),
                leaf,
                10
            );

            assertThat(candidate, is(40));
        }
    }

    public void testNextCandidateCanSayTheLeafHasNoMoreCandidates() throws IOException {
        try (SourcePassFixture index = new SourcePassFixture()) {
            LeafReaderContext leaf = index.reader.leaves().get(0);

            int candidate = SegmentStages.nextCandidate(new AndStage(segment("a", 15, null), new SegmentStage() {
                @Override
                public int nextCandidate(LeafReaderContext ignored, int from) {
                    return DocIdSetIterator.NO_MORE_DOCS;
                }

                @Override
                public void run(Batch batch) {}
            }), leaf, 10);

            assertThat(candidate, is(DocIdSetIterator.NO_MORE_DOCS));
        }
    }

    public void testAnAndWithoutChildrenHasNoCandidateBeyondFrom() throws IOException {
        try (SourcePassFixture index = new SourcePassFixture()) {
            assertThat(SegmentStages.nextCandidate(new AndStage(), index.reader.leaves().get(0), 12), is(12));
        }
    }

    private static SegmentStage segment(String name, int skip, List<String> prepared) {
        return new SegmentStage() {
            @Override
            public void prepare(LeafReaderContext leaf) {
                if (prepared != null) {
                    prepared.add(name);
                }
            }

            @Override
            public int nextCandidate(LeafReaderContext leaf, int from) {
                return from + skip;
            }

            @Override
            public void run(Batch batch) {}
        };
    }
}
