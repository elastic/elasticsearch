/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.FilterScorer;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BitSet;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.not;

/**
 * Checks that a {@link LeafChunkScorer}, which keeps its scorer and offsets between the parents of a segment, returns for every parent
 * exactly what the static {@code extractOffsetAndScores} returns, whatever order the parents come in, and that it does keep that state.
 */
public class LeafChunkScorerTests extends ChunkScoringTestCase {
    /** A document without the field, so a parent without chunks. */
    private static final BytesReference NO_CHUNKS = new BytesArray("{}");

    private final boolean useLegacyFormat;

    public LeafChunkScorerTests(boolean useLegacyFormat) {
        this.useLegacyFormat = useLegacyFormat;
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        return List.of(new Object[] { true }, new Object[] { false });
    }

    public void testDenseVector() throws IOException {
        assertMatchesStaticInEveryOrder(SEMANTIC_FIELD_E5, denseFixtureResults());
    }

    public void testDenseVectorWithDiskBBQ() throws IOException {
        assertMatchesStaticInEveryOrder(SEMANTIC_FIELD_E5_DISK_BBQ, denseFixtureResults());
    }

    public void testSparseVector() throws IOException {
        assertMatchesStaticInEveryOrder(SEMANTIC_FIELD_ELSER, sparseFixtureResults());
    }

    /**
     * Three segments of sample documents and parents without chunks. Positions 1 and 4 hold the parents without chunks; deleting
     * them, then the sample documents after them at 2 and 5, puts both kinds of block between live parents, so the scorer has to step
     * over chunks it was not asked for.
     */
    private void assertMatchesStaticInEveryOrder(String fieldName, InferenceResults results) throws IOException {
        var mapperService = createDefaultMapperService(useLegacyFormat);
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        BytesReference sample = readSampleDoc(useLegacyFormat);
        List<List<BytesReference>> segments = List.of(
            List.of(sample, NO_CHUNKS, sample),
            List.of(sample),
            List.of(NO_CHUNKS, sample, sample, sample)
        );
        for (Set<Integer> deleted : List.of(Set.of(1, 4), Set.of(2, 5))) {
            withSegments(mapperService, segments, deleted, indexed -> {
                List<Query> leafQueries = dslLeafQueries(indexed.context(), fieldType, results);
                assertThat(leafQueries, not(empty()));
                ParentDoc first = indexed.parents().getFirst();
                assertThat(
                    "the sample document's chunks are scored",
                    newLeafChunkScorer(indexed, fieldType, leafQueries, first.leaf()).scores(first.localDocId()),
                    not(empty())
                );

                assertLeafScorerMatchesStaticInEveryOrder(indexed, fieldType, leafQueries, indexed.parents());
            });
        }
    }

    /** The query ES|QL scores chunks with, built from the shard's reader. */
    private static Query builtQuery(IndexedDocs indexed, SemanticFieldType fieldType, InferenceResults results) throws IOException {
        Query built = ChunkScoringQueries.build(fieldType, results, indexed.searcher().getIndexReader());
        assertNotNull("the field has embeddings to score", built);
        return built;
    }

    /**
     * Equal results can't show that the state is kept. A repeated parent gets the very list it got before, parents read in increasing
     * order build one scorer for the whole segment, and each step back builds another.
     */
    public void testRepeatedDocumentIsNotScoredAgain() throws IOException {
        var mapperService = createDefaultMapperService(useLegacyFormat);
        SemanticFieldType fieldType = semanticFieldType(mapperService, SEMANTIC_FIELD_E5);
        withIndexedDocs(mapperService, readSampleDoc(useLegacyFormat), 3, indexed -> {
            List<Query> leafQueries = dslLeafQueries(indexed.context(), fieldType, denseFixtureResults());
            List<ParentDoc> parents = indexed.parents();
            LeafReaderContext leaf = parents.getFirst().leaf();

            LeafChunkScorer forward = newLeafChunkScorer(indexed, fieldType, leafQueries, leaf);
            assertThat("nothing is built before the first document", forward.scorersBuilt(), equalTo(0));
            ParentDoc previous = null;
            List<OffsetAndScore> previousScores = null;
            for (ParentDoc parent : withRepeats(parents)) {
                List<OffsetAndScore> scores = forward.scores(parent.localDocId());
                assertThat(scores, not(empty()));
                if (parent.equals(previous)) {
                    assertSame(previousScores, scores);
                }
                previous = parent;
                previousScores = scores;
            }
            int last = parents.getLast().localDocId();
            assertSame(forward.scores(last), forward.scores(last));
            assertThat("one scorer walks the segment's chunks once", forward.scorersBuilt(), equalTo(1));

            LeafChunkScorer backward = newLeafChunkScorer(indexed, fieldType, leafQueries, leaf);
            for (ParentDoc parent : parents.reversed()) {
                assertThat(backward.scores(parent.localDocId()), not(empty()));
            }
            assertThat("every earlier document builds the scorer again", backward.scorersBuilt(), equalTo(parents.size()));
        });
    }

    /**
     * A segment where no parent has chunks: the scorer finds no chunk to score, or no offsets, and gives every parent no chunks in
     * every order, as the static helper does. The index has another segment with chunks, so the query matches some.
     */
    public void testSegmentWithoutChunks() throws IOException {
        var mapperService = createDefaultMapperService(useLegacyFormat);
        SemanticFieldType fieldType = semanticFieldType(mapperService, SEMANTIC_FIELD_E5);
        List<List<BytesReference>> segments = List.of(List.of(NO_CHUNKS, NO_CHUNKS, NO_CHUNKS), List.of(readSampleDoc(useLegacyFormat)));
        withSegments(mapperService, segments, indexed -> {
            List<Query> leafQueries = dslLeafQueries(indexed.context(), fieldType, denseFixtureResults());
            assertThat(leafQueries, not(empty()));
            List<ParentDoc> withoutChunks = indexed.parents().subList(0, 3);
            assertLeafScorerMatchesStaticInEveryOrder(indexed, fieldType, leafQueries, withoutChunks);
            LeafChunkScorer scorer = newLeafChunkScorer(indexed, fieldType, leafQueries, withoutChunks.getFirst().leaf());
            for (ParentDoc parent : shuffledWithRepeats(withoutChunks)) {
                assertThat(scorer.scores(parent.localDocId()), empty());
            }
        });
    }

    /** A result is also what the scorer returns for the same parent again, so a caller can't change it, and has to sort a copy. */
    public void testResultsAreUnmodifiable() throws IOException {
        var mapperService = createDefaultMapperService(useLegacyFormat);
        SemanticFieldType fieldType = semanticFieldType(mapperService, SEMANTIC_FIELD_ELSER);
        withIndexedDocs(mapperService, readSampleDoc(useLegacyFormat), 1, indexed -> {
            List<Query> leafQueries = dslLeafQueries(indexed.context(), fieldType, sparseFixtureResults());
            ParentDoc parent = indexed.parents().getFirst();
            List<OffsetAndScore> scores = newLeafChunkScorer(indexed, fieldType, leafQueries, parent.leaf()).scores(parent.localDocId());
            assertThat(scores, not(empty()));
            expectThrows(UnsupportedOperationException.class, () -> scores.sort(Comparator.comparingDouble(OffsetAndScore::score)));
            expectThrows(UnsupportedOperationException.class, () -> scores.add(scores.getFirst()));
        });
    }

    /**
     * A call that fails on the second chunk of a parent leaves the scorer and the offsets inside that parent. Whatever comes next, the
     * same parent, the one before it, an earlier one or a later one, and the parents after that, gets what the static helper returns,
     * because the failure dropped that state.
     */
    public void testFailureInsideADocumentIsNotCarriedOver() throws IOException {
        var mapperService = createDefaultMapperService(useLegacyFormat);
        SemanticFieldType fieldType = semanticFieldType(mapperService, SEMANTIC_FIELD_E5);
        withIndexedDocs(mapperService, readSampleDoc(useLegacyFormat), 4, indexed -> {
            List<ParentDoc> parents = indexed.parents();
            LeafReaderContext leaf = parents.getFirst().leaf();
            Query built = builtQuery(indexed, fieldType, denseFixtureResults());
            BitSet parentBitSet = indexed.context().bitsetFilter(fieldType.getChunksField().parentTypeFilter()).getBitSet(leaf);
            List<List<OffsetAndScore>> expected = new ArrayList<>();
            for (ParentDoc parent : parents) {
                expected.add(
                    SemanticTextChunkUtils.extractOffsetAndScores(
                        parentBitSet,
                        indexed.context().indexVersionCreated(),
                        leaf.reader(),
                        fieldType,
                        parent.localDocId(),
                        List.of(built)
                    )
                );
            }
            assertThat("the failure comes after the first chunk", expected.get(2).size(), greaterThanOrEqualTo(2));

            AtomicInteger scoresBeforeFailure = new AtomicInteger(-1);
            for (int next : new int[] { 2, 1, 0, 3 }) {
                var scorer = newLeafChunkScorer(indexed, fieldType, List.of(new FailingScoreQuery(built, scoresBeforeFailure)), leaf);
                assertThat(scorer.scores(parents.get(1).localDocId()), equalTo(expected.get(1)));
                scoresBeforeFailure.set(1);
                expectThrows(IOException.class, () -> scorer.scores(parents.get(2).localDocId()));
                assertThat("the second chunk failed", scoresBeforeFailure.get(), equalTo(-1));
                for (int p = next; p < parents.size(); p++) {
                    assertThat("parent " + p + " after the failure", scorer.scores(parents.get(p).localDocId()), equalTo(expected.get(p)));
                }
            }
        });
    }

    /**
     * Wraps a scoring query so that its scorer throws once, as an I/O error would, after {@code scoresBeforeFailure} more scores. The
     * count is negative while no failure is due, and the failure sets it back to -1. Nothing in a test index makes a scorer fail half
     * way through a parent, hence the wrapper.
     */
    private static final class FailingScoreQuery extends Query {
        private final Query scoring;
        private final AtomicInteger scoresBeforeFailure;

        FailingScoreQuery(Query scoring, AtomicInteger scoresBeforeFailure) {
            this.scoring = scoring;
            this.scoresBeforeFailure = scoresBeforeFailure;
        }

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
            return new FilterWeight(this, searcher.createWeight(scoring, scoreMode, boost)) {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                    ScorerSupplier supplier = in.scorerSupplier(context);
                    return supplier == null ? null : new ScorerSupplier() {
                        @Override
                        public Scorer get(long leadCost) throws IOException {
                            return new FilterScorer(supplier.get(leadCost)) {
                                @Override
                                public float score() throws IOException {
                                    if (scoresBeforeFailure.get() >= 0 && scoresBeforeFailure.getAndDecrement() == 0) {
                                        throw new IOException("failing on document [" + docID() + "]");
                                    }
                                    return in.score();
                                }

                                @Override
                                public float getMaxScore(int upTo) throws IOException {
                                    return in.getMaxScore(upTo);
                                }
                            };
                        }

                        @Override
                        public long cost() {
                            return supplier.cost();
                        }
                    };
                }

                @Override
                public boolean isCacheable(LeafReaderContext ctx) {
                    return false;
                }
            };
        }

        @Override
        public void visit(QueryVisitor visitor) {
            scoring.visit(visitor.getSubVisitor(BooleanClause.Occur.MUST, this));
        }

        @Override
        public String toString(String field) {
            return "failing(" + scoring.toString(field) + ")";
        }

        @Override
        public boolean equals(Object obj) {
            return this == obj;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(this);
        }
    }
}
