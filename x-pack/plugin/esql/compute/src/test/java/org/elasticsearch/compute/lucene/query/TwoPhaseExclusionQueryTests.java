/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.FilterDocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.search.AssertingIndexSearcher;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.lucene.queries.BinaryDocValuesQueries;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class TwoPhaseExclusionQueryTests extends ESTestCase {

    /**
     * Whatever the clauses are - sparse or dense, confirmed per document or not, leading or excluded - the weight matches the
     * documents that Lucene's weight for the query matches, and counts and explains them alike.
     */
    public void testMatchesLikeLucene() throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            final int numDocs = between(200, 600);
            for (int i = 0; i < numDocs; i++) {
                final Document doc = new Document();
                doc.add(new StringField("often", randomInt(9) == 0 ? "no" : "yes", Field.Store.NO));
                doc.add(new StringField("seldom", randomInt(19) == 0 ? "yes" : "no", Field.Store.NO));
                doc.add(new IntPoint("point", randomInt(100)));
                doc.add(new SortedNumericDocValuesField("number", randomInt(100)));
                if (randomInt(9) != 0) {
                    doc.add(new BinaryDocValuesField("phrase", new BytesRef(randomInt(3) == 0 ? "hello " + i : "")));
                }
                doc.add(new BinaryDocValuesField("title", new BytesRef(randomInt(3) == 0 ? "Google news " + i : "other " + i)));
                doc.add(
                    new BinaryDocValuesField("url", new BytesRef((randomBoolean() ? "https://maps.google.com/" : "https://es.org/") + i))
                );
                writer.addDocument(doc);
            }
            if (randomBoolean()) {
                writer.deleteDocuments(new Term("seldom", "yes"));
            }
            if (randomBoolean()) {
                writer.forceMerge(1);
            }
            try (IndexReader reader = writer.getReader()) {
                final IndexSearcher lucene = new IndexSearcher(reader);
                // asserts that this weight scores its clauses within their contracts
                final IndexSearcher asserting = new AssertingIndexSearcher(random(), reader);
                final BinaryDocValuesQueries binary = BinaryDocValuesQueries.forFormat(BinaryDocValuesFormat.SEPARATE_COUNT);
                int specialized = 0;
                for (int iter = 0; iter < 50; iter++) {
                    final List<Query> clauses = new ArrayList<>(
                        List.of(
                            new TermQuery(new Term("often", "yes")),
                            new TermQuery(new Term("often", "no")),
                            new TermQuery(new Term("seldom", "yes")),
                            IntPoint.newRangeQuery("point", 10, 90),
                            IntPoint.newRangeQuery("point", 40, 45),
                            // confirmed per document, with a candidate in every document
                            SortedNumericDocValuesField.newSlowRangeQuery("number", 20, 80),
                            SortedNumericDocValuesField.newSlowRangeQuery("number", 50, 55),
                            new Confirming("thirds", randomFrom(1f, 10f, 100f), doc -> doc % 3 == 0),
                            new Confirming("most", randomFrom(1f, 10f, 100f), doc -> doc % 10 != 0),
                            // confirmed per document, with a candidate in the documents that hold a value
                            binary.term("phrase", new BytesRef("")),
                            binary.wildcard("title", "*Google*", false, null),
                            binary.wildcard("url", "*.google.*", false, null),
                            new FieldExistsQuery("phrase"),
                            new FieldExistsQuery("number"),
                            MatchAllDocsQuery.INSTANCE
                        )
                    );
                    final BooleanQuery.Builder builder = new BooleanQuery.Builder();
                    for (int i = between(2, 4); i > 0; i--) {
                        builder.add(
                            clauses.remove(between(0, clauses.size() - 1)),
                            randomFrom(BooleanClause.Occur.FILTER, BooleanClause.Occur.MUST)
                        );
                    }
                    for (int i = between(1, 3); i > 0; i--) {
                        builder.add(clauses.remove(between(0, clauses.size() - 1)), BooleanClause.Occur.MUST_NOT);
                    }
                    final Query query = lucene.rewrite(builder.build());
                    final ScoreMode scoreMode = randomFrom(ScoreMode.COMPLETE_NO_SCORES, ScoreMode.TOP_DOCS);
                    final Weight expected = query.createWeight(lucene, scoreMode, 1f);
                    final Weight actual = TwoPhaseExclusionQuery.wrap(query).createWeight(asserting, scoreMode, 1f);
                    if (actual instanceof TwoPhaseExclusionQuery.ExclusionWeight) {
                        specialized++;
                    }
                    for (LeafReaderContext leaf : reader.leaves()) {
                        final int maxDoc = leaf.reader().maxDoc();
                        final BitSet matches = bulkScore(expected, leaf, maxDoc);
                        assertThat(query + " in bulk", bulkScore(actual, leaf, maxDoc), equalTo(matches));
                        assertThat(query + " in windows", bulkScore(actual, leaf, between(1, 50)), equalTo(matches));
                        assertThat(query + " by scorer", score(actual, leaf), equalTo(matches));
                        assertThat(query + " count", actual.count(leaf), equalTo(expected.count(leaf)));
                        assertThat(query + " cacheable", actual.isCacheable(leaf), equalTo(expected.isCacheable(leaf)));
                        final int doc = between(0, maxDoc - 1);
                        assertThat(query + " matches", actual.matches(leaf, doc) != null, equalTo(expected.matches(leaf, doc) != null));
                        // explained by weights of the plain searcher: explaining reads a score, which the asserting one refuses to give
                        // a query that is not scored
                        final Weight explaining = TwoPhaseExclusionQuery.wrap(query).createWeight(lucene, scoreMode, 1f);
                        assertThat(
                            query + " explain",
                            explaining.explain(leaf, doc).isMatch(),
                            equalTo(expected.explain(leaf, doc).isMatch())
                        );
                    }
                }
                assertThat(specialized, greaterThan(0));
            }
        }
    }

    /**
     * The operators score such a filter this way: an exclusion that has a candidate in every document doesn't lead, and what there is
     * to confirm runs cheapest first, with a required clause ahead of an exclusion that costs the same.
     */
    public void testOperatorsConfirmCheapestFirst() throws IOException {
        final int numDocs = 200;
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            for (int i = 0; i < numDocs; i++) {
                writer.addDocument(new Document());
            }
            writer.forceMerge(1);
            try (IndexReader reader = writer.getReader()) {
                final Confirming cheapExclusion = new Confirming("cheapExclusion", 2f, doc -> doc % 10 != 0);
                final Confirming required = new Confirming("required", 10f, doc -> doc % 50 == 0);
                final Confirming costlyExclusion = new Confirming("costlyExclusion", 10f, doc -> doc % 100 == 0);
                final Query query = new BooleanQuery.Builder().add(costlyExclusion, BooleanClause.Occur.MUST_NOT)
                    .add(new Iterated("everywhere", doc -> true), BooleanClause.Occur.FILTER)
                    .add(required, BooleanClause.Occur.FILTER)
                    .add(cheapExclusion, BooleanClause.Occur.MUST_NOT)
                    .build();

                final LuceneSliceQueue.PartitioningStrategy partitioning = randomFrom(
                    LuceneSliceQueue.PartitioningStrategy.SHARD,
                    LuceneSliceQueue.PartitioningStrategy.SEGMENT,
                    LuceneSliceQueue.PartitioningStrategy.DOC
                );
                final LuceneSlice slice = LuceneSliceQueue.create(
                    new IndexedByShardIdFromSingleton<>(new LuceneSourceOperatorTests.MockShardContext(reader, 0)),
                    ctx -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
                    DataPartitioning.AUTO,
                    (ctx, q) -> partitioning,
                    0,
                    1,
                    ctx -> ScoreMode.COMPLETE_NO_SCORES
                ).nextSlice(null);
                assertThat(slice.weight().getQuery(), equalTo(query));
                final LeafReaderContext leaf = slice.shardContext().searcher().getIndexReader().leaves().get(0);
                final BitSet matches = bulkScore(slice.weight(), leaf, randomBoolean() ? numDocs : between(1, 50));

                final BitSet expected = new BitSet();
                expected.set(50);
                expected.set(150);
                assertThat(matches, equalTo(expected));
                assertThat("every document", cheapExclusion.confirmations.get(), equalTo(numDocs));
                assertThat("the documents that the cheap exclusion lets through", required.confirmations.get(), equalTo(numDocs / 10));
                assertThat("the documents that the required clause matches", costlyExclusion.confirmations.get(), equalTo(numDocs / 50));
            }
        }
    }

    /**
     * Building a scorer can be most of the cost of a clause, so each clause's is built once per segment whichever way the weight
     * goes about scoring: with an exclusion to confirm on every document, one that is dense but needs no confirming, or a sparse one.
     */
    public void testBuildsEachScorerOnce() throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            for (int i = 0; i < 100; i++) {
                writer.addDocument(new Document());
            }
            writer.forceMerge(1);
            try (IndexReader reader = writer.getReader()) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                final LeafReaderContext leaf = reader.leaves().get(0);
                for (int iter = 0; iter < 20; iter++) {
                    final List<Counting> clauses = new ArrayList<>();
                    final BooleanQuery.Builder builder = new BooleanQuery.Builder();
                    for (int i = between(2, 3); i > 0; i--) {
                        final Counting clause = randomClause("required" + i);
                        clauses.add(clause);
                        builder.add(clause, BooleanClause.Occur.FILTER);
                    }
                    for (int i = between(1, 3); i > 0; i--) {
                        final Counting clause = randomClause("prohibited" + i);
                        clauses.add(clause);
                        builder.add(clause, BooleanClause.Occur.MUST_NOT);
                    }
                    final Weight weight = TwoPhaseExclusionQuery.wrap(builder.build())
                        .createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
                    assertThat(weight, instanceOf(TwoPhaseExclusionQuery.ExclusionWeight.class));
                    if (randomBoolean()) {
                        bulkScore(weight, leaf, between(1, 100));
                    } else {
                        score(weight, leaf);
                    }
                    for (Counting clause : clauses) {
                        assertThat(clause.toString(), clause.scorers.get(), equalTo(1));
                    }
                }
            }
        }
    }

    private Counting randomClause(String name) {
        final int modulo = between(1, 20);
        final IntPredicate docs = randomBoolean() ? doc -> doc % modulo == 0 : doc -> doc % modulo != 0;
        return randomBoolean() ? new Confirming(name, randomFrom(1f, 10f), docs) : new Iterated(name, docs);
    }

    /** Lucene scores every other query its own way: anything scored, optional, or with a single clause for the exclusion to follow. */
    public void testLeavesOtherQueriesToLucene() throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            writer.addDocument(new Document());
            try (IndexReader reader = writer.getReader()) {
                final IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null);
                final Query a = new TermQuery(new Term("field", "a"));
                final Query b = new TermQuery(new Term("field", "b"));
                final Query c = new TermQuery(new Term("field", "c"));
                final Query filter = new BooleanQuery.Builder().add(a, BooleanClause.Occur.FILTER)
                    .add(b, BooleanClause.Occur.MUST)
                    .add(c, BooleanClause.Occur.MUST_NOT)
                    .build();
                final Query wrapped = TwoPhaseExclusionQuery.wrap(filter);
                assertThat(wrapped, instanceOf(TwoPhaseExclusionQuery.class));
                assertThat(wrapped, equalTo(TwoPhaseExclusionQuery.wrap(filter)));
                assertThat(wrapped.toString(), equalTo(filter.toString()));
                final Weight weight = wrapped.createWeight(searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
                assertThat(weight, instanceOf(TwoPhaseExclusionQuery.ExclusionWeight.class));
                // the filter is the query that is cached, rendered and searched for ranges
                assertThat(weight.getQuery(), sameInstance(filter));
                assertThat(
                    wrapped.createWeight(searcher, ScoreMode.COMPLETE, 1f),
                    not(instanceOf(TwoPhaseExclusionQuery.ExclusionWeight.class))
                );
                // found through the wrappers of a query that isn't scored, which are kept
                final Query constantScore = TwoPhaseExclusionQuery.wrap(new ConstantScoreQuery(new BoostQuery(filter, 0f)));
                assertThat(constantScore, equalTo(new ConstantScoreQuery(new BoostQuery(wrapped, 0f))));
                assertThat(
                    searcher.createWeight(constantScore, ScoreMode.COMPLETE_NO_SCORES, 1f),
                    instanceOf(TwoPhaseExclusionQuery.ExclusionWeight.class)
                );
                for (Query other : List.of(
                    a,
                    new ConstantScoreQuery(a),
                    new BooleanQuery.Builder().add(a, BooleanClause.Occur.FILTER).add(c, BooleanClause.Occur.MUST_NOT).build(),
                    new BooleanQuery.Builder().add(a, BooleanClause.Occur.FILTER).add(b, BooleanClause.Occur.FILTER).build(),
                    new BooleanQuery.Builder().add(a, BooleanClause.Occur.FILTER)
                        .add(b, BooleanClause.Occur.FILTER)
                        .add(b, BooleanClause.Occur.SHOULD)
                        .add(c, BooleanClause.Occur.MUST_NOT)
                        .build()
                )) {
                    assertThat(TwoPhaseExclusionQuery.wrap(other), sameInstance(other));
                }
            }
        }
    }

    /** The live documents of {@code leaf} that {@code weight} matches, scored in bulk {@code window} documents at a time. */
    private static BitSet bulkScore(Weight weight, LeafReaderContext leaf, int window) throws IOException {
        final BitSet matches = new BitSet();
        final BulkScorer bulkScorer = weight.bulkScorer(leaf);
        if (bulkScorer == null) {
            return matches;
        }
        final LeafCollector collector = new LeafCollector() {
            @Override
            public void setScorer(Scorable scorer) {}

            @Override
            public void collect(int doc) {
                matches.set(doc);
            }
        };
        final Bits liveDocs = leaf.reader().getLiveDocs();
        final int maxDoc = leaf.reader().maxDoc();
        for (int min = 0; min < maxDoc;) {
            // a bulk scorer may say that its next match is further than it was asked to score
            min = Math.max(min + window, bulkScorer.score(collector, liveDocs, min, Math.min(min + window, maxDoc)));
        }
        return matches;
    }

    /** The live documents of {@code leaf} that {@code weight} matches, iterated by its scorer. */
    private static BitSet score(Weight weight, LeafReaderContext leaf) throws IOException {
        final BitSet matches = new BitSet();
        final Scorer scorer = weight.scorer(leaf);
        if (scorer == null) {
            return matches;
        }
        final Bits liveDocs = leaf.reader().getLiveDocs();
        final DocIdSetIterator iterator = scorer.iterator();
        for (int doc = iterator.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = iterator.nextDoc()) {
            if (liveDocs == null || liveDocs.get(doc)) {
                matches.set(doc);
            }
        }
        return matches;
    }

    /**
     * A clause that matches the documents of a predicate and counts the scorers that are built for it. The real queries that these
     * stand for don't say how they were scored, which is what the tests need to know.
     */
    private abstract static class Counting extends Query {
        final String name;
        final IntPredicate docs;
        final AtomicInteger scorers = new AtomicInteger();

        Counting(String name, IntPredicate docs) {
            this.name = name;
            this.docs = docs;
        }

        /** Iterates the documents of a segment that this clause matches. */
        abstract DocIdSetIterator iterator(int maxDoc);

        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
            return new ConstantScoreWeight(this, boost) {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) {
                    final int maxDoc = context.reader().maxDoc();
                    return new ConstantScoreScorerSupplier(score(), scoreMode, maxDoc) {
                        @Override
                        public DocIdSetIterator iterator(long leadCost) {
                            scorers.incrementAndGet();
                            return Counting.this.iterator(maxDoc);
                        }

                        @Override
                        public long cost() {
                            return maxDoc;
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
            visitor.visitLeaf(this);
        }

        @Override
        public String toString(String field) {
            return name;
        }

        @Override
        public boolean equals(Object o) {
            return this == o;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(this);
        }
    }

    /**
     * A clause with a candidate in every document, confirmed one document at a time, the way a scan of doc values is. It counts the
     * documents that it was asked to confirm.
     */
    private static final class Confirming extends Counting {
        final float matchCost;
        final AtomicInteger confirmations = new AtomicInteger();

        Confirming(String name, float matchCost, IntPredicate docs) {
            super(name, docs);
            this.matchCost = matchCost;
        }

        @Override
        DocIdSetIterator iterator(int maxDoc) {
            return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(DocIdSetIterator.all(maxDoc)) {
                @Override
                public boolean matches() {
                    confirmations.incrementAndGet();
                    return docs.test(approximation.docID());
                }

                @Override
                public float matchCost() {
                    return matchCost;
                }
            });
        }
    }

    /** A clause whose matches are iterated without confirming, the way postings are. */
    private static final class Iterated extends Counting {

        Iterated(String name, IntPredicate docs) {
            super(name, docs);
        }

        @Override
        DocIdSetIterator iterator(int maxDoc) {
            return new FilterDocIdSetIterator(DocIdSetIterator.all(maxDoc)) {
                @Override
                public int nextDoc() throws IOException {
                    return advance(docID() + 1);
                }

                @Override
                public int advance(int target) throws IOException {
                    int doc = in.advance(target);
                    while (doc != NO_MORE_DOCS && docs.test(doc) == false) {
                        doc = in.nextDoc();
                    }
                    return doc;
                }
            };
        }
    }
}
