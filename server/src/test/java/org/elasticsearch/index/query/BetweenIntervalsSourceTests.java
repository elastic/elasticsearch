/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.queries.intervals.FilteredIntervalsSource;
import org.apache.lucene.queries.intervals.IntervalIterator;
import org.apache.lucene.queries.intervals.IntervalMatchesIterator;
import org.apache.lucene.queries.intervals.IntervalQuery;
import org.apache.lucene.queries.intervals.Intervals;
import org.apache.lucene.queries.intervals.IntervalsSource;
import org.apache.lucene.queries.spans.SpanNearQuery;
import org.apache.lucene.queries.spans.SpanOrQuery;
import org.apache.lucene.queries.spans.SpanPositionRangeQuery;
import org.apache.lucene.queries.spans.SpanQuery;
import org.apache.lucene.queries.spans.SpanTermQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.analysis.MockTokenizer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.index.query.IntervalsSourceProvider.BetweenIntervalsSource;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Checks which documents {@link BetweenIntervalsSource} matches on a real index.
 */
public class BetweenIntervalsSourceTests extends ESTestCase {

    private static final String FIELD = "field";
    private static final FieldType WITH_OFFSETS = new FieldType(TextField.TYPE_NOT_STORED);
    static {
        WITH_OFFSETS.setIndexOptions(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS_AND_OFFSETS);
        WITH_OFFSETS.freeze();
    }

    public void testMatchesMustEndBeforeEnd() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, List.of(List.of("a b c d"), List.of("c d a b"), List.of("x c y d")), 0);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                IntervalsSource cd = Intervals.phrase("c", "d");
                assertThat(docs(searcher, beforeQuery(cd, 4)), equalTo(Set.of(0, 1)));
                assertThat(docs(searcher, beforeQuery(cd, 3)), equalTo(Set.of(1)));
                assertThat(docs(searcher, beforeQuery(cd, 2)), equalTo(Set.of(1)));
                assertThat(docs(searcher, beforeQuery(cd, 1)), equalTo(Set.of()));
                assertThat(docs(searcher, beforeQuery(Intervals.term("a"), 0)), equalTo(Set.of()));
                assertThat(docs(searcher, beforeQuery(Intervals.term("a"), 1)), equalTo(Set.of(0)));
                assertThat(
                    docs(searcher, beforeQuery(Intervals.ordered(Intervals.term("c"), Intervals.term("d")), 4)),
                    equalTo(Set.of(0, 1, 2))
                );
                assertThat(docs(searcher, beforeQuery(Intervals.ordered(Intervals.term("c"), Intervals.term("d")), 3)), equalTo(Set.of(1)));
            }
        }
    }

    public void testMatchesMustStartAtOrAfterStart() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, List.of(List.of("a b c d"), List.of("c d a b")), 0);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                IntervalsSource bc = Intervals.phrase("b", "c");
                assertThat(docs(searcher, betweenQuery(bc, 1, 3)), equalTo(Set.of(0)));
                assertThat(docs(searcher, betweenQuery(bc, 2, 4)), equalTo(Set.of()));
                assertThat(docs(searcher, betweenQuery(bc, 1, 2)), equalTo(Set.of()));
                IntervalsSource c = Intervals.term("c");
                assertThat(docs(searcher, betweenQuery(c, 2, Integer.MAX_VALUE)), equalTo(Set.of(0)));
                assertThat(docs(searcher, betweenQuery(c, 0, Integer.MAX_VALUE)), equalTo(Set.of(0, 1)));
                assertThat(docs(searcher, betweenQuery(c, 2, 2)), equalTo(Set.of()));
            }
        }
    }

    /**
     * The alternatives of a disjunction are pulled up through the rule, so that an enclosing source sees all of them: in
     * {@code a b c}, the minimal interval {@code a} of {@code any_of(a, "a b")} must not hide {@code a b}, which is next to
     * {@code c}.
     */
    public void testDisjunctionInOrderedSource() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, List.of(List.of("a b c")), 0);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                IntervalsSource aOrAB = Intervals.or(Intervals.term("a"), Intervals.phrase("a", "b"));
                IntervalsSource source = Intervals.maxgaps(
                    0,
                    Intervals.ordered(new BetweenIntervalsSource(aOrAB, 0, 2), Intervals.term("c"))
                );
                assertThat(docs(searcher, new IntervalQuery(FIELD, source)), equalTo(Set.of(0)));
                source = Intervals.maxgaps(0, Intervals.ordered(new BetweenIntervalsSource(aOrAB, 0, 1), Intervals.term("c")));
                assertThat(docs(searcher, new IntervalQuery(FIELD, source)), equalTo(Set.of()));
            }
        }
    }

    /**
     * Intervals come in order of their start, so the iterator stops reading the intervals of a document at the first one that
     * starts at or after {@code end}.
     */
    public void testStopsAtEnd() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, List.of(List.of("x a a a a a a a a a")), 0);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                CountingSource counting = new CountingSource(Intervals.term("a"));
                IntervalIterator it = new BetweenIntervalsSource(counting, 0, 1).intervals(FIELD, reader.leaves().get(0));
                assertThat(it.nextDoc(), equalTo(0));
                assertThat(it.nextInterval(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
                assertThat(it.start(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
                assertThat(it.end(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
                assertThat(counting.count, equalTo(1));

                it = new BetweenIntervalsSource(Intervals.term("a"), 0, 3).intervals(FIELD, reader.leaves().get(0));
                assertThat(it.nextDoc(), equalTo(0));
                assertThat(it.nextInterval(), equalTo(1));
                assertThat(it.nextInterval(), equalTo(2));
                assertThat(it.nextInterval(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
            }
        }
    }

    /**
     * The width of an interval can be lower than the positions it covers, e.g. for a repeated term, and an enclosing source
     * counts the other positions as gaps. In {@code a x x a b}, the two {@code a} are an interval of width 2 with two gaps, so
     * that interval followed by {@code b} has more than one gap.
     */
    public void testKeepsWidth() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, List.of(List.of("a x x a b")), 0);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                IntervalsSource twoA = Intervals.ordered(Intervals.term("a"), Intervals.term("a"));
                IntervalsSource withoutBetween = Intervals.maxgaps(1, Intervals.ordered(twoA, Intervals.term("b")));
                IntervalsSource withBetween = Intervals.maxgaps(
                    1,
                    Intervals.ordered(new BetweenIntervalsSource(twoA, 0, 4), Intervals.term("b"))
                );
                assertThat(docs(searcher, new IntervalQuery(FIELD, withoutBetween)), equalTo(Set.of()));
                assertThat(docs(searcher, new IntervalQuery(FIELD, withBetween)), equalTo(Set.of()));
                assertNull(withBetween.matches(FIELD, reader.leaves().get(0), 0));

                IntervalsSource twoGaps = Intervals.maxgaps(
                    2,
                    Intervals.ordered(new BetweenIntervalsSource(twoA, 0, 4), Intervals.term("b"))
                );
                assertThat(docs(searcher, new IntervalQuery(FIELD, twoGaps)), equalTo(Set.of(0)));
                assertNotNull(twoGaps.matches(FIELD, reader.leaves().get(0), 0));
            }
        }
    }

    /**
     * Matches, which highlighting reads, stop at the first one that starts at or after {@code end}, like intervals do, and keep
     * the positions and offsets of the source.
     */
    public void testMatches() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, List.of(List.of("x a a a a a a a a a")), 0);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                LeafReaderContext leaf = reader.leaves().get(0);
                CountingSource counting = new CountingSource(Intervals.term("a"));
                assertNull(new BetweenIntervalsSource(counting, 0, 1).matches(FIELD, leaf, 0));
                assertThat(counting.count, lessThanOrEqualTo(2));

                IntervalMatchesIterator it = new BetweenIntervalsSource(Intervals.term("a"), 0, 3).matches(FIELD, leaf, 0);
                assertNotNull(it);
                assertTrue(it.next());
                assertThat(it.startPosition(), equalTo(1));
                assertThat(it.endPosition(), equalTo(1));
                assertThat(it.startOffset(), equalTo(2));
                assertThat(it.endOffset(), equalTo(3));
                assertTrue(it.next());
                assertThat(it.startPosition(), equalTo(2));
                assertThat(it.startOffset(), equalTo(4));
                assertFalse(it.next());
                assertFalse(it.next());
            }
        }
    }

    /**
     * Counts the intervals read from a source.
     */
    private static class CountingSource extends FilteredIntervalsSource {
        int count;

        CountingSource(IntervalsSource in) {
            super("COUNTING", in);
        }

        @Override
        protected boolean accept(IntervalIterator it) {
            count++;
            return true;
        }
    }

    public void testRandom() throws IOException {
        String[] vocabulary = new String[] { "a", "b", "c", "d", "e" };
        List<List<String>> docs = new ArrayList<>();
        int numDocs = randomIntBetween(20, 100);
        for (int i = 0; i < numDocs; i++) {
            List<String> values = new ArrayList<>();
            int numValues = randomIntBetween(1, 3);
            for (int v = 0; v < numValues; v++) {
                List<String> words = new ArrayList<>();
                int numWords = randomIntBetween(0, 8);
                for (int w = 0; w < numWords; w++) {
                    words.add(randomFrom(vocabulary));
                }
                values.add(String.join(" ", words));
            }
            docs.add(values);
        }
        try (Directory dir = newDirectory()) {
            index(dir, docs, randomIntBetween(0, 3));
            try (IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                for (int iter = 0; iter < 50; iter++) {
                    int start = randomIntBetween(0, 5);
                    int end = randomBoolean() ? Integer.MAX_VALUE : randomIntBetween(start, 12);
                    String[] terms = randomArray(1, 3, String[]::new, () -> randomFrom(vocabulary));
                    IntervalsSource source;
                    SpanQuery expected;
                    switch (randomIntBetween(0, 2)) {
                        case 0 -> {
                            source = Intervals.phrase(terms);
                            expected = terms.length == 1 ? spanTerm(terms[0]) : new SpanNearQuery(spanTerms(terms), 0, true);
                        }
                        case 1 -> {
                            source = Intervals.or(Arrays.stream(terms).map(Intervals::term).toArray(IntervalsSource[]::new));
                            expected = new SpanOrQuery(spanTerms(terms));
                        }
                        case 2 -> {
                            source = Intervals.term(terms[0]);
                            expected = spanTerm(terms[0]);
                        }
                        default -> throw new AssertionError();
                    }
                    Set<Integer> hits = docs(searcher, betweenQuery(source, start, end));
                    String message = "start=" + start + " end=" + end + " terms=" + Arrays.toString(terms) + " source=" + source;
                    assertThat(message, hits, equalTo(docs(searcher, new SpanPositionRangeQuery(expected, start, end))));
                    assertThat(message, docsWithMatches(searcher, betweenQuery(source, start, end)), equalTo(hits));
                }
            }
        }
    }

    private static Query beforeQuery(IntervalsSource source, int end) {
        return betweenQuery(source, 0, end);
    }

    private static Query betweenQuery(IntervalsSource source, int start, int end) {
        return new IntervalQuery(FIELD, new BetweenIntervalsSource(source, start, end));
    }

    private static SpanTermQuery spanTerm(String term) {
        return new SpanTermQuery(new Term(FIELD, term));
    }

    private static SpanQuery[] spanTerms(String[] terms) {
        return Arrays.stream(terms).map(BetweenIntervalsSourceTests::spanTerm).toArray(SpanQuery[]::new);
    }

    private static void index(Directory dir, List<List<String>> docs, int positionIncrementGap) throws IOException {
        MockAnalyzer analyzer = new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false);
        analyzer.setPositionIncrementGap(positionIncrementGap);
        try (
            RandomIndexWriter writer = new RandomIndexWriter(
                random(),
                dir,
                new IndexWriterConfig(analyzer).setMergePolicy(newLogMergePolicy())
            )
        ) {
            for (List<String> values : docs) {
                Document doc = new Document();
                for (String value : values) {
                    doc.add(new Field(FIELD, value, WITH_OFFSETS));
                }
                writer.addDocument(doc);
            }
        }
    }

    private static Set<Integer> docsWithMatches(IndexSearcher searcher, Query query) throws IOException {
        Weight weight = searcher.createWeight(searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1);
        Set<Integer> docs = new TreeSet<>();
        for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
            for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                if (weight.matches(leaf, doc) != null) {
                    docs.add(leaf.docBase + doc);
                }
            }
        }
        return docs;
    }

    private static Set<Integer> docs(IndexSearcher searcher, Query query) throws IOException {
        Set<Integer> docs = new TreeSet<>();
        for (ScoreDoc scoreDoc : searcher.search(query, Integer.MAX_VALUE).scoreDocs) {
            docs.add(scoreDoc.doc);
        }
        return docs;
    }
}
