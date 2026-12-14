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
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.queries.intervals.FilteredIntervalsSource;
import org.apache.lucene.queries.intervals.IntervalIterator;
import org.apache.lucene.queries.intervals.IntervalQuery;
import org.apache.lucene.queries.intervals.Intervals;
import org.apache.lucene.queries.intervals.IntervalsSource;
import org.apache.lucene.queries.spans.SpanFirstQuery;
import org.apache.lucene.queries.spans.SpanNearQuery;
import org.apache.lucene.queries.spans.SpanOrQuery;
import org.apache.lucene.queries.spans.SpanQuery;
import org.apache.lucene.queries.spans.SpanTermQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.analysis.MockTokenizer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.index.query.IntervalsSourceProvider.FirstIntervalsSource;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks which documents {@link FirstIntervalsSource} matches on a real index.
 */
public class FirstIntervalsSourceTests extends ESTestCase {

    private static final String FIELD = "field";

    public void testMatchesMustEndBeforeEnd() throws IOException {
        try (Directory dir = newDirectory()) {
            index(dir, List.of(List.of("a b c d"), List.of("c d a b"), List.of("x c y d")), 0);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                IntervalsSource cd = Intervals.phrase("c", "d");
                assertThat(docs(searcher, first(cd, 4)), equalTo(Set.of(0, 1)));
                assertThat(docs(searcher, first(cd, 3)), equalTo(Set.of(1)));
                assertThat(docs(searcher, first(cd, 2)), equalTo(Set.of(1)));
                assertThat(docs(searcher, first(cd, 1)), equalTo(Set.of()));
                assertThat(docs(searcher, first(Intervals.term("a"), 0)), equalTo(Set.of()));
                assertThat(docs(searcher, first(Intervals.term("a"), 1)), equalTo(Set.of(0)));
                assertThat(docs(searcher, first(Intervals.ordered(Intervals.term("c"), Intervals.term("d")), 4)), equalTo(Set.of(0, 1, 2)));
                assertThat(docs(searcher, first(Intervals.ordered(Intervals.term("c"), Intervals.term("d")), 3)), equalTo(Set.of(1)));
            }
        }
    }

    /**
     * Positions keep counting across the values of a field, so only the first value is at the start of the field.
     */
    public void testMultipleValues() throws IOException {
        try (Directory dir = newDirectory()) {
            // with a gap of 1 between values, "quick" is at position 3
            index(dir, List.of(List.of("red fox", "quick brown fox")), 1);
            try (IndexReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                assertThat(docs(searcher, first(Intervals.term("red"), 1)), equalTo(Set.of(0)));
                assertThat(docs(searcher, first(Intervals.term("quick"), 3)), equalTo(Set.of()));
                assertThat(docs(searcher, first(Intervals.term("quick"), 4)), equalTo(Set.of(0)));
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
                IntervalsSource source = Intervals.maxgaps(0, Intervals.ordered(new FirstIntervalsSource(aOrAB, 2), Intervals.term("c")));
                assertThat(docs(searcher, new IntervalQuery(FIELD, source)), equalTo(Set.of(0)));
                source = Intervals.maxgaps(0, Intervals.ordered(new FirstIntervalsSource(aOrAB, 1), Intervals.term("c")));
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
                IntervalIterator it = new FirstIntervalsSource(counting, 1).intervals(FIELD, reader.leaves().get(0));
                assertThat(it.nextDoc(), equalTo(0));
                assertThat(it.nextInterval(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
                assertThat(it.start(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
                assertThat(it.end(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
                assertThat(counting.count, equalTo(1));

                it = new FirstIntervalsSource(Intervals.term("a"), 3).intervals(FIELD, reader.leaves().get(0));
                assertThat(it.nextDoc(), equalTo(0));
                assertThat(it.nextInterval(), equalTo(1));
                assertThat(it.nextInterval(), equalTo(2));
                assertThat(it.nextInterval(), equalTo(IntervalIterator.NO_MORE_INTERVALS));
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
                    int end = randomIntBetween(0, 10);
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
                    assertThat(
                        "end=" + end + " terms=" + Arrays.toString(terms) + " source=" + source,
                        docs(searcher, first(source, end)),
                        equalTo(docs(searcher, new SpanFirstQuery(expected, end)))
                    );
                }
            }
        }
    }

    private static Query first(IntervalsSource source, int end) {
        return new IntervalQuery(FIELD, new FirstIntervalsSource(source, end));
    }

    private static SpanTermQuery spanTerm(String term) {
        return new SpanTermQuery(new Term(FIELD, term));
    }

    private static SpanQuery[] spanTerms(String[] terms) {
        return Arrays.stream(terms).map(FirstIntervalsSourceTests::spanTerm).toArray(SpanQuery[]::new);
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
                    doc.add(new TextField(FIELD, value, Field.Store.NO));
                }
                writer.addDocument(doc);
            }
        }
    }

    private static Set<Integer> docs(IndexSearcher searcher, Query query) throws IOException {
        Set<Integer> docs = new TreeSet<>();
        for (ScoreDoc scoreDoc : searcher.search(query, Integer.MAX_VALUE).scoreDocs) {
            docs.add(scoreDoc.doc);
        }
        return docs;
    }
}
