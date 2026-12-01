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
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.queries.intervals.IntervalIterator;
import org.apache.lucene.queries.intervals.Intervals;
import org.apache.lucene.queries.intervals.IntervalsSource;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.analysis.MockTokenizer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.query.IntervalsSourceProvider.SizedSource;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Checks that {@link IntervalsSourceProvider.Disjunction#groupByWidth} keeps the same minimal matches as a plain
 * disjunction of the alternatives (what we built before grouping), when the disjunctions are nested in ordered,
 * unordered and {@code max_gaps} sources. Adapted from Lucene's {@code TestRandomDisjunctionEquivalence}.
 * <p>
 * Lucene's test compares against the full cross product of alternatives. We cannot: Lucene 10 already groups every
 * alternative with a minimum extent of one, including some that are not fixed-width (e.g. {@code containing}), so a
 * plain disjunction does not always match the full cross product either. We only check that grouping by width does
 * not change results.
 */
public class DisjunctionWidthGroupingTests extends ESTestCase {

    private static final String FIELD = "f";
    private static final String[] VOCAB = { "a", "b", "c", "d", "e", "f", "g", "h", "i" };
    // Each clause draws from its own terms: if clauses can match the same term, the expanded form
    // deduplicates identical sources and so is not comparable
    private static final int TERMS_PER_CLAUSE = 3;

    public void testGroupedMatchesUngrouped() throws IOException {
        try (Directory dir = newDirectory()) {
            indexRandomDocs(dir);
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                int iters = atLeast(300);
                for (int i = 0; i < iters; i++) {
                    boolean ordered = randomBoolean();
                    int clauseCount = randomIntBetween(2, 3);
                    List<List<SizedSource>> alternatives = new ArrayList<>();
                    List<IntervalsSource> grouped = new ArrayList<>();
                    List<IntervalsSource> ungrouped = new ArrayList<>();
                    for (int c = 0; c < clauseCount; c++) {
                        List<SizedSource> alts = randomAlternatives(c);
                        alternatives.add(alts);
                        grouped.add(IntervalsSourceProvider.Disjunction.groupByWidth(alts).source());
                        ungrouped.add(Intervals.or(alts.stream().map(SizedSource::source).toList()));
                    }
                    // -1 means no gap limit
                    int maxGaps = randomIntBetween(-1, 5);
                    IntervalsSource actual = combine(ordered, maxGaps, grouped);
                    IntervalsSource expected = combine(ordered, maxGaps, ungrouped);
                    for (LeafReaderContext ctx : reader.leaves()) {
                        assertEquals(
                            (ordered ? "ordered" : "unordered") + " maxGaps=" + maxGaps + " clauses=" + alternatives,
                            minimalMatches(expected, ctx),
                            minimalMatches(actual, ctx)
                        );
                    }
                }
            }
        }
    }

    public void testGroupingReducesExpansion() {
        List<SizedSource> left = List.of(
            new SizedSource(Intervals.term("a"), 1),
            new SizedSource(Intervals.phrase("b", "c"), 2),
            new SizedSource(Intervals.phrase("d", "e"), 2),
            new SizedSource(Intervals.phrase("f", "g", "h"), 3)
        );
        List<SizedSource> right = List.of(
            new SizedSource(Intervals.phrase("i", "j"), 2),
            new SizedSource(Intervals.phrase("k", "l"), 2),
            new SizedSource(Intervals.term("m"), 1),
            new SizedSource(Intervals.term("n"), 1),
            SizedSource.variable(Intervals.ordered(Intervals.term("o"), Intervals.term("p")))
        );
        IntervalsSource grouped = Intervals.maxgaps(
            9,
            Intervals.unordered(
                IntervalsSourceProvider.Disjunction.groupByWidth(left).source(),
                IntervalsSourceProvider.Disjunction.groupByWidth(right).source()
            )
        );
        // left: widths 1, 2, 3; right: widths 1, 2 and one variable-width alternative
        assertEquals(3 * 3, grouped.pullUpDisjunctions().size());
        IntervalsSource ungrouped = Intervals.maxgaps(
            9,
            Intervals.unordered(
                Intervals.or(left.stream().map(SizedSource::source).toList()),
                Intervals.or(right.stream().map(SizedSource::source).toList())
            )
        );
        assertEquals(4 * 4, ungrouped.pullUpDisjunctions().size());
    }

    private static IntervalsSource combine(boolean ordered, int maxGaps, List<IntervalsSource> clauses) {
        IntervalsSource[] array = clauses.toArray(IntervalsSource[]::new);
        IntervalsSource combined = ordered ? Intervals.ordered(array) : Intervals.unordered(array);
        return maxGaps < 0 ? combined : Intervals.maxgaps(maxGaps, combined);
    }

    private static List<SizedSource> randomAlternatives(int clause) {
        int count = randomIntBetween(1, 4);
        List<SizedSource> alts = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            alts.add(randomAlternative(clause));
        }
        return alts;
    }

    /**
     * Builds the kinds of sources the intervals query builds, with the width that the providers report for them.
     */
    private static SizedSource randomAlternative(int clause) {
        int length = randomIntBetween(1, 3);
        String[] terms = new String[length];
        for (int i = 0; i < length; i++) {
            terms[i] = VOCAB[clause * TERMS_PER_CLAUSE + randomInt(TERMS_PER_CLAUSE - 1)];
        }
        IntervalsSource source = length == 1 ? Intervals.term(terms[0]) : Intervals.phrase(terms);
        return switch (randomInt(7)) {
            // a phrase made of a term and a prefix, as an ordered all_of without gaps
            case 0 -> {
                IntervalsSource prefix = Intervals.prefix(new BytesRef(terms[0]), 128);
                yield new SizedSource(length == 1 ? prefix : Intervals.phrase(source, prefix), length == 1 ? 1 : length + 1);
            }
            // a filtered match
            case 1 -> SizedSource.variable(Intervals.containing(source, Intervals.term(terms[0])));
            // a phrase with a removed stop word
            case 2 -> SizedSource.variable(Intervals.extend(source, 1, 0));
            // a match with gaps
            case 3 -> SizedSource.variable(length == 1 ? source : Intervals.ordered(termsOf(terms)));
            // a disjunction of single-term synonyms in a phrase
            case 4 -> {
                IntervalsSource[] parts = termsOf(terms);
                parts[0] = Intervals.or(parts[0], Intervals.term(VOCAB[clause * TERMS_PER_CLAUSE + randomInt(TERMS_PER_CLAUSE - 1)]));
                yield new SizedSource(length == 1 ? parts[0] : Intervals.phrase(parts), length);
            }
            default -> new SizedSource(source, length);
        };
    }

    private static IntervalsSource[] termsOf(String[] terms) {
        IntervalsSource[] sources = new IntervalsSource[terms.length];
        for (int i = 0; i < terms.length; i++) {
            sources[i] = Intervals.term(terms[i]);
        }
        return sources;
    }

    // Intervals that do not strictly contain another interval from the same document
    private static Set<String> minimalMatches(IntervalsSource source, LeafReaderContext ctx) throws IOException {
        Set<String> result = new TreeSet<>();
        IntervalIterator it = source.intervals(FIELD, ctx);
        if (it == null) {
            return result;
        }
        while (it.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
            List<int[]> intervals = new ArrayList<>();
            while (it.nextInterval() != IntervalIterator.NO_MORE_INTERVALS) {
                intervals.add(new int[] { it.start(), it.end() });
            }
            for (int[] interval : intervals) {
                boolean minimal = true;
                for (int[] other : intervals) {
                    boolean contains = interval[0] <= other[0] && other[1] <= interval[1];
                    boolean same = interval[0] == other[0] && interval[1] == other[1];
                    if (contains && same == false) {
                        minimal = false;
                        break;
                    }
                }
                if (minimal) {
                    result.add(it.docID() + ":" + interval[0] + "-" + interval[1]);
                }
            }
        }
        return result;
    }

    private static void indexRandomDocs(Directory dir) throws IOException {
        try (
            RandomIndexWriter writer = new RandomIndexWriter(
                random(),
                dir,
                newIndexWriterConfig(new MockAnalyzer(random(), MockTokenizer.WHITESPACE, false))
            )
        ) {
            int docs = atLeast(50);
            for (int d = 0; d < docs; d++) {
                StringBuilder text = new StringBuilder();
                int length = randomIntBetween(4, 20);
                for (int i = 0; i < length; i++) {
                    text.append(VOCAB[randomInt(VOCAB.length - 1)]).append(' ');
                }
                Document doc = new Document();
                doc.add(new TextField(FIELD, text.toString(), Field.Store.NO));
                writer.addDocument(doc);
            }
        }
    }
}
