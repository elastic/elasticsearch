/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.core.StopAnalyzer;
import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.analysis.core.WhitespaceTokenizer;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.synonym.SynonymGraphFilter;
import org.apache.lucene.analysis.synonym.SynonymMap;
import org.apache.lucene.tests.analysis.CannedTokenStream;
import org.apache.lucene.tests.analysis.Token;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.CharsRefBuilder;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

/**
 * Whether a query's terms sit one to a position, which decides how a phrase over a field's values is answered: by
 * walking the values for terms in order and adjacent, or by a query over an index of them. And whether they overlap,
 * which decides whether a match query with options can be answered as a plain disjunction of its terms.
 */
public class TokenStreamMatchingPositionsTests extends ESTestCase {

    public void testTermsOneToAPosition() throws IOException {
        assertTrue(oneToAPosition(new StandardAnalyzer(), "brown fox"));
        assertTrue(oneToAPosition(new WhitespaceAnalyzer(), "brown fox"));
        assertTrue("one term is one position", oneToAPosition(new StandardAnalyzer(), "brown"));
        assertTrue("nothing to space out", oneToAPosition(new StandardAnalyzer(), ""));
    }

    /** A dropped token leaves the terms on either side of it two positions apart. */
    public void testADroppedTokenLeavesAGap() throws IOException {
        final Analyzer stop = new StopAnalyzer(EnglishAnalyzer.ENGLISH_STOP_WORDS_SET);
        assertFalse(oneToAPosition(stop, "brown the fox"));
        assertFalse("a dropped first token spaces out the rest from it", oneToAPosition(stop, "the brown fox"));
        // The same analyzer answers for a query it drops nothing from.
        assertTrue(oneToAPosition(stop, "brown fox"));
    }

    /** No overlap without a gap either: a plain query is a plain disjunction. */
    public void testTermsOneToAPositionDoNotOverlap() throws IOException {
        assertTrue(doNotOverlap(new StandardAnalyzer(), "brown fox"));
        assertTrue("one term", doNotOverlap(new StandardAnalyzer(), "brown"));
        assertTrue("no terms", doNotOverlap(new StandardAnalyzer(), ""));
    }

    /** A dropped stop word leaves a gap, not an overlap. */
    public void testADroppedTokenDoesNotOverlap() throws IOException {
        final Analyzer stop = new StopAnalyzer(EnglishAnalyzer.ENGLISH_STOP_WORDS_SET);
        assertTrue(doNotOverlap(stop, "brown the fox"));
        assertTrue("a leading gap", doNotOverlap(stop, "the brown fox"));
        assertTrue("only stop words leave no terms", doNotOverlap(stop, "the of"));
        assertTrue(doNotOverlap(new EnglishAnalyzer(), "lord of the rings"));
    }

    /** A one-word synonym puts a second term at the position of the first. */
    public void testASynonymAtOnePositionOverlaps() throws IOException {
        try (Analyzer synonyms = synonymAnalyzer("quick", new String[] { "fast" })) {
            assertFalse(doNotOverlap(synonyms, "quick fox"));
            // The same analyzer answers for a query without the synonym.
            assertTrue(doNotOverlap(synonyms, "brown fox"));
        }
    }

    /** A multi-word synonym kept next to the original word overlaps it and spans its positions. */
    public void testAMultiWordSynonymOverlaps() throws IOException {
        try (Analyzer synonyms = synonymAnalyzer("ny", new String[] { "new", "york" })) {
            assertFalse(doNotOverlap(synonyms, "ny"));
        }
    }

    /**
     * A term that covers several positions overlaps, even when no other term shares its position.
     * <p>
     * Terms overlap in two ways: two terms at the same position (position increment 0), or one term covering
     * several positions (position length above 1). The synonym tests above always produce the first kind, so this
     * test checks the second kind alone.
     * <p>
     * Example: {@code "new york fox"} analyzed into {@code ny} covering positions 0 and 1, then {@code fox} at
     * position 2:
     * <pre>
     * position:  0     1     2
     * term:      [ ny ----]  fox
     * </pre>
     * No two terms share a position, but {@code ny} covers two, so the terms overlap.
     * <p>
     * The synonym filter never gives such a term alone: it flattens it to length 1 when there is no other path,
     * and adds a term at the same position when there is one. So the test uses fixed tokens: a list that
     * stands in for an analyzer's output.
     */
    public void testATermSpanningPositionsOverlaps() throws IOException {
        // "ny" covers positions 0 and 1, the slots of "new" and "york". The offsets 0-8 are where "new york" sits in the text.
        final Token spanning = new Token("ny", 0, 8);
        spanning.setPositionLength(2);
        // "fox" moves 2 positions on, to position 2, right after the span of "ny", so no position holds two terms.
        final Token next = new Token("fox", 9, 12);
        next.setPositionIncrement(2);
        try (Analyzer fixedTokens = fixedTokensAnalyzer(spanning, next)) {
            // The analyzer ignores this text and gives the two tokens above; the text only shows what they stand for.
            assertFalse(doNotOverlap(fixedTokens, "new york fox"));
        }
    }

    /** A value read from a stored field arrives as bytes, whose own {@code toString} spells them in hex. */
    public void testTheTextOfAValue() {
        assertEquals("hello world", TokenStreamMatching.textOf("hello world"));
        assertEquals("hello world", TokenStreamMatching.textOf(new BytesRef("hello world")));
        assertEquals("caf\u00e9", TokenStreamMatching.textOf(new BytesRef("caf\u00e9")));
    }

    /**
     * Several tokens can end a phrase at one position, which a {@code keyword_repeat} filter and a stemmer leave
     * together. An index counts the phrase that ends there once, and so does the walk.
     */
    public void testAPhraseEndingTwiceAtOnePositionIsCountedOnce() throws IOException {
        final Token a = new Token("a", 0, 1);
        final Token first = new Token("b", 2, 3);
        final Token second = new Token("b", 2, 3);
        second.setPositionIncrement(0);
        assertEquals(1, phraseFreq(new String[] { "a", "b" }, a, first, second));
    }

    /**
     * An analyzer can leave the phrase's first term at one position twice, and a phrase starts on each of them, so
     * an index counts two and so does the walk.
     */
    public void testAPhraseStartingTwiceAtOnePositionIsCountedTwice() throws IOException {
        final Token first = new Token("a", 0, 1);
        final Token second = new Token("a", 0, 1);
        second.setPositionIncrement(0);
        assertEquals(2, phraseFreq(new String[] { "a", "b" }, first, second, new Token("b", 2, 3)));
    }

    /** A repeat of a term in the middle is the same phrase reaching a position it already reached. */
    public void testARepeatInTheMiddleIsOnePhrase() throws IOException {
        final Token first = new Token("b", 2, 3);
        final Token second = new Token("b", 2, 3);
        second.setPositionIncrement(0);
        assertEquals(1, phraseFreq(new String[] { "a", "b", "c" }, new Token("a", 0, 1), first, second, new Token("c", 4, 5)));
    }

    /** Two phrases ending at different positions are two, which is what a repeat of the phrase leaves. */
    public void testAPhraseEndingAtTwoPositionsIsCountedTwice() throws IOException {
        assertEquals(
            2,
            phraseFreq(new String[] { "a", "b" }, new Token("a", 0, 1), new Token("b", 2, 3), new Token("a", 4, 5), new Token("b", 6, 7))
        );
    }

    /** One term is counted by the token, as an index counts a term's frequency. */
    public void testOneTermIsCountedByTheToken() throws IOException {
        final Token first = new Token("b", 0, 1);
        final Token second = new Token("b", 0, 1);
        second.setPositionIncrement(0);
        assertEquals(2, phraseFreq(new String[] { "b" }, first, second));
    }

    private static int phraseFreq(String[] terms, Token... tokens) throws IOException {
        final BytesRef[] asBytes = new BytesRef[terms.length];
        for (int i = 0; i < terms.length; i++) {
            asBytes[i] = new BytesRef(terms[i]);
        }
        final TokenStreamMatching.PhraseWalker walker = new TokenStreamMatching.PhraseWalker(asBytes, true);
        try (CannedTokenStream stream = new CannedTokenStream(tokens)) {
            stream.reset();
            walker.accept(stream);
        }
        return walker.freq();
    }

    private static boolean doNotOverlap(Analyzer analyzer, String query) throws IOException {
        return TokenStreamMatching.termsDoNotOverlap(analyzer, "field", query);
    }

    /**
     * Maps {@code input} (words split on spaces) to the words of {@code synonym}. The original words are kept next to
     * the synonym, which is what makes the two overlap.
     */
    private static Analyzer synonymAnalyzer(String input, String[] synonym) throws IOException {
        final SynonymMap.Builder builder = new SynonymMap.Builder();
        builder.add(
            SynonymMap.Builder.join(input.split(" "), new CharsRefBuilder()),
            SynonymMap.Builder.join(synonym, new CharsRefBuilder()),
            true // keep the original words
        );
        final SynonymMap map = builder.build();
        return new Analyzer() {
            @Override
            protected TokenStreamComponents createComponents(String fieldName) {
                final Tokenizer tokenizer = new WhitespaceTokenizer();
                return new TokenStreamComponents(tokenizer, new SynonymGraphFilter(tokenizer, map, true /* ignore case */));
            }
        };
    }

    /**
     * An analyzer that ignores its text and always gives {@code tokens}, to test token shapes no real analyzer
     * produces alone.
     */
    private static Analyzer fixedTokensAnalyzer(Token... tokens) {
        return new Analyzer() {
            @Override
            protected TokenStreamComponents createComponents(String fieldName) {
                return new TokenStreamComponents(reader -> {}, new CannedTokenStream(tokens));
            }
        };
    }

    private static boolean oneToAPosition(Analyzer analyzer, String query) throws IOException {
        return TokenStreamMatching.termsSitOneToAPosition(analyzer, "field", query);
    }
}
