/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.inference.chunking;

import com.ibm.icu.text.BreakIterator;

import org.elasticsearch.test.ESTestCase;

import java.util.Locale;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.core.inference.chunking.WordBoundaryChunkerTests.TEST_TEXT;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class ChunkerUtilsTests extends ESTestCase {
    public void testCountWords() {
        // Test word count matches the whitespace separated word count.
        var splitByWhiteSpaceSentenceSizes = sentenceSizes(TEST_TEXT);

        var sentenceIterator = BreakIterator.getSentenceInstance(Locale.ROOT);
        sentenceIterator.setText(TEST_TEXT);

        var wordIterator = BreakIterator.getWordInstance(Locale.ROOT);
        wordIterator.setText(TEST_TEXT);

        int start = 0;
        int end = sentenceIterator.next();
        assertEquals(splitByWhiteSpaceSentenceSizes[0], ChunkerUtils.countWords(start, end, wordIterator));
        start = end;
        end = sentenceIterator.next();
        assertEquals(splitByWhiteSpaceSentenceSizes[1], ChunkerUtils.countWords(start, end, wordIterator));
        start = end;
        end = sentenceIterator.next();
        assertEquals(splitByWhiteSpaceSentenceSizes[2], ChunkerUtils.countWords(start, end, wordIterator));
        start = end;
        end = sentenceIterator.next();
        assertEquals(splitByWhiteSpaceSentenceSizes[3], ChunkerUtils.countWords(start, end, wordIterator));

        assertEquals(BreakIterator.DONE, sentenceIterator.next());
    }

    public void testCountWords_short() {
        // Test word count matches the whitespace separated word count.
        var text = "This is a short sentence. Followed by another.";

        var sentenceIterator = BreakIterator.getSentenceInstance(Locale.ROOT);
        sentenceIterator.setText(text);

        var wordIterator = BreakIterator.getWordInstance(Locale.ROOT);
        wordIterator.setText(text);

        int start = 0;
        int end = sentenceIterator.next();
        assertEquals(5, ChunkerUtils.countWords(0, end, wordIterator));
        start = end;
        end = sentenceIterator.next();
        assertEquals(3, ChunkerUtils.countWords(start, end, wordIterator));
        assertEquals(BreakIterator.DONE, sentenceIterator.next());
    }

    public void testCountWords_WithSymbols() {
        {
            var text = "foo != bar";
            var wordIterator = BreakIterator.getWordInstance(Locale.ROOT);
            wordIterator.setText(text);
            // "foo", "bar" - "!=" is not counted
            assertEquals(2, ChunkerUtils.countWords(0, text.length(), wordIterator));
        }
        {
            var text = "foo & bar";
            var wordIterator = BreakIterator.getWordInstance(Locale.ROOT);
            wordIterator.setText(text);
            // "foo", "bar" - the & is not counted
            assertEquals(2, ChunkerUtils.countWords(0, text.length(), wordIterator));
        }
        {
            var text = "m&s";
            var wordIterator = BreakIterator.getWordInstance(Locale.ROOT);
            wordIterator.setText(text);
            // "m", "s" - the & is not counted
            assertEquals(2, ChunkerUtils.countWords(0, text.length(), wordIterator));
        }
    }

    public void testCountWords_GivenStringCountsAllWords() {
        int wordCount = randomIntBetween(1, 100);
        var testText = IntStream.range(0, wordCount).mapToObj(i -> "word" + i).collect(Collectors.joining(" ")) + ".";
        assertEquals(wordCount, ChunkerUtils.countWords(testText));
    }

    public void testTruncateToWords_English() {
        var text = "The quick brown fox, jumps over the lazy dog.";
        assertEquals("The", ChunkerUtils.truncateToWords(text, 1));
        assertEquals("The quick brown fox", ChunkerUtils.truncateToWords(text, 4));
        assertEquals("The quick brown fox, jumps", ChunkerUtils.truncateToWords(text, 5));
        assertEquals("The quick brown fox, jumps over the lazy dog", ChunkerUtils.truncateToWords(text, 9));
    }

    public void testTruncateToWords_WithSymbols() {
        // "!=" is not a word, so it is kept when it comes before the last word but dropped when it comes after
        assertEquals("foo", ChunkerUtils.truncateToWords("foo != bar", 1));
        assertEquals("foo != bar", ChunkerUtils.truncateToWords("foo != bar", 2));
        assertEquals("m&s", ChunkerUtils.truncateToWords("m&s", 2));
        assertEquals("m", ChunkerUtils.truncateToWords("m&s", 1));
    }

    public void testTruncateToWords_FewerWordsThanRequested() {
        var text = "Only three words.";
        assertSame(text, ChunkerUtils.truncateToWords(text, 4));
        assertSame(text, ChunkerUtils.truncateToWords(text, Integer.MAX_VALUE));
    }

    public void testTruncateToWords_ExactWordCountEndsAtTheLastWord() {
        // The text ends at the last word asked for, so what follows it is dropped even when no word is
        var text = "Three words here.";
        assertEquals(3, ChunkerUtils.countWords(text));
        assertEquals("Three words here", ChunkerUtils.truncateToWords(text, 3));
        assertEquals("Three words", ChunkerUtils.truncateToWords(text, 2));
    }

    public void testTruncateToWords_NoWords() {
        assertEquals("", ChunkerUtils.truncateToWords("", 3));
        assertEquals("!!! ???", ChunkerUtils.truncateToWords("!!! ???", 1));
        assertEquals("   ", ChunkerUtils.truncateToWords("   ", 1));
    }

    public void testTruncateToWords_CjkAndEmoji() {
        for (String text : new String[] { "我喜欢吃苹果和香蕉", "東京は日本の首都です", "ok 😀 great 🎉 fine", "😀😀😀" }) {
            int words = ChunkerUtils.countWords(text);
            for (int n = 1; n <= words + 1; n++) {
                var truncated = ChunkerUtils.truncateToWords(text, n);
                assertTrue("[" + truncated + "] is a prefix of [" + text + "]", text.startsWith(truncated));
                assertEquals("text [" + text + "] words [" + n + "]", Math.min(n, words), ChunkerUtils.countWords(truncated));
            }
        }
        // Dictionary-based segmentation cuts between words, never inside a character
        var cjk = "我喜欢吃苹果和香蕉";
        assertThat(ChunkerUtils.countWords(cjk), greaterThan(1));
        assertThat(ChunkerUtils.truncateToWords(cjk, 1).length(), lessThan(cjk.length()));
    }

    public void testTruncateToWords_RejectsANonPositiveLimit() {
        expectThrows(IllegalArgumentException.class, () -> ChunkerUtils.truncateToWords("foo bar", 0));
        expectThrows(IllegalArgumentException.class, () -> ChunkerUtils.truncateToWords("", -1));
    }

    public void testTruncateToWords_RandomText() {
        var separators = new String[] { " ", ", ", ". ", " - ", "; ", "\n", " != ", "! " };
        for (int run = 0; run < 100; run++) {
            var text = new StringBuilder();
            int words = randomIntBetween(1, 60);
            for (int i = 0; i < words; i++) {
                text.append(randomAlphaOfLengthBetween(1, 10)).append(randomFrom(separators));
            }
            int limit = randomIntBetween(1, 70);
            var truncated = ChunkerUtils.truncateToWords(text.toString(), limit);
            assertTrue(text.toString().startsWith(truncated));
            assertEquals(Math.min(limit, ChunkerUtils.countWords(text.toString())), ChunkerUtils.countWords(truncated));
        }
    }

    private int[] sentenceSizes(String text) {
        var sentences = text.split("\\.\\s+");
        var lengths = new int[sentences.length];
        for (int i = 0; i < sentences.length; i++) {
            // strip out the '=' signs as they are not counted as words by ICU
            sentences[i] = sentences[i].replace("=", "");
            // split by hyphen or whitespace to match the way
            // the ICU break iterator counts words
            lengths[i] = sentences[i].split("[ \\-]+").length;
        }
        return lengths;
    }
}
