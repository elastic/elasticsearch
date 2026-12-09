/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.inference.chunking;

import com.ibm.icu.text.BreakIterator;

import java.util.Locale;

public class ChunkerUtils {

    public static int countWords(String text) {
        BreakIterator wordIterator = BreakIterator.getWordInstance(Locale.ROOT);
        wordIterator.setText(text);
        return countWords(0, text.length(), wordIterator);
    }

    /**
     * Cuts {@code text} after its {@code numWords}-th word, counting words the way {@link #countWords(String)} does, so that
     * {@code countWords(truncateToWords(text, n))} is the smaller of {@code n} and {@code countWords(text)}. Whatever follows the last
     * kept word, such as punctuation, is dropped. A text with fewer words is returned whole.
     *
     * @throws IllegalArgumentException if {@code numWords} is not positive
     */
    public static String truncateToWords(String text, int numWords) {
        if (numWords <= 0) {
            throw new IllegalArgumentException("numWords must be positive but was [" + numWords + "]");
        }
        BreakIterator wordIterator = BreakIterator.getWordInstance(Locale.ROOT);
        wordIterator.setText(text);
        int wordCount = 0;
        for (int boundary = wordIterator.next(); boundary != BreakIterator.DONE; boundary = wordIterator.next()) {
            if (wordIterator.getRuleStatus() != BreakIterator.WORD_NONE && ++wordCount == numWords) {
                return text.substring(0, boundary);
            }
        }
        return text;
    }

    // setText() should be applied before using this function.
    static int countWords(int start, int end, BreakIterator wordIterator) {
        assert start < end;
        wordIterator.preceding(start); // start of the current word

        int boundary = wordIterator.current();
        int wordCount = 0;
        while (boundary != BreakIterator.DONE && boundary <= end) {
            int wordStatus = wordIterator.getRuleStatus();
            if (wordStatus != BreakIterator.WORD_NONE) {
                wordCount++;
            }
            boundary = wordIterator.next();
        }

        return wordCount;
    }
}
