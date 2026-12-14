/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import java.io.IOException;

/**
 * Decides at read time whether a query uses the chunk bounds of a column. {@link SkipEligibility} decides at write time
 * whether the column keeps them, from how well they rule out a typical stored value. A particular query can still rule
 * out no chunk, for example a wide range or terms spread over every chunk. Then checking the bounds adds work for every
 * document and avoids no read, so the query reads the column as if it had no bounds. Term, range, prefix and terms
 * queries all ask.
 *
 * <p>The policy asks only whether the bounds rule out at least one chunk. It does not estimate whether the chunks
 * ruled out save more than the pass over the entries and the checks on documents cost. With the 8 chunks of the example
 * in {@link SkipEligibility}:
 * <pre>
 * chunk     0         1         2         3..6      7
 * bounds    100..199  200..299  300..399  ...       800..899
 * 100..899  kept      kept      kept      kept      kept       no chunk excluded, the bounds are not used
 * 250..350  excluded  kept      kept      excluded  excluded   6 of 8 excluded, the bounds are used
 * </pre>
 */
final class SkipUsage {

    private SkipUsage() {}

    /**
     * Returns whether {@code bounds} rule out at least one entry for {@code query}. The answer takes one pass over the
     * entries, which are few next to the values they cover.
     */
    static boolean isWorthIt(PlainSkipKind.Reader bounds, PlainSkipQuery query) throws IOException {
        for (int entry = 0; entry < bounds.entryCount(); entry++) {
            if (bounds.excludes(entry, query)) {
                return true;
            }
        }
        return false;
    }
}
