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
 * Decides at read time whether a query should use the chunk bounds of a column. {@link SkipEligibility} decides at write
 * time whether the column has them. A column is kept for the share of chunks that a typical stored value rules out, so
 * a particular query can still rule out none. Checking the bounds adds work for every document, and a query that rules
 * nothing out gets it back from no chunk. Each query kind asks, term, range, prefix and terms alike.
 */
final class SkipUsage {

    private SkipUsage() {}

    /**
     * Returns whether skipping is worth its cost for {@code query}, which is when {@code bounds} rule out at least one
     * entry. Skipping adds a check on every document, so a query that rules nothing out is faster without it. The
     * answer takes one pass over the entries, which are few next to the values they cover.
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
