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
 * whether the column keeps them, from the chunks that a typical stored value rules out. A particular query can still
 * rule out none, and then checking the bounds adds work for every document and avoids no read. Term, range, prefix and
 * terms queries all ask.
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
