/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;

import java.util.Comparator;
import java.util.NavigableSet;
import java.util.TreeSet;

/**
 * What a term, range, prefix or term-set query asks of a plain column, for a skip region to rule entries out. The terms
 * of a term-set query are in {@link BytesRef} order.
 */
record PlainSkipQuery(
    BytesRef lower,
    boolean includeLower,
    BytesRef upper,
    boolean includeUpper,
    BytesRef prefix,
    NavigableSet<BytesRef> terms
) {

    static PlainSkipQuery range(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper) {
        return new PlainSkipQuery(lower, includeLower, upper, includeUpper, null, null);
    }

    static PlainSkipQuery prefix(BytesRef prefix) {
        return new PlainSkipQuery(null, false, null, false, prefix, null);
    }

    /** Takes {@code terms} in any order. A set in another order is copied, because a reader searches it by byte order. */
    static PlainSkipQuery terms(NavigableSet<BytesRef> terms) {
        return new PlainSkipQuery(null, false, null, false, null, inByteOrder(terms));
    }

    private static NavigableSet<BytesRef> inByteOrder(NavigableSet<BytesRef> terms) {
        final Comparator<? super BytesRef> comparator = terms.comparator();
        if (comparator == null || comparator.equals(Comparator.naturalOrder())) {
            return terms;
        }
        final NavigableSet<BytesRef> sorted = new TreeSet<>();
        sorted.addAll(terms);
        return sorted;
    }
}
