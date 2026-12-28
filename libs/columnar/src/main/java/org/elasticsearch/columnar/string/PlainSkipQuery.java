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

import java.util.Collection;
import java.util.List;

/**
 * What a term, range or prefix query asks of a plain column, for a skip region to rule entries out.
 *
 * @param terms the values a term or any-of query looks for, or null where the query is neither
 */
record PlainSkipQuery(
    BytesRef lower,
    boolean includeLower,
    BytesRef upper,
    boolean includeUpper,
    BytesRef prefix,
    Collection<BytesRef> terms
) {

    static PlainSkipQuery range(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper) {
        return new PlainSkipQuery(lower, includeLower, upper, includeUpper, null, null);
    }

    static PlainSkipQuery prefix(BytesRef prefix) {
        return new PlainSkipQuery(null, false, null, false, prefix, null);
    }

    /** A query for any of {@code terms}, which bounds say nothing of: the terms are in no order a column follows. */
    static PlainSkipQuery anyOf(Collection<BytesRef> terms) {
        return new PlainSkipQuery(null, false, null, false, null, terms);
    }

    /** A query for the value {@code term}, which a filter rules entries out of as well as the bounds. */
    static PlainSkipQuery term(BytesRef term) {
        return new PlainSkipQuery(term, true, term, true, null, List.of(term));
    }
}
