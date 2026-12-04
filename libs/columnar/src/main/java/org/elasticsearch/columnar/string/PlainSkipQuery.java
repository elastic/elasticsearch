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
import org.elasticsearch.columnar.membership.Hash64;
import org.elasticsearch.columnar.membership.MembershipProbe;

/**
 * What a term, range or prefix query asks of a plain column, for a skip region to rule entries out.
 *
 * @param membership the hashes of the values a term query looks for, or null where the query is no term query
 */
record PlainSkipQuery(
    BytesRef lower,
    boolean includeLower,
    BytesRef upper,
    boolean includeUpper,
    BytesRef prefix,
    MembershipProbe membership
) {

    static PlainSkipQuery range(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper) {
        return new PlainSkipQuery(lower, includeLower, upper, includeUpper, null, null);
    }

    static PlainSkipQuery prefix(BytesRef prefix) {
        return new PlainSkipQuery(null, false, null, false, prefix, null);
    }

    /** A query for any of {@code terms}, for filters alone: no bounds hold for a set whose terms are in no order. */
    static PlainSkipQuery anyOf(MembershipProbe probe) {
        return new PlainSkipQuery(null, false, null, false, null, probe);
    }

    /** A query for the value {@code term}, which a filter of hashes rules entries out of as well as the bounds. */
    static PlainSkipQuery term(BytesRef term) {
        return new PlainSkipQuery(term, true, term, true, null, MembershipProbe.of(Hash64.ofBytes(term)));
    }
}
