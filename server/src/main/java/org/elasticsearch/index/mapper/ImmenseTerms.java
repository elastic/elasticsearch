/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.util.BytesRef;

import java.util.Arrays;

/**
 * Preflight checks for terms longer than {@link IndexWriter#MAX_TERM_LENGTH}. Lucene rejects such a term only inside
 * {@code IndexWriter#addDocuments}, which marks the partly indexed document as deleted and counts as a server failure.
 * Fields whose term is the value use these checks to reject the document at parse time instead. Analyzed fields do not, as that
 * would mean analyzing the value twice.
 */
public final class ImmenseTerms {

    private ImmenseTerms() {}

    private static IllegalArgumentException exception(String field, int limit, BytesRef term) {
        byte[] prefix = new byte[Math.min(30, term.length)];
        System.arraycopy(term.bytes, term.offset, prefix, 0, prefix.length);
        return new IllegalArgumentException(
            "Document contains at least one immense term in field=\""
                + field
                + "\" (whose UTF8 encoding is longer than the max length "
                + limit
                + "), all of which were skipped. Please correct the analyzer to not produce such terms."
                + " The prefix of the first immense term is: '"
                + Arrays.toString(prefix)
                + "...'"
        );
    }

    /** Throws if {@code term} is too long to be indexed. */
    public static void checkTerm(String field, BytesRef term) {
        checkTerm(field, term, IndexWriter.MAX_TERM_LENGTH);
    }

    /** Throws if {@code term} is longer than {@code limit} bytes. */
    public static void checkTerm(String field, BytesRef term, int limit) {
        if (term.length > limit) {
            throw exception(field, limit, term);
        }
    }
}
