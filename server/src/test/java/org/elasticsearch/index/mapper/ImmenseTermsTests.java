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
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;

public class ImmenseTermsTests extends ESTestCase {

    public void testTermAtLimitIsAccepted() {
        ImmenseTerms.checkTerm("f", new BytesRef(randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH)));
    }

    public void testTermOverLimitIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ImmenseTerms.checkTerm("f", new BytesRef(randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + 1)))
        );
        assertThat(e.getMessage(), containsString("immense term in field=\"f\""));
    }

    public void testConfigurableLimit() {
        ImmenseTerms.checkTerm("f", new BytesRef("abcde"), 5);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ImmenseTerms.checkTerm("f", new BytesRef("abcdef"), 5)
        );
        assertThat(e.getMessage(), containsString("longer than the max length 5"));
    }
}
