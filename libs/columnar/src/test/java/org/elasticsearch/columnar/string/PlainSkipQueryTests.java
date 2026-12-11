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
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.NavigableSet;
import java.util.TreeSet;

public class PlainSkipQueryTests extends ESTestCase {

    public void testTheTermsAreInByteOrderWhateverOrderTheyArriveIn() {
        final List<BytesRef> values = new ArrayList<>();
        for (int i = between(2, 20); i > 0; i--) {
            values.add(new BytesRef(randomAlphaOfLength(between(0, 8))));
        }
        final List<BytesRef> expected = new ArrayList<>(new TreeSet<>(values));
        final List<Comparator<BytesRef>> orders = List.of(
            Comparator.naturalOrder(),
            Collections.reverseOrder(),
            Comparator.comparingInt((BytesRef term) -> term.length).thenComparing(Comparator.naturalOrder())
        );
        for (Comparator<BytesRef> order : orders) {
            final NavigableSet<BytesRef> terms = new TreeSet<>(order);
            terms.addAll(values);
            assertEquals(expected, new ArrayList<>(PlainSkipQuery.terms(terms).terms()));
        }
        assertEquals(expected, new ArrayList<>(PlainSkipQuery.terms(new TreeSet<>(values)).terms()));
    }
}
