/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

@LuceneTestCase.SuppressCodecs("*") // the benchmark casts the doc values to the columnar type, which asserting formats hide
public class PlainSkipPruningBenchmarkTests extends ESTestCase {

    private static final int DOCS = ColumnarPlainSkipPruningBenchmark.GROUPS * ColumnarPlainSkipPruningBenchmark.GROUP_DOCS;

    public void testWithAllGroupsKeptNoQueryExcludesAChunk() throws IOException {
        for (PlainSkipChunks chunks : PlainSkipChunks.values()) {
            for (String query : new String[] { "RANGE", "PREFIX" }) {
                assertEquals(chunks + " " + query, DOCS, candidates(chunks, true, 100, query));
            }
        }
    }

    public void testWithoutBoundsEveryDocumentIsACandidate() throws IOException {
        final String query = randomFrom("RANGE", "PREFIX");
        assertEquals(query, DOCS, candidates(randomFrom(PlainSkipChunks.values()), false, 50, query));
    }

    public void testAQueryForHalfTheGroupsExcludesTheOtherHalf() throws IOException {
        final PlainSkipChunks chunks = randomFrom(PlainSkipChunks.values());
        for (String query : new String[] { "RANGE", "PREFIX" }) {
            assertEquals(chunks + " " + query, DOCS / 2, candidates(chunks, true, 50, query));
        }
    }

    private static long candidates(PlainSkipChunks chunks, boolean bounds, int keptPercent, String query) throws IOException {
        final ColumnarPlainSkipPruningBenchmark benchmark = new ColumnarPlainSkipPruningBenchmark();
        benchmark.bounds = bounds;
        benchmark.chunks = chunks;
        benchmark.keptPercent = keptPercent;
        benchmark.query = query;
        benchmark.setup();
        try {
            final DocIdSetIterator matches = benchmark.matches();
            final DocIdSetIterator candidates = TwoPhaseIterator.unwrap(matches).approximation();
            long found = 0;
            while (candidates.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                found++;
            }
            return found;
        } finally {
            benchmark.tearDown();
        }
    }
}
