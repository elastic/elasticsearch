/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.index.mapper.TsidExtractingIdFieldMapper.SyntheticIdTokenStreamColumn;
import org.elasticsearch.sourcebatch.LuceneColumn;
import org.elasticsearch.sourcebatch.Slicer;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class SyntheticIdTokenStreamColumnTests extends ESTestCase {

    /** One slicer cuts consecutive windows, each with its own ids and its part of the filter, numbered from 0. */
    public void testSlicerCutsConsecutiveWindows() {
        final int docCount = between(1, 50);
        final BytesRef[] uids = new BytesRef[docCount];
        for (int doc = 0; doc < docCount; doc++) {
            uids[doc] = new BytesRef("uid-" + doc);
        }
        final FixedBitSet filter = randomBoolean() ? null : new FixedBitSet(docCount);
        if (filter != null) {
            for (int doc = 0; doc < docCount; doc++) {
                if (randomBoolean()) {
                    filter.set(doc);
                }
            }
        }
        final Slicer<? extends LuceneColumn> slicer = new SyntheticIdTokenStreamColumn(uids, 0, docCount).withFilter(filter).slicer();

        int from = 0;
        while (from < docCount) {
            final int count = between(1, docCount - from);
            if (randomBoolean()) {
                slicer.skip(count);
            } else {
                final Map<Integer, BytesRef> expected = new HashMap<>();
                for (int doc = 0; doc < count; doc++) {
                    if (filter == null || filter.get(from + doc)) {
                        expected.put(doc, uids[from + doc]);
                    }
                }
                final SyntheticIdTokenStreamColumn window = asInstanceOf(SyntheticIdTokenStreamColumn.class, slicer.slice(count));
                assertEquals(expected.keySet(), docs(window));
                assertEquals(expected, rowFieldIdsByDoc(window));
                assertEquals(expected.size() == count ? Column.Density.DENSE : Column.Density.SPARSE, window.density());
            }
            from += count;
        }
        expectThrows(IndexOutOfBoundsException.class, () -> slicer.slice(1));
    }

    /** The documents the column has a token stream for; the streams themselves are always empty. */
    private static Set<Integer> docs(SyntheticIdTokenStreamColumn column) {
        final Set<Integer> docs = new HashSet<>();
        final ObjectTupleCursor<TokenStream> cursor = column.tuples();
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            docs.add(doc);
        }
        return docs;
    }

    private static Map<Integer, BytesRef> rowFieldIdsByDoc(SyntheticIdTokenStreamColumn column) {
        final Map<Integer, BytesRef> ids = new HashMap<>();
        final LuceneColumn.RowFieldCursor cursor = column.rowFieldCursor();
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            final List<IndexableField> fields = new ArrayList<>();
            cursor.appendCurrentFields(fields);
            assertEquals(1, fields.size());
            // The cursor reuses its field, so read the id before moving on.
            ids.put(doc, fields.get(0).binaryValue());
        }
        return ids;
    }
}
