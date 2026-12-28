/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.vectors;

import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.sourcebatch.LuceneColumn;
import org.elasticsearch.sourcebatch.Slicer;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DenseVectorColumnTests extends ESTestCase {

    private static final int DIMS = 3;

    /** One slicer cuts consecutive windows, each with its own vectors and its part of the filter, numbered from 0. */
    public void testSlicerCutsConsecutiveWindows() {
        final int docCount = between(1, 50);
        final float[][] vectors = new float[docCount][];
        for (int doc = 0; doc < docCount; doc++) {
            vectors[doc] = rarely() ? null : new float[] { doc, randomFloat(), randomFloat() };
        }
        final FixedBitSet filter = randomBoolean() ? null : new FixedBitSet(docCount);
        if (filter != null) {
            for (int doc = 0; doc < docCount; doc++) {
                if (randomBoolean()) {
                    filter.set(doc);
                }
            }
        }
        final Slicer<DenseVectorColumn<float[]>> slicer = DenseVectorColumn.floats("vector", fieldType(), vectors)
            .withFilter(filter)
            .slicer();

        int from = 0;
        while (from < docCount) {
            final int count = between(1, docCount - from);
            if (randomBoolean()) {
                slicer.skip(count);
            } else {
                final Map<Integer, float[]> expected = new HashMap<>();
                for (int doc = 0; doc < count; doc++) {
                    if (vectors[from + doc] != null && (filter == null || filter.get(from + doc))) {
                        expected.put(doc, vectors[from + doc]);
                    }
                }
                final DenseVectorColumn<float[]> window = slicer.slice(count);
                // The windows share the vectors, so comparing the arrays by identity is enough.
                assertEquals(expected, vectorsByDoc(window));
                assertEquals(expected, rowFieldVectorsByDoc(window));
                assertEquals(expected.size() == count ? Column.Density.DENSE : Column.Density.SPARSE, window.density());
            }
            from += count;
        }
        expectThrows(IndexOutOfBoundsException.class, () -> slicer.slice(1));
    }

    private static FieldType fieldType() {
        final FieldType fieldType = new FieldType();
        fieldType.setVectorAttributes(DIMS, VectorEncoding.FLOAT32, VectorSimilarityFunction.EUCLIDEAN);
        fieldType.freeze();
        return fieldType;
    }

    private static Map<Integer, float[]> vectorsByDoc(DenseVectorColumn<float[]> column) {
        final Map<Integer, float[]> vectors = new HashMap<>();
        final ObjectTupleCursor<float[]> cursor = column.tuples();
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            vectors.put(doc, cursor.value());
        }
        return vectors;
    }

    private static Map<Integer, float[]> rowFieldVectorsByDoc(DenseVectorColumn<float[]> column) {
        final Map<Integer, float[]> vectors = new HashMap<>();
        final LuceneColumn.RowFieldCursor cursor = column.rowFieldCursor();
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            final List<IndexableField> fields = new ArrayList<>();
            cursor.appendCurrentFields(fields);
            assertEquals(1, fields.size());
            vectors.put(doc, asInstanceOf(KnnFloatVectorField.class, fields.get(0)).vectorValue());
        }
        return vectors;
    }
}
