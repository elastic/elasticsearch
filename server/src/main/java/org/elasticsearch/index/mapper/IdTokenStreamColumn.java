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
import org.apache.lucene.document.Field;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.document.column.TokenStreamColumn;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.sourcebatch.CompactedColumns;
import org.elasticsearch.sourcebatch.LuceneColumn;
import org.elasticsearch.sourcebatch.RowWindowSlicer;
import org.elasticsearch.sourcebatch.Slicer;

import java.util.List;
import java.util.function.Function;

import static org.elasticsearch.escf.EscfColumn.windowValidity;

/**
 * Inverted-index-only column for an {@code _id} whose terms are not written, in the columnar batch path. Provides an empty
 * {@link TokenStream} per document so the field is indexed with {@code IndexOptions.DOCS} but produces zero
 * terms, matching what {@link SyntheticIdField#tokenStream} does on the row path. Binary doc values are
 * handled by the companion {@code binaryDvOnlyColumn}. In the row-oriented fallback path, this column
 * emits the full field, as {@code rowField} builds it, which covers both binary DV and the empty-token inverted index.
 */
final class IdTokenStreamColumn extends TokenStreamColumn implements LuceneColumn {

    private final BytesRef[] uids;
    private final int from;
    private final int count;
    private final FixedBitSet filter;
    private final IndexableFieldType type;
    private final Function<BytesRef, Field> rowField;

    IdTokenStreamColumn(BytesRef[] uids, int from, int count, IndexableFieldType type, Function<BytesRef, Field> rowField) {
        this(uids, from, count, null, type, rowField);
    }

    private IdTokenStreamColumn(
        BytesRef[] uids,
        int from,
        int count,
        FixedBitSet filter,
        IndexableFieldType type,
        Function<BytesRef, Field> rowField
    ) {
        super(IdFieldMapper.NAME, type, filter != null ? Density.SPARSE : Density.DENSE);
        this.uids = uids;
        this.from = from;
        this.count = count;
        this.filter = filter;
        this.type = type;
        this.rowField = rowField;
    }

    @Override
    public LuceneColumn withFilter(FixedBitSet newFilter) {
        assert newFilter == null || newFilter.length() == count;
        return new IdTokenStreamColumn(uids, from, count, LuceneColumn.singleFilter(filter, newFilter), type, rowField);
    }

    @Override
    public Slicer<IdTokenStreamColumn> slicer() {
        return new RowWindowSlicer<>(count) {
            @Override
            protected IdTokenStreamColumn doSlice(int sliceFrom, int sliceCount) {
                return new IdTokenStreamColumn(
                    uids,
                    from + sliceFrom,
                    sliceCount,
                    windowValidity(filter, sliceFrom, sliceCount),
                    type,
                    rowField
                );
            }
        };
    }

    @Override
    public Column toLuceneColumn() {
        return this;
    }

    @Override
    public Column toLuceneColumn(int[] compactedDocIds) {
        return CompactedColumns.of(this, compactedDocIds);
    }

    @Override
    public ObjectTupleCursor<TokenStream> tuples() {
        return new ObjectTupleCursor<>() {
            private int doc = -1;
            private final SyntheticIdField.EmptyTokenStream ts = new SyntheticIdField.EmptyTokenStream();

            @Override
            public int nextDoc() {
                ++doc;
                if (filter != null) {
                    while (doc < count && filter.get(doc) == false) {
                        ++doc;
                    }
                }
                return doc < count ? doc : DocIdSetIterator.NO_MORE_DOCS;
            }

            @Override
            public TokenStream value() {
                return ts;
            }
        };
    }

    @Override
    public LuceneColumn.RowFieldCursor rowFieldCursor() {
        return new LuceneColumn.RowFieldCursor() {
            private int srcIdx = from - 1;
            private Field field = null;

            @Override
            public int nextDoc() {
                srcIdx++;
                while (srcIdx < from + count && (uids[srcIdx] == null || (filter != null && filter.get(srcIdx - from) == false))) {
                    srcIdx++;
                }
                return srcIdx < from + count ? srcIdx - from : DocIdSetIterator.NO_MORE_DOCS;
            }

            @Override
            public void appendCurrentFields(List<? super IndexableField> out) {
                if (field == null) {
                    field = rowField.apply(uids[srcIdx]);
                } else {
                    field.setBytesValue(uids[srcIdx]);
                }
                out.add(field);
            }
        };
    }
}
