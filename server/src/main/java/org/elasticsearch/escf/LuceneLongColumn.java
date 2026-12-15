/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.LongValuesCursor;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.sourcebatch.CompactedColumns;
import org.elasticsearch.sourcebatch.LuceneColumn;
import org.elasticsearch.sourcebatch.Slicer;

import java.util.List;

import static org.elasticsearch.escf.EscfColumn.windowValidity;

/**
 * A {@link LongColumn} backed by an {@link EscfLongColumn} (single-value) or {@link EscfArrayColumn}
 * (multi-value). Multi-value columns always use {@link Density#SPARSE}.
 *
 * <p>An optional {@code filter} bitset (see {@link #withFilter}) can restrict which documents are
 * emitted to Lucene. When non-null the column is always {@link Density#SPARSE}, regardless of the
 * underlying data's density, and only documents whose bit is set in the filter appear in
 * {@link #tuples()}, {@link #rowFieldCursor()}, and {@link #values()}.
 */
public final class LuceneLongColumn extends LongColumn implements LuceneColumn {

    private final EscfColumn data;
    private final FixedBitSet filter;

    private LuceneLongColumn(
        EscfColumn data,
        String name,
        IndexableFieldType fieldType,
        Density density,
        LongColumn.NumericKind kind,
        FixedBitSet filter
    ) {
        super(name, fieldType, filter != null ? Density.SPARSE : density, kind);
        this.data = data;
        this.filter = filter;
    }

    /**
     * Creates a dense {@link LuceneLongColumn}: every document from {@code 0} to
     * {@code values.length / 8 - 1} has a value. The buffer is interpreted as little-endian
     * 64-bit longs, one per document.
     */
    public static LuceneLongColumn longColumn(BytesRef values, String name, IndexableFieldType fieldType, LongColumn.NumericKind kind) {
        assert values.length % 8 == 0;
        int rowCount = values.length / 8;
        EscfLongColumn column = new EscfLongColumn(rowCount, null, new BytesArray(values.bytes, values.offset, values.length));
        return new LuceneLongColumn(column, name, fieldType, Density.DENSE, kind, null);
    }

    /**
     * Creates a sparse {@link LuceneLongColumn}: only documents whose bit is set in {@code validity}
     * have a value. The {@code values} array has one little-endian 64-bit slot per present document;
     * absent documents take none.
     *
     * @param values     raw byte array holding one 8-byte little-endian long per present document, in document order, in its
     *                   first {@code valueCount * 8} bytes; any bytes after those are ignored.
     * @param validity   the presence bitset; {@code null} is not allowed for a sparse factory (use
     *                   {@link #longColumn} for a dense column).
     * @param valueCount the number of present documents.
     * @param docCount   total number of documents (including absent ones).
     */
    public static LuceneLongColumn sparseLongColumn(
        byte[] values,
        FixedBitSet validity,
        int valueCount,
        int docCount,
        String name,
        IndexableFieldType fieldType,
        LongColumn.NumericKind kind
    ) {
        assert validity != null : "use longColumn() for a dense (all-present) column";
        assert values.length >= valueCount * 8 : "values holds " + values.length + " bytes for " + valueCount + " values";
        EscfLongColumn column = new EscfLongColumn(docCount, validity, new BytesArray(values, 0, valueCount * 8));
        return new LuceneLongColumn(column, name, fieldType, Density.SPARSE, kind, null);  // validity != null → always sparse
    }

    /**
     * Creates a {@link LuceneLongColumn} for a {@link MultiValuedBinaryDocValuesField.SeparateCount}
     * companion {@code .counts} column. The column name is {@code name + COUNT_FIELD_SUFFIX}, the
     * field type is {@link MultiValuedBinaryDocValuesField.SeparateCount#COUNT_FIELD_TYPE}, and the
     * numeric kind is {@link LongColumn.NumericKind#LONG}.
     */
    public static LuceneLongColumn counts(EscfColumnData data, String name) {
        return of(
            data,
            name + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX,
            MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_TYPE,
            LongColumn.NumericKind.LONG
        );
    }

    /**
     * Creates a {@link LuceneLongColumn} from a LONG or ARRAY {@link EscfColumnData}.
     * <ul>
     *   <li>LONG: {@link Density#DENSE} when every document is present ({@code validity == null}),
     *       {@link Density#SPARSE} otherwise.</li>
     *   <li>ARRAY: always {@link Density#SPARSE} — multi-value rows are iterated element-granularly
     *       via {@link LongColumn#tuples()} and {@link LuceneColumn.RowFieldCursor#appendCurrentFields}
     *       is called once per element per row.</li>
     * </ul>
     */
    public static LuceneLongColumn of(EscfColumnData data, String name, IndexableFieldType fieldType, LongColumn.NumericKind kind) {
        assert data.kind() == EscfColumnKind.LONG || data.kind() == EscfColumnKind.ARRAY
            : "expected LONG or ARRAY, got " + EscfColumnKind.name(data.kind());
        EscfColumn col = EscfColumn.from(data);
        Density density = (data.kind() == EscfColumnKind.LONG && data.validity() == null) ? Density.DENSE : Density.SPARSE;
        return new LuceneLongColumn(col, name, fieldType, density, kind, null);
    }

    /**
     * Returns a copy of this column that passes only the documents whose bit is set in
     * {@code filter} to Lucene. The returned column is always {@link Density#SPARSE}. Pass
     * {@code null} to remove any existing filter.
     *
     * @param filter a bitset of length equal to this column's doc count, or {@code null}
     */
    public LuceneLongColumn withFilter(FixedBitSet filter) {
        assert filter == null || filter.length() == data.docCount;
        Density density = (data instanceof EscfArrayColumn || data.validity != null) ? Density.SPARSE : Density.DENSE;
        return new LuceneLongColumn(data, name(), fieldType(), density, numericKind(), LuceneColumn.singleFilter(this.filter, filter));
    }

    @Override
    public Slicer<LuceneLongColumn> slicer() {
        return new ColumnSlicer<>(data) {
            @Override
            LuceneLongColumn wrap(int from, EscfColumn sliced) {
                Density density = (sliced instanceof EscfArrayColumn || sliced.validity != null) ? Density.SPARSE : Density.DENSE;
                FixedBitSet slicedFilter = windowValidity(filter, from, sliced.docCount());
                return new LuceneLongColumn(sliced, name(), fieldType(), density, numericKind(), slicedFilter);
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
    public LuceneColumn.RowFieldCursor rowFieldCursor() {
        return rowFieldCursor(false);
    }

    @Override
    public LuceneColumn.RowFieldCursor independentRowFieldCursor() {
        return rowFieldCursor(true);
    }

    private LuceneColumn.RowFieldCursor rowFieldCursor(boolean independentFields) {
        // Use tuples() so that any active filter is applied transparently.
        final LongTupleCursor cursor = tuples();
        if (independentFields || data instanceof EscfArrayColumn) {
            // Multi-value: appendCurrentFields is called multiple times for the same row. Each call must
            // produce an independent field snapshot; reusing one mutable object would corrupt earlier
            // entries in the accumulation list when the value is updated for the next element.
            return new LuceneColumn.RowFieldCursor() {
                @Override
                public int nextDoc() {
                    return cursor.nextDoc();
                }

                @Override
                public void appendCurrentFields(List<? super IndexableField> out) {
                    ColumnLongField f = new ColumnLongField(name(), fieldType(), numericKind());
                    f.setDocValue(cursor.longValue());
                    out.add(f);
                }
            };
        }
        // Single-value: the field object is safe to reuse across rows (values are read synchronously
        // per-row and the field is not shared across concurrent docs).
        final ColumnLongField field = new ColumnLongField(name(), fieldType(), numericKind());
        return new LuceneColumn.RowFieldCursor() {
            @Override
            public int nextDoc() {
                return cursor.nextDoc();
            }

            @Override
            public void appendCurrentFields(List<? super IndexableField> out) {
                field.setDocValue(cursor.longValue());
                out.add(field);
            }
        };
    }

    @Override
    public LongTupleCursor tuples() {
        LongTupleCursor inner = data.longCursor();
        if (filter == null) {
            return inner;
        }
        return new LongTupleCursor() {
            @Override
            public int nextDoc() {
                int doc;
                while ((doc = inner.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                    if (filter.get(doc)) {
                        return doc;
                    }
                }
                return DocIdSetIterator.NO_MORE_DOCS;
            }

            @Override
            public long longValue() {
                return inner.longValue();
            }
        };
    }

    @Override
    public LongValuesCursor values() {
        if (density() == Density.SPARSE) {
            // Sparse columns must be consumed via tuples(); the dense values cursor is undefined for absent rows.
            return super.values();
        }
        // DENSE is only set when data is an EscfLongColumn with no validity bitset (see factory methods).
        return ((EscfLongColumn) data).longValuesCursor();
    }

    private static final class ColumnLongField extends Field {

        private final LongColumn.NumericKind kind;

        ColumnLongField(String name, IndexableFieldType fieldType, LongColumn.NumericKind kind) {
            super(name, fieldType);
            this.fieldsData = 0L;
            this.kind = kind;
        }

        void setDocValue(long v) {
            fieldsData = v;
        }

        @Override
        public Number numericValue() {
            final long raw = (Long) fieldsData;
            // For stored-only fields (no doc values), the indexing chain calls numericValue().floatValue()
            // or .doubleValue() to retrieve the actual value. Return the correctly-typed Number so that
            // the stored representation matches what StoredField would produce.
            if (fieldType().stored() && fieldType().docValuesType() == DocValuesType.NONE) {
                return switch (kind) {
                    case LONG -> raw;
                    case INT -> (int) raw;
                    case FLOAT -> NumericUtils.sortableIntToFloat((int) raw);
                    case DOUBLE -> NumericUtils.sortableLongToDouble(raw);
                };
            }
            return raw;
        }

        @Override
        public BytesRef binaryValue() {
            // Consulted by the indexing chain only when fieldType.pointDimensionCount() > 0.
            final long raw = (Long) fieldsData;
            return switch (kind) {
                case LONG, DOUBLE -> {
                    final byte[] buf = new byte[Long.BYTES];
                    NumericUtils.longToSortableBytes(raw, buf, 0);
                    yield new BytesRef(buf);
                }
                case INT, FLOAT -> {
                    final byte[] buf = new byte[Integer.BYTES];
                    NumericUtils.intToSortableBytes((int) raw, buf, 0);
                    yield new BytesRef(buf);
                }
            };
        }
    }
}
