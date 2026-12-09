/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafMetaData;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.TermVectors;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.sourcebatch.MappedColumns;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A {@link LeafReader} over the columns that the batch path has mapped so far, with one document for each document of the chunk, to
 * back the index-time scripts of the whole chunk. It is the chunk-wide counterpart of {@link DocumentLeafReader}, which does the
 * same for the one document that the row path is parsing, and it exposes exactly what that reader does: for a field, the values of
 * its fields of each doc values type, sorted, and repeated values kept, which a real index would not do for a keyword's
 * {@code SORTED_SET}. A script that runs for the documents of the chunk in order therefore sees what it sees on the row path.
 *
 * <p>The values of a field are read from a cursor over only the columns that have the field's name, which makes a document's fields
 * as they are for the row path without assembling the fields of every other column. A cursor only moves forward, so the documents of
 * a field have to be read in order, which running a script for the documents {@code 0..docCount-1} does. A field that a script
 * reads for the first time at a later document is skipped forward to it.
 *
 * <p>Not thread-safe, and one reader serves one script: reading a field that the batch path has not computed yet
 * ({@link Host#beforeRead}) computes it with a reader of its own, so that its cursors do not move this reader's.
 */
final class BatchColumnsLeafReader extends LeafReader {

    /**
     * What the batch path does for a reader that it cannot do itself. A script can catch the exception that a reader throws, so
     * a reader that cannot serve a read does not rely on that exception to stop the script: it reports it here first, and the batch
     * path checks it after every document.
     */
    interface Host {
        /** Called before the doc values of {@code field} are read, so that a field that a script computes has been computed. */
        void beforeRead(String field);

        /** Records that a read cannot be served, and returns the exception to throw for it. */
        RuntimeException unsupported(String what);
    }

    private final BatchMappingContext context;
    private final int docCount;
    private final Host host;
    private final Map<String, FieldCursor> cursors = new HashMap<>();

    BatchColumnsLeafReader(BatchMappingContext context, Host host) {
        this.context = context;
        this.docCount = context.docCount();
        this.host = host;
    }

    /**
     * The fields of one name for the document that the cursor is on, and the doc values types of the columns that hold them.
     */
    private final class FieldCursor {
        private final String field;
        private final MappedColumns.RowCursor rows;
        private final Set<DocValuesType> types = EnumSet.noneOf(DocValuesType.class);
        private int position = -1;
        private final Map<DocValuesType, List<Number>> numbers = new HashMap<>();
        private final Map<DocValuesType, List<BytesRef>> bytes = new HashMap<>();

        FieldCursor(String field) {
            this.field = field;
            this.rows = context.rowCursor(column -> {
                var lucene = column.toLuceneColumn();
                if (lucene.name().equals(field)) {
                    types.add(lucene.fieldType().docValuesType());
                    return true;
                }
                return false;
            });
        }

        /** Moves to {@code doc}, which is the document the cursor is on or a later one. */
        void moveTo(int doc) {
            if (doc < position) {
                throw host.unsupported("doc values of [" + field + "] read for document [" + doc + "] after document [" + position + "]");
            }
            while (position < doc) {
                rows.advance();
                position++;
                numbers.clear();
                bytes.clear();
            }
        }

        /** The numeric values of the fields of {@code type} for the current document, sorted. */
        List<Number> numbers(DocValuesType type) {
            return numbers.computeIfAbsent(type, t -> {
                List<Number> values = new ArrayList<>();
                for (IndexableField f : rows.fields()) {
                    if (f.fieldType().docValuesType() == t) {
                        values.add(f.numericValue());
                    }
                }
                values.sort((a, b) -> Long.compare(a.longValue(), b.longValue()));
                return values;
            });
        }

        /** The binary values of the fields of {@code type} for the current document, sorted. */
        List<BytesRef> bytes(DocValuesType type) {
            return bytes.computeIfAbsent(type, t -> {
                List<BytesRef> values = new ArrayList<>();
                for (IndexableField f : rows.fields()) {
                    if (f.fieldType().docValuesType() == t) {
                        // The field object is reused for the next document and may point into a buffer that is rewritten with it.
                        values.add(BytesRef.deepCopyOf(f.binaryValue()));
                    }
                }
                values.sort(null);
                return values;
            });
        }
    }

    /**
     * The cursor of {@code field}, or {@code null} when none of its columns has doc values of {@code type}, which is when a
     * {@link DocumentLeafReader} finds no such value in any document either.
     */
    private FieldCursor cursor(String field, DocValuesType type) {
        host.beforeRead(field);
        FieldCursor cursor = cursors.computeIfAbsent(field, FieldCursor::new);
        return cursor.types.contains(type) ? cursor : null;
    }

    @Override
    public NumericDocValues getNumericDocValues(String field) {
        FieldCursor cursor = cursor(field, DocValuesType.NUMERIC);
        if (cursor == null) {
            return null;
        }
        return new NumericDocValues() {
            private int doc = -1;
            private List<Number> values = List.of();

            @Override
            public long longValue() {
                return values.get(0).longValue();
            }

            @Override
            public boolean advanceExact(int target) {
                cursor.moveTo(target);
                doc = target;
                values = cursor.numbers(DocValuesType.NUMERIC);
                return values.isEmpty() == false;
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public int advance(int target) {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public long cost() {
                return docCount;
            }
        };
    }

    @Override
    public BinaryDocValues getBinaryDocValues(String field) {
        FieldCursor cursor = cursor(field, DocValuesType.BINARY);
        if (cursor == null) {
            return null;
        }
        return new BinaryDocValues() {
            private int doc = -1;
            private List<BytesRef> values = List.of();

            @Override
            public BytesRef binaryValue() {
                return values.get(0);
            }

            @Override
            public boolean advanceExact(int target) {
                cursor.moveTo(target);
                doc = target;
                values = cursor.bytes(DocValuesType.BINARY);
                return values.isEmpty() == false;
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public int advance(int target) {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public long cost() {
                return docCount;
            }
        };
    }

    @Override
    public SortedDocValues getSortedDocValues(String field) {
        FieldCursor cursor = cursor(field, DocValuesType.SORTED);
        if (cursor == null) {
            return null;
        }
        return new SortedDocValues() {
            private int doc = -1;
            private List<BytesRef> values = List.of();

            @Override
            public int ordValue() {
                return 0;
            }

            @Override
            public BytesRef lookupOrd(int ord) {
                return values.get(0);
            }

            @Override
            public int getValueCount() {
                return values.size();
            }

            @Override
            public boolean advanceExact(int target) {
                cursor.moveTo(target);
                doc = target;
                values = cursor.bytes(DocValuesType.SORTED);
                return values.isEmpty() == false;
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public int advance(int target) {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public long cost() {
                return docCount;
            }
        };
    }

    @Override
    public SortedNumericDocValues getSortedNumericDocValues(String field) {
        FieldCursor cursor = cursor(field, DocValuesType.SORTED_NUMERIC);
        if (cursor == null) {
            return null;
        }
        return new SortedNumericDocValues() {
            private int doc = -1;
            private int next = -1;
            private List<Number> values = List.of();

            @Override
            public long nextValue() {
                next++;
                return values.get(next).longValue();
            }

            @Override
            public int docValueCount() {
                return values.size();
            }

            @Override
            public boolean advanceExact(int target) {
                cursor.moveTo(target);
                doc = target;
                next = -1;
                values = cursor.numbers(DocValuesType.SORTED_NUMERIC);
                return values.isEmpty() == false;
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public int advance(int target) {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public long cost() {
                return docCount;
            }
        };
    }

    @Override
    public SortedSetDocValues getSortedSetDocValues(String field) {
        FieldCursor cursor = cursor(field, DocValuesType.SORTED_SET);
        if (cursor == null) {
            return null;
        }
        return new SortedSetDocValues() {
            private int doc = -1;
            private int next = -1;
            private List<BytesRef> values = List.of();

            @Override
            public long nextOrd() {
                next++;
                assert next < values.size();
                return next;
            }

            @Override
            public int docValueCount() {
                return values.size();
            }

            @Override
            public BytesRef lookupOrd(long ord) {
                return values.get((int) ord);
            }

            @Override
            public long getValueCount() {
                return values.size();
            }

            @Override
            public boolean advanceExact(int target) {
                cursor.moveTo(target);
                doc = target;
                next = -1;
                values = cursor.bytes(DocValuesType.SORTED_SET);
                return values.isEmpty() == false;
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public int advance(int target) {
                throw host.unsupported("iterating the doc values of [" + field + "]");
            }

            @Override
            public long cost() {
                return docCount;
            }
        };
    }

    @Override
    public FieldInfos getFieldInfos() {
        return new FieldInfos(new FieldInfo[0]);
    }

    @Override
    public DocValuesSkipper getDocValuesSkipper(String field) {
        return null;
    }

    @Override
    public int maxDoc() {
        return docCount;
    }

    // The reads below are not served by the batch path yet. A script that makes one falls back to the row path, which does.

    @Override
    public StoredFields storedFields() {
        throw host.unsupported("stored fields");
    }

    @Override
    public Terms terms(String field) {
        throw host.unsupported("terms");
    }

    @Override
    public NumericDocValues getNormValues(String field) {
        throw host.unsupported("norms");
    }

    @Override
    public FloatVectorValues getFloatVectorValues(String field) {
        throw host.unsupported("float vectors");
    }

    @Override
    public ByteVectorValues getByteVectorValues(String field) {
        throw host.unsupported("byte vectors");
    }

    @Override
    public void searchNearestVectors(String field, float[] target, KnnCollector knnCollector, AcceptDocs acceptDocs) {
        throw host.unsupported("vector search");
    }

    @Override
    public void searchNearestVectors(String field, byte[] target, KnnCollector knnCollector, AcceptDocs acceptDocs) {
        throw host.unsupported("vector search");
    }

    @Override
    public PointValues getPointValues(String field) {
        throw host.unsupported("point values");
    }

    @Override
    public Bits getLiveDocs() {
        throw host.unsupported("live docs");
    }

    @Override
    public void checkIntegrity() {
        throw host.unsupported("checking integrity");
    }

    @Override
    public LeafMetaData getMetaData() {
        throw host.unsupported("metadata");
    }

    @Override
    public int numDocs() {
        throw host.unsupported("the number of documents");
    }

    @Override
    public TermVectors termVectors() {
        throw host.unsupported("term vectors");
    }

    @Override
    public CacheHelper getCoreCacheHelper() {
        throw host.unsupported("cache helpers");
    }

    @Override
    public CacheHelper getReaderCacheHelper() {
        throw host.unsupported("cache helpers");
    }

    @Override
    protected void doClose() {
        // Nothing is held: the cursors read columns that the context owns.
    }
}
