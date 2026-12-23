/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.indexed.IndexedColumnReader;
import org.elasticsearch.columnar.indexed.IndexedColumnSource;

import java.io.IOException;
import java.util.Objects;

/**
 * Documents whose indexed column holds {@code term}, answered from the column's inverted index: the term is looked up in
 * the dictionary and its doc list is read through the postings format, so no value is read.
 *
 * <p>A segment that holds the field as anything else — it was written before the field was indexed, or the field is an
 * overlay of an update — has no index to ask, and is answered as {@link ColumnarStringTermQuery#term} answers it.
 */
public final class ColumnarIndexedTermQuery extends Query {

    private final String field;
    private final BytesRef term;
    private final boolean singleValued;
    private final ScanBudget budget;

    public ColumnarIndexedTermQuery(String field, BytesRef term, boolean singleValued, ScanBudget budget) {
        this.field = Objects.requireNonNull(field);
        this.term = BytesRef.deepCopyOf(Objects.requireNonNull(term));
        this.singleValued = singleValued;
        this.budget = Objects.requireNonNull(budget);
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
        final Weight scan = ColumnarStringTermQuery.term(field, term, singleValued, budget).createWeight(searcher, scoreMode, boost);
        return new ConstantScoreWeight(this, boost) {
            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                final IndexedColumnReader index = indexOf(context.reader());
                if (index == null) {
                    return scan.scorerSupplier(context);
                }
                final int ord = index.ordinalOf(term);
                if (ord < 0) {
                    return null;
                }
                final int docFreq = index.docFreq(ord);
                return new ConstantScoreScorerSupplier(score(), scoreMode, context.reader().maxDoc()) {
                    @Override
                    public long cost() {
                        return docFreq;
                    }

                    @Override
                    public DocIdSetIterator iterator(long leadCost) throws IOException {
                        return index.postings(ord, null);
                    }
                };
            }

            @Override
            public int count(LeafReaderContext context) throws IOException {
                final LeafReader reader = context.reader();
                // The index counts the documents of the segment, deleted or not.
                if (reader.numDocs() != reader.maxDoc()) {
                    return -1;
                }
                final IndexedColumnReader index = indexOf(reader);
                if (index == null) {
                    return -1;
                }
                final int ord = index.ordinalOf(term);
                return ord < 0 ? 0 : index.docFreq(ord);
            }

            @Override
            public boolean isCacheable(LeafReaderContext ctx) {
                return DocValues.isCacheable(ctx, field);
            }
        };
    }

    /** The index of the field in this segment, or null where it has none to ask. */
    private IndexedColumnReader indexOf(LeafReader reader) throws IOException {
        final FieldInfo info = reader.getFieldInfos().fieldInfo(field);
        if (info == null || info.getDocValuesType() != DocValuesType.BINARY) {
            return null;
        }
        final BinaryDocValues values = reader.getBinaryDocValues(field);
        return values instanceof IndexedColumnSource source ? source.indexed() : null;
    }

    @Override
    public void visit(QueryVisitor visitor) {
        if (visitor.acceptField(field)) {
            visitor.visitLeaf(this);
        }
    }

    @Override
    public String toString(String defaultField) {
        // A term need not be UTF-8, as for an ip field; Term.toString falls back to hex for those.
        return field + ":" + Term.toString(term);
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (other instanceof ColumnarIndexedTermQuery q) {
            return singleValued == q.singleValued && field.equals(q.field) && term.bytesEquals(q.term);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(getClass(), field, term, singleValued);
    }
}
