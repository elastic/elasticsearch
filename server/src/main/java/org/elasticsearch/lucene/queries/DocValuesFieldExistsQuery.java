/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.queries;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.ConstantScoreScorerSupplier;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;

import java.io.IOException;
import java.util.Objects;

/**
 * Matches the documents that have doc values for a field, never consulting norms. {@link FieldExistsQuery} prefers norms, which a
 * strictly columnar text field writes differently per indexing path, while its doc values are the same on every path.
 */
public final class DocValuesFieldExistsQuery extends Query {

    private final String field;

    public DocValuesFieldExistsQuery(String field) {
        this.field = Objects.requireNonNull(field);
    }

    public String getField() {
        return field;
    }

    @Override
    public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) {
        return new ConstantScoreWeight(this, boost) {
            @Override
            public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                final LeafReader reader = context.reader();
                final FieldInfo fieldInfo = reader.getFieldInfos().fieldInfo(field);
                if (fieldInfo == null || fieldInfo.getDocValuesType() == DocValuesType.NONE) {
                    return null;
                }
                // A supplier may be asked for more than one scorer, so this only probes; each iterator(leadCost) call makes its own.
                final DocIdSetIterator probe = FieldExistsQuery.getDocValuesDocIdSetIterator(field, reader);
                if (probe == null) {
                    return null;
                }
                final long cost = probe.cost();
                return new ConstantScoreScorerSupplier(score(), scoreMode, reader.maxDoc()) {
                    @Override
                    public DocIdSetIterator iterator(long leadCost) throws IOException {
                        return FieldExistsQuery.getDocValuesDocIdSetIterator(field, reader);
                    }

                    @Override
                    public long cost() {
                        return cost;
                    }
                };
            }

            @Override
            public boolean isCacheable(LeafReaderContext ctx) {
                return DocValues.isCacheable(ctx, field);
            }
        };
    }

    @Override
    public void visit(QueryVisitor visitor) {
        if (visitor.acceptField(field)) {
            visitor.visitLeaf(this);
        }
    }

    @Override
    public String toString(String defaultField) {
        return "DocValuesFieldExistsQuery(field=" + field + ")";
    }

    @Override
    public boolean equals(Object o) {
        return sameClassAs(o) && field.equals(((DocValuesFieldExistsQuery) o).field);
    }

    @Override
    public int hashCode() {
        return Objects.hash(classHash(), field);
    }
}
