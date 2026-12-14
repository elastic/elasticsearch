/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.queries;

import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.NumericDocValuesRangeQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.core.Nullable;

import java.util.function.Predicate;

/**
 * The values that a document must have on a numeric field to match a query, both ends inclusive.
 * <p>
 * A range filter on the primary field of an index sort matches one contiguous range of the documents of a segment. The two
 * methods that find the range of a query differ in what they promise about the other clauses of the query. {@link #required}
 * is for code that only needs a superset of the matching documents, and {@link #exact} is for code that needs the query to
 * match exactly the documents with a value in the range.
 */
public record SortFieldRange(long lower, long upper) {

    /** Every value. A document without a value is not in it. */
    public static final SortFieldRange ALL = new SortFieldRange(Long.MIN_VALUE, Long.MAX_VALUE);

    public SortFieldRange intersect(SortFieldRange other) {
        return new SortFieldRange(Math.max(lower, other.lower), Math.min(upper, other.upper));
    }

    /**
     * The values on {@code field} that every matching document must have, or {@code null} if the query does not require a range
     * on it. Other required clauses are allowed, so the documents in the range can be more than the matching ones. Several required
     * ranges are intersected. Only wrappers that keep the guarantee are looked through. For any other query the result is
     * {@code null}, which gives a wider range and is always safe.
     */
    @Nullable
    public static SortFieldRange required(Query query, String field) {
        if (query instanceof NumericDocValuesRangeQuery range) {
            return range.getField().equals(field) ? new SortFieldRange(range.lowerValue(), range.upperValue()) : null;
        }
        if (query instanceof ConstantScoreQuery constantScore) {
            return required(constantScore.getQuery(), field);
        }
        if (query instanceof BoostQuery boost) {
            return required(boost.getQuery(), field);
        }
        if (query instanceof BooleanQuery bool) {
            SortFieldRange range = null;
            for (BooleanClause clause : bool) {
                if (clause.occur() == BooleanClause.Occur.MUST || clause.occur() == BooleanClause.Occur.FILTER) {
                    SortFieldRange clauseRange = required(clause.query(), field);
                    if (clauseRange != null) {
                        range = range == null ? clauseRange : range.intersect(clauseRange);
                    }
                }
            }
            return range;
        }
        return null;
    }

    /**
     * The values on {@code field} that a document must have to match the query, if the query matches every document that has a value
     * in that range and no other document. That is a match-all query, a query for the documents that have a value, or a range on the
     * field, alone or in required clauses of a {@code bool} query that are all such queries. The result is {@code null} for any other
     * query, such as one with a clause on another field, an optional clause, or a negated clause.
     * <p>
     * A match-all query also matches documents without a value, so a caller that relies on the range must check that every
     * document has a value.
     */
    @Nullable
    public static SortFieldRange exact(Query query, String field) {
        return exact(query, field, q -> false);
    }

    /**
     * Like {@link #exact(Query, String)}, but a query for which {@code noFilter} is true is taken as matching every document that has a
     * value. The caller says so for queries that only the documents that it does not care about can fail, such as a check that a
     * field has one value, when the caller reads only segments where every document does.
     */
    @Nullable
    public static SortFieldRange exact(Query query, String field, Predicate<Query> noFilter) {
        if (noFilter.test(query) || query instanceof MatchAllDocsQuery) {
            return ALL;
        }
        if (query instanceof FieldExistsQuery exists) {
            return exists.getField().equals(field) ? ALL : null;
        }
        if (query instanceof NumericDocValuesRangeQuery range) {
            return range.getField().equals(field) ? new SortFieldRange(range.lowerValue(), range.upperValue()) : null;
        }
        if (query instanceof ConstantScoreQuery constantScore) {
            return exact(constantScore.getQuery(), field, noFilter);
        }
        if (query instanceof BoostQuery boost) {
            return exact(boost.getQuery(), field, noFilter);
        }
        if (query instanceof BooleanQuery bool) {
            SortFieldRange range = ALL;
            boolean hasClause = false;
            for (BooleanClause clause : bool) {
                if (clause.occur() != BooleanClause.Occur.MUST && clause.occur() != BooleanClause.Occur.FILTER) {
                    return null;
                }
                SortFieldRange clauseRange = exact(clause.query(), field, noFilter);
                if (clauseRange == null) {
                    return null;
                }
                range = range.intersect(clauseRange);
                hasClause = true;
            }
            return hasClause ? range : null;
        }
        return null;
    }
}
