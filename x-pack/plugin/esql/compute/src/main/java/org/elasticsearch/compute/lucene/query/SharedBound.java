/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortOrder;

import java.util.List;

/**
 * The first sort key that the collectors of a request share a {@link SharedSortBound} on.
 *
 * @param field        the field of the first sort key
 * @param ascending    whether the first key sorts ascending
 * @param missingFirst whether documents without a value sort first
 * @param sortBound    the bound shared by the operators of the request
 */
record SharedBound(String field, boolean ascending, boolean missingFirst, SharedSortBound sortBound) {

    /**
     * The bound an operator that sorts on {@code sorts} shares with the other operators of the request, or {@code null} if
     * it shares none.
     */
    @Nullable
    static SharedBound of(List<SortBuilder<?>> sorts, @Nullable SharedSortBound sortBound) {
        // The other sort keys only order the rows that tie on the first one, so the bound only needs the first key
        if (sortBound != null
            && sortBound.sharedWith(sorts.size())
            && sorts.getFirst() instanceof FieldSortBuilder first
            && (first.missing() == null || "_last".equals(first.missing()) || "_first".equals(first.missing()))) {
            return new SharedBound(first.getFieldName(), first.order() == SortOrder.ASC, "_first".equals(first.missing()), sortBound);
        }
        return null;
    }

    /**
     * The bound on the first sort key, or {@code null} if there is none. Values equal to it can still be part of the top N.
     */
    @Nullable
    Long bound(DateFieldMapper.Resolution resolution) {
        return sortBound.bound(field, ascending, resolution);
    }

    /**
     * Offers the first sort key of the last row of a full top N.
     */
    void offer(DateFieldMapper.Resolution resolution, long value) {
        // Documents without a value sort with the extreme values, which aren't a bound
        if (value != Long.MIN_VALUE && value != Long.MAX_VALUE) {
            sortBound.offer(field, ascending, resolution, value);
        }
    }
}
