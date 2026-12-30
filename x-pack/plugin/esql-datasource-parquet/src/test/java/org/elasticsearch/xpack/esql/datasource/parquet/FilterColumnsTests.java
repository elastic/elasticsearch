/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.LogicalInverseRewriter;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.elasticsearch.test.ESTestCase;

import java.util.Set;

public class FilterColumnsTests extends ESTestCase {

    private static final Operators.LongColumn A = FilterApi.longColumn("a");
    private static final Operators.LongColumn B = FilterApi.longColumn("b.c");
    private static final Operators.LongColumn C = FilterApi.longColumn("d");

    /** A {@code not} is given as it is: {@code FilterCompat.get} rewrites it away, so a read never shows this arm. */
    public void testColumnsOfEveryPartOfAPredicate() {
        FilterPredicate predicate = FilterApi.and(
            FilterApi.or(FilterApi.eq(A, 1L), FilterApi.not(FilterApi.gtEq(B, 2L))),
            FilterApi.in(C, Set.of(3L, 4L))
        );
        assertEquals(Set.of(ColumnPath.get("a"), ColumnPath.get("b", "c"), ColumnPath.get("d")), FilterColumns.of(predicate));
        assertEquals(Set.of(ColumnPath.get("b", "c")), FilterColumns.of(FilterApi.not(FilterApi.lt(B, 2L))));
        assertEquals(
            Set.of(ColumnPath.get("a"), ColumnPath.get("d")),
            FilterColumns.of(FilterApi.or(FilterApi.notEq(A, 1L), FilterApi.ltEq(C, 5L)))
        );
    }

    /** One column each, for the comparisons and sets that the test above does not use. */
    public void testColumnOfEachKindOfLeaf() {
        assertEquals(Set.of(ColumnPath.get("a")), FilterColumns.of(FilterApi.gt(A, 1L)));
        assertEquals(Set.of(ColumnPath.get("b", "c")), FilterColumns.of(FilterApi.notIn(B, Set.of(1L, 2L))));
        assertEquals(Set.of(ColumnPath.get("d")), FilterColumns.of(FilterApi.contains(FilterApi.eq(C, 1L))));
        Operators.UserDefined<Long, Any> userDefined = FilterApi.userDefined(A, Any.class);
        assertEquals(Set.of(ColumnPath.get("a")), FilterColumns.of(userDefined));
        assertEquals(Set.of(ColumnPath.get("a")), FilterColumns.of(LogicalInverseRewriter.rewrite(FilterApi.not(userDefined))));
    }

    /** Keeps everything; only its column matters here. */
    public static final class Any extends UserDefinedPredicate<Long> {
        @Override
        public boolean keep(Long value) {
            return true;
        }

        @Override
        public boolean canDrop(Statistics<Long> statistics) {
            return false;
        }

        @Override
        public boolean inverseCanDrop(Statistics<Long> statistics) {
            return false;
        }
    }
}
