/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene;

import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.elasticsearch.lucene.LuceneForks.checkForksAreValid;
import static org.elasticsearch.lucene.LuceneForks.checkForksForExpiry;
import static org.elasticsearch.lucene.LuceneForks.permanent;
import static org.elasticsearch.lucene.LuceneForks.workaround;

public class ServerLuceneForkTests extends ESTestCase {

    public static final List<LuceneForks.Fork> SERVER_FORKS = List.of(
        workaround(
            "org.elasticsearch.search.vectors.DenseVectorQuery",
            "apache/lucene#16377",
            11,
            0,
            0,
            "Remove the lazy initialisation of bulkScorer in DenseVectorScorer."
        ),
        workaround(
            "org.elasticsearch.index.store.FsDirectoryFactory",
            "apache/lucene#16970",
            11,
            0,
            0,
            "Remove FsDirectoryFactory.HybridDirectory#confineTempStoredFieldsIndex and its test."
        ),
        workaround(
            "org.elasticsearch.index.search.QueryTokenCacheAccountingFilter",
            "apache/lucene#17020",
            11,
            0,
            0,
            "Stop counting the term bytes of CharTermAttributeImpl, whose clone no longer copies them, "
                + "and drop the stale-bytes paragraph from the class Javadoc."
        ),
        workaround(
            "org.elasticsearch.index.query.IntervalsSourceProvider",
            "apache/lucene#17084",
            11,
            0,
            0,
            "Remove SizedSource, getSizedSource and Disjunction#groupByWidth, IntervalBuilder#analyzeTextWithWidth, "
                + "Combine#combineByPieceWidth, PiecesByWidth and UnexpandedIntervalsSource, "
                + "DisjunctionWidthGroupingTests, and the width tests in IntervalBuilderTests and IntervalQueryBuilderTests. "
                + "Only once Lucene also stops grouping where it can change matches (filters, and combinations with a "
                + "variable-width or repeated sub-source), otherwise keep getUngroupedSource and the rules in "
                + "Combine#getSizedSource."
        ),
        permanent("org.elasticsearch.lucene.comparators.XNumericComparator", "Elasticsearch-specific sort skipping behaviour"),
        permanent("org.elasticsearch.lucene.comparators.XLongComparator", "Elasticsearch-specific sort skipping behaviour"),
        permanent("org.elasticsearch.lucene.comparators.XUpdateableDocIdSetIterator", "Elasticsearch-specific sort skipping behaviour"),
        permanent("org.elasticsearch.common.lucene.search.XMoreLikeThis", "Elasticsearch-specific more-like-this behaviour")
    );

    public void testForks() {
        checkForksAreValid(SERVER_FORKS);
        checkForksForExpiry(SERVER_FORKS);
    }
}
