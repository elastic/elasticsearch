/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.heappressure;

import org.elasticsearch.client.Request;
import org.elasticsearch.common.Strings;
import org.elasticsearch.search.aggregations.bucket.terms.IncludeExclude;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.SearchHeapPressureTestCase;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.function.IntFunction;

/**
 * Aggregations that keep a bit set as large as the shard, so that a request with many of them can hold more than the heap:
 * <ul>
 * <li>{@code significant_terms} with a {@code background_filter}: {@code FilterableTermsEnum} keeps a bit set of the filter's matches,
 * {@code maxDoc} bits per segment, from the first background frequency that is looked up until the aggregator is released. It runs the
 * filter on an uncached searcher that shares the request circuit breaker, and the breaker is charged for the bit sets under
 * {@code significant-terms-background}. A numeric field keeps no bit set, since each of its background frequencies is counted with a
 * query of its own;
 * <li>{@code terms} with {@code include}: the accepted global ordinals are a {@code LongBitSet} of one bit per distinct value of the field,
 * kept by the aggregator. They are charged under {@link IncludeExclude#ACCEPTED_ORDINALS_LABEL}, so these cases must trip under it.
 * </ul>
 * Each case is one request of {@link #AGGS} aggregations over one segment of {@link #DOCS} documents, about 62kb of bit set each and more
 * than the heap in total. The query selects few documents, so that collecting them costs next to nothing. A case passes if the request
 * either succeeds or is rejected by a circuit breaker and the node survives, except for a case whose bit sets are charged and held at the
 * same time, which must be rejected under the label they are charged with.
 */
public class AggregationBitsetHeapPressureIT extends SearchHeapPressureTestCase {

    private static final String INDEX = "aggregation-bitset-heap-pressure";
    /** Indexed only by {@link #testSignificantNumericTermsBackgroundFiltersUnderOneParent}, so that the other cases run as before. */
    private static final String NUMERIC_INDEX = "aggregation-bitset-heap-pressure-numeric";
    private static final int DOCS = 500_000;
    private static final int TAGS = 10;
    // One document in SELECTED matches the query.
    private static final int SELECTED = 1000;
    private static final int AGGS = 4000;
    private static final int FEW_AGGS = 20;

    @ClassRule
    public static ElasticsearchCluster cluster = heapConstrainedNode("256m").setting("thread_pool.search.size", "4")
        .setting("indices.queries.cache.size", "0%")
        .build();

    @Override
    protected ElasticsearchCluster cluster() {
        return cluster;
    }

    @Before
    public void indexDocuments() throws IOException {
        indexDocuments(INDEX, 1, """
            {
              "tag": {"type": "keyword"},
              "k": {"type": "keyword"},
              "sel": {"type": "boolean"},
              "n": {"type": "long"}
            }""", DOCS, i -> Strings.format("""
            {"tag":"tag-%d","k":"k-%06d","sel":%s,"n":%d}""", i % TAGS, i, i % SELECTED == 0, i));
    }

    /** Each aggregation has its own background filter, which matches nearly every document. */
    public void testSignificantTermsBackgroundFilters() throws IOException {
        assertOnlyTripsOrSucceeds(n -> search(INDEX, searchBody(aggs(n, i -> Strings.format("""
            {"significant_terms": {"field": "tag", "size": 1, "min_doc_count": 1,
              "background_filter": {"range": {"n": {"gte": %d}}}}}""", i)))));
    }

    /**
     * The aggregations of {@link #testSignificantTermsBackgroundFilters} under one parent aggregation. At the top level each is released
     * as soon as it is built, and its bit set with it, so that request holds one bit set at a time. Under a parent they are released
     * together once all of them are built, so their bit sets add up to more than the heap, and the request circuit breaker, which is
     * charged for them, must reject the request.
     */
    public void testSignificantTermsBackgroundFiltersUnderOneParent() throws IOException {
        assertTripsOnlyWhenLarge(n -> search(INDEX, searchBody(underOneParent(aggs(n, i -> Strings.format("""
            {"significant_terms": {"field": "tag", "size": 1, "min_doc_count": 1,
              "background_filter": {"range": {"n": {"gte": %d}}}}}""", i))))), FEW_AGGS, AGGS, "significant-terms-background");
    }

    /**
     * Like {@link #testSignificantTermsBackgroundFiltersUnderOneParent}, on a numeric field. Its term query is not a {@code TermQuery},
     * so no terms enum, and so no bit set, is kept. Instead each background frequency is counted with a query of its own, the term
     * AND-ed with the background filter, on a plain {@code IndexSearcher}, once per bucket. {@code n} has no doc values here, so the
     * filter's range can only run on the points and collects its matches into a set as large as the shard on every count, rather than
     * checking the doc values of the documents the term leads with. Those sets are not kept from one count to the next, and none of
     * them is charged, so the request may succeed or trip on what else it charges.
     */
    public void testSignificantNumericTermsBackgroundFiltersUnderOneParent() throws IOException {
        indexDocuments(NUMERIC_INDEX, 1, """
            {
              "tag": {"type": "integer"},
              "sel": {"type": "boolean"},
              "n": {"type": "long", "doc_values": false}
            }""", DOCS, i -> Strings.format("""
            {"tag":%d,"sel":%s,"n":%d}""", i % TAGS, i % SELECTED == 0, i));
        assertOnlyTripsOrSucceeds(n -> search(NUMERIC_INDEX, searchBody(underOneParent(aggs(n, i -> Strings.format("""
            {"significant_terms": {"field": "tag", "size": 1, "min_doc_count": 1,
              "background_filter": {"range": {"n": {"gte": %d}}}}}""", i))))));
    }

    /** Each aggregation includes one value of {@code k}, which has a distinct value per document. */
    public void testTermsIncludeLists() throws IOException {
        assertTripsOnlyWhenLarge(
            n -> search(INDEX, searchBody(aggs(n, i -> Strings.format("""
                {"terms": {"field": "k", "size": 1, "include": ["k-%06d"]}}""", i * SELECTED)))),
            FEW_AGGS,
            AGGS,
            IncludeExclude.ACCEPTED_ORDINALS_LABEL
        );
    }

    /** As {@link #testTermsIncludeLists}, with the value written as a pattern, which always keeps one bit per value of the field. */
    public void testTermsIncludePatterns() throws IOException {
        assertTripsOnlyWhenLarge(
            n -> search(INDEX, searchBody(aggs(n, i -> Strings.format("""
                {"terms": {"field": "k", "size": 1, "include": "k-%06d"}}""", i * SELECTED)))),
            FEW_AGGS,
            AGGS,
            IncludeExclude.ACCEPTED_ORDINALS_LABEL
        );
    }

    /**
     * Control for {@link #testTermsIncludeLists}: the same aggregations on {@code tag}, which has {@link #TAGS} values, so that their bit
     * sets are tiny, fit. Without {@code include} the aggregation would collect into arrays of one entry per value instead, which are
     * charged and trip the breaker for {@code k}, so the control keeps it.
     */
    public void testTermsIncludeListsOnFewValues() throws IOException {
        assertSucceeds(search(INDEX, searchBody(aggs(AGGS, i -> Strings.format("""
            {"terms": {"field": "tag", "size": 1, "include": ["tag-%d"]}}""", i % TAGS)))));
    }

    private void assertOnlyTripsOrSucceeds(IntFunction<Request> request) throws IOException {
        assertTripsOnlyWhenLarge(request, FEW_AGGS, AGGS, null);
    }

    /** Makes {@code aggs} the sub-aggregations of one aggregation that has a single bucket of every document the query selects. */
    private static String underOneParent(String aggs) {
        return Strings.format("""
            "all": {"filter": {"match_all": {}}, "aggs": {%s}}""", aggs);
    }

    private static String searchBody(String aggs) {
        return Strings.format("""
            {"size": 0, "query": {"term": {"sel": true}}, "aggs": {%s}}
            """, aggs);
    }

    private static String aggs(int count, IntFunction<String> agg) {
        StringBuilder aggs = new StringBuilder();
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                aggs.append(',');
            }
            aggs.append("\"a").append(i).append("\":").append(agg.apply(i));
        }
        return aggs.toString();
    }
}
