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
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.SearchHeapPressureTestCase;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;

/**
 * The empty buckets of a {@code min_doc_count: 0} histogram share one set of sub-aggregations, so nested histograms of empty buckets
 * are small after the reduce: logically millions of buckets, but few objects. The final reduce must keep them shared, also when it
 * builds buckets again to run a pipeline aggregation below them, or it would allocate millions of bucket objects that no breaker
 * charges. The request breaker then rejects such a request after the reduce, because its estimate of the result counts a shared subtree
 * once for every bucket that holds it.
 * <p>
 * The node does not measure the real heap ({@code indices.breaker.total.use_real_memory: false}), as on nodes that turn it off, so the
 * parent breaker cannot stop a copy: only keeping the subtrees shared keeps the node alive.
 */
public class EmptyBucketPipelineReduceHeapPressureIT extends SearchHeapPressureTestCase {

    private static final String INDEX = "empty-buckets";
    private static final int TAGS = 20;
    private static final int SUBS = 3;
    /** The documents sit in the {@code x} bucket 20 and in the {@code z} bucket 10. */
    private static final int SMALL_X_MAX = 30;
    private static final int LARGE_X_MAX = 5000;
    private static final int LEAF_HEAVY_PARENT_MAX = 19_990;
    private static final int SMALL_LEAVES = 11;
    /**
     * 2000 parent buckets that share one histogram of 5000 leaves: logically 10 million buckets, while about 24000 count toward the
     * default {@code search.max_buckets} of 65536.
     */
    private static final int LARGE_LEAVES = 5000;

    @ClassRule
    public static ElasticsearchCluster cluster = heapConstrainedNode("256m").setting("indices.breaker.total.use_real_memory", "false")
        .build();

    @Override
    protected ElasticsearchCluster cluster() {
        return cluster;
    }

    /** One document per tag and sub, so each of them has a bucket whose histograms are almost all empty. */
    @Before
    public void indexDocuments() throws IOException {
        indexDocuments(INDEX, 1, """
            {"tag": {"type": "keyword"}, "sub": {"type": "keyword"}, "x": {"type": "long"}, "y": {"type": "long"},
             "z": {"type": "long"}, "id": {"type": "keyword"}}""", TAGS * SUBS, i -> Strings.format("""
            {"tag":"tag-%02d","sub":"sub-%d","x":20,"y":1,"z":10,"id":"id-%d"}""", i / SUBS, i % SUBS, i));
    }

    /**
     * With {@code x} up to 5000, each {@code tag} bucket expands to {@code SUBS * 499 * 6 * 51} innermost buckets. Without a pipeline
     * aggregation the final reduce returns the result as it is.
     */
    public void testSharedEmptyBucketsTripRequestBreaker() throws Exception {
        assertTripsOnlyWhenLarge(xMax -> nestedEmptyBucketSearch(xMax, false), SMALL_X_MAX, LARGE_X_MAX, "<reduce_aggs>");
    }

    /**
     * The {@code cumulative_sum} at the bottom makes the final reduce build every bucket on the path to it again, but buckets that share
     * their sub-aggregations keep sharing one copy.
     */
    public void testSharedEmptyBucketsWithPipelineTripRequestBreaker() throws Exception {
        assertTripsOnlyWhenLarge(xMax -> nestedEmptyBucketSearch(xMax, true), SMALL_X_MAX, LARGE_X_MAX, "<reduce_aggs>");
    }

    /**
     * The empty parent buckets share one histogram of empty buckets that holds a {@code cumulative_sum}. The pipeline aggregation runs
     * on it once, not once per parent bucket.
     */
    public void testSharedHistogramWithPipelineIsReducedOnce() throws Exception {
        assertTripsOnlyWhenLarge(EmptyBucketPipelineReduceHeapPressureIT::leafHeavySearch, SMALL_LEAVES, LARGE_LEAVES, "<reduce_aggs>");
    }

    private static Request leafHeavySearch(int leaves) {
        return searchWithoutAggsInResponse(Strings.format("""
            {
              "size": 0,
              "aggs": {
                "x": {
                  "histogram": {"field": "x", "interval": 10, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": %d}},
                  "aggs": {
                    "z": {
                      "histogram": {"field": "z", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": %d}},
                      "aggs": {
                        "running": {"cumulative_sum": {"buckets_path": "_count"}}
                      }
                    }
                  }
                }
              }
            }
            """, LEAF_HEAVY_PARENT_MAX, leaves - 1));
    }

    /**
     * {@code terms > terms > histogram > histogram > histogram} with a {@code cardinality} at each histogram level, and optionally a
     * {@code cumulative_sum} in the innermost histogram.
     */
    private static Request nestedEmptyBucketSearch(int xMax, boolean withPipeline) {
        String pipeline = withPipeline ? """
            ,
            "running": {"cumulative_sum": {"buckets_path": "_count"}}""" : "";
        return searchWithoutAggsInResponse(Strings.format("""
            {
              "size": 0,
              "aggs": {
                "tag": {
                  "terms": {"field": "tag", "size": %d},
                  "aggs": {
                    "sub": {
                      "terms": {"field": "sub", "size": %d},
                      "aggs": {
                        "x": {
                          "histogram": {"field": "x", "interval": 10, "min_doc_count": 0, "extended_bounds": {"min": 25, "max": %d}},
                          "aggs": {
                            "ids": {"cardinality": {"field": "id"}},
                            "y": {
                              "histogram": {"field": "y", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": 5}},
                              "aggs": {
                                "ids": {"cardinality": {"field": "id"}},
                                "z": {
                                  "histogram": {"field": "z", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": 50}},
                                  "aggs": {
                                    "ids": {"cardinality": {"field": "id"}}%s
                                  }
                                }
                              }
                            }
                          }
                        }
                      }
                    }
                  }
                }
              }
            }
            """, TAGS, SUBS, xMax, pipeline));
    }

    private static Request searchWithoutAggsInResponse(String body) {
        Request search = search(INDEX, body);
        search.addParameter("error_trace", "true");
        // Only whether the request succeeds matters, and the response of a large request would hold millions of buckets.
        search.addParameter("filter_path", "-aggregations");
        return search;
    }
}
