/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.pipeline;

import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.AggregationBuilder;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.search.aggregations.BucketOrder;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.bucket.histogram.HistogramAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.histogram.InternalHistogram;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;

import static org.hamcrest.Matchers.equalTo;

/**
 * The pipeline pass of the final reduce builds the buckets of every aggregation on the path to a pipeline aggregation again. These
 * tests call {@link InternalAggregation#reducePipelines} on an already reduced tree, as the final reduce does, so that only the pipeline
 * pass runs.
 */
public class PipelineReduceTests extends ESTestCase {

    private static final int OUTER_BUCKETS = 40;
    private static final int MID_BUCKETS = 40;
    private static final int INNER_BUCKETS = 3;

    /**
     * Buckets that share their sub-aggregations, like the empty buckets of a {@code min_doc_count: 0} histogram, keep sharing one
     * reduced copy, so the pass builds about {@code 40 + 40 + 3} buckets, not {@code 40 + 40 * 40 + 40 * 40 * 3}.
     */
    public void testSharedSubAggregationsAreReducedOnce() {
        InternalHistogram outer = reducePipelines(nestedHistogramResult(true));

        InternalAggregations midAggs = assertSharedAfterFirstBucket(outer);
        InternalAggregations innerAggs = assertSharedAfterFirstBucket(midAggs.get("mid"));
        InternalHistogram inner = innerAggs.get("inner");
        SimpleValue cumulativeSum = inner.getBuckets().getLast().getAggregations().get("cumulative_sum");
        assertThat(cumulativeSum.value(), equalTo((double) INNER_BUCKETS));
    }

    public void testSharedSubAggregationsReduceToTheSameResultAsUnshared() {
        assertEquals(reducePipelines(nestedHistogramResult(false)), reducePipelines(nestedHistogramResult(true)));
    }

    private static InternalHistogram reducePipelines(InternalHistogram agg) {
        AggregatorFactories.Builder builders = new AggregatorFactories.Builder().addAggregator(nestedHistograms());
        AggregationReduceContext context = new AggregationReduceContext.ForFinal(null, null, () -> false, builders, count -> {}, null);
        return (InternalHistogram) agg.reducePipelines(agg, context, context.pipelineTreeRoot().subTree(agg.getName()));
    }

    /**
     * The {@code outer} and {@code mid} buckets are built again because a pipeline aggregation sits below them.
     */
    private static AggregationBuilder nestedHistograms() {
        return histogramBuilder("outer").subAggregation(
            histogramBuilder("mid").subAggregation(
                histogramBuilder("inner").subAggregation(new CumulativeSumPipelineAggregationBuilder("cumulative_sum", "_count"))
            )
        );
    }

    private static HistogramAggregationBuilder histogramBuilder(String name) {
        return new HistogramAggregationBuilder(name).field(name).interval(1);
    }

    private static InternalAggregations assertSharedAfterFirstBucket(InternalHistogram histogram) {
        List<InternalHistogram.Bucket> buckets = histogram.getBuckets();
        InternalAggregations shared = buckets.get(1).getAggregations();
        assertNotSame(shared, buckets.getFirst().getAggregations());
        for (InternalHistogram.Bucket bucket : buckets.subList(1, buckets.size())) {
            assertSame(shared, bucket.getAggregations());
        }
        return shared;
    }

    private static InternalHistogram nestedHistogramResult(boolean shared) {
        IntFunction<InternalAggregations> innerAggs = subAggs(
            shared,
            docCount -> histogram("inner", INNER_BUCKETS, docCount, bucket -> InternalAggregations.EMPTY)
        );
        IntFunction<InternalAggregations> midAggs = subAggs(shared, docCount -> histogram("mid", MID_BUCKETS, docCount, innerAggs));
        return histogram("outer", OUTER_BUCKETS, 1, midAggs);
    }

    /**
     * The first bucket has sub-aggregations of its own, like a bucket with documents. The others hold one tree between them, like the
     * empty buckets of a {@code min_doc_count: 0} histogram, or one tree each when {@code shared} is false.
     */
    private static IntFunction<InternalAggregations> subAggs(boolean shared, IntFunction<InternalHistogram> histogramWithDocCount) {
        InternalAggregations sharedAggs = InternalAggregations.from(histogramWithDocCount.apply(1));
        return bucket -> {
            if (bucket == 0) {
                return InternalAggregations.from(histogramWithDocCount.apply(2));
            }
            return shared ? sharedAggs : InternalAggregations.from(histogramWithDocCount.apply(1));
        };
    }

    private static InternalHistogram histogram(String name, int bucketCount, long docCount, IntFunction<InternalAggregations> subAggs) {
        List<InternalHistogram.Bucket> buckets = new ArrayList<>(bucketCount);
        for (int i = 0; i < bucketCount; i++) {
            buckets.add(new InternalHistogram.Bucket(i, docCount, DocValueFormat.RAW, subAggs.apply(i)));
        }
        return new InternalHistogram(name, buckets, BucketOrder.key(true), 1, null, DocValueFormat.RAW, false, Map.of());
    }
}
