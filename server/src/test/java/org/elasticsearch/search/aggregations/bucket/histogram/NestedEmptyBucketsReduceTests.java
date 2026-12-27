/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.bucket.histogram;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.search.aggregations.Aggregation;
import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.AggregatorFactories;
import org.elasticsearch.search.aggregations.AggregatorTestCase;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.InternalMultiBucketAggregation;
import org.elasticsearch.search.aggregations.MultiBucketConsumerService.MultiBucketConsumer;
import org.elasticsearch.search.aggregations.PipelineAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.MinAggregationBuilder;
import org.elasticsearch.search.aggregations.pipeline.CumulativeSumPipelineAggregationBuilder;
import org.elasticsearch.search.aggregations.pipeline.MaxBucketPipelineAggregationBuilder;
import org.elasticsearch.search.aggregations.pipeline.SimpleValue;

import java.io.IOException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Empty buckets added by {@code min_doc_count: 0} share a single sub-aggregation tree, and the bucket consumer charges
 * for that tree once. The final reduce must keep it shared when no pipeline aggregation applies inside it; copying it
 * per empty bucket multiplies with every nested level and allocates far more buckets than were charged.
 */
public class NestedEmptyBucketsReduceTests extends AggregatorTestCase {

    /**
     * 10 outer + (5 mid + 5 inner + 5 inner shared by the empty mids) under the non-empty outer bucket + (5 mid + 5 inner) shared by
     * the 9 empty outer buckets. Unshared, the tree holds 10 + 50 + 250.
     */
    private static final int DISTINCT_BUCKETS = 35;

    public void testNestedEmptyBucketsStayShared() throws Exception {
        InternalHistogram histogram = searchAndReduceNested(null, null);
        assertEquals(DISTINCT_BUCKETS, countDistinctBuckets(histogram));
    }

    /**
     * A sibling pipeline aggregation next to {@code mid} builds the {@code outer} buckets again to add its result, but not the
     * sub-aggregations they share.
     */
    public void testNestedEmptyBucketsStaySharedWithSiblingPipeline() throws Exception {
        InternalHistogram histogram = searchAndReduceNested(new MaxBucketPipelineAggregationBuilder("max_mid", "mid>_count"), null);
        assertNotNull(histogram.getBuckets().getFirst().getAggregations().get("max_mid"));
        assertEquals(DISTINCT_BUCKETS, countDistinctBuckets(histogram));
    }

    /**
     * A pipeline aggregation in {@code inner} builds every bucket on the path to it again. Shared sub-aggregations are built once.
     */
    public void testNestedEmptyBucketsStaySharedWithPipelineBelowThem() throws Exception {
        InternalHistogram histogram = searchAndReduceNested(null, new CumulativeSumPipelineAggregationBuilder("cumulative_sum", "_count"));
        InternalHistogram mid = histogram.getBuckets().getFirst().getAggregations().get("mid");
        InternalHistogram inner = mid.getBuckets().getFirst().getAggregations().get("inner");
        SimpleValue cumulativeSum = inner.getBuckets().getLast().getAggregations().get("cumulative_sum");
        assertThat(cumulativeSum.value(), equalTo(1.0));
        assertEquals(DISTINCT_BUCKETS, countDistinctBuckets(histogram));
    }

    /**
     * Six nested histograms of 100, 200, 1, 400, 100 and 200 keys without a pipeline aggregation, over one document. The reduced result
     * stands for about 160 billion buckets, and a copy of the sub-aggregations of every bucket of the five outer levels would be about
     * 800 million buckets. This doesn't use {@link #searchAndReduce}, which serializes the result one bucket at a time.
     */
    public void testSixNestedHistogramsStayShared() throws IOException {
        int[] keys = { 100, 200, 1, 400, 100, 200 };
        HistogramAggregationBuilder histograms = null;
        MappedFieldType[] fieldTypes = new MappedFieldType[keys.length];
        Document doc = new Document();
        for (int level = keys.length - 1; level >= 0; level--) {
            String name = "l" + level;
            HistogramAggregationBuilder histogram = new HistogramAggregationBuilder(name).field(name)
                .interval(1)
                .minDocCount(0)
                .extendedBounds(0, keys[level] - 1);
            histograms = histograms == null ? histogram : histogram.subAggregation(histograms);
            fieldTypes[level] = longField(name);
            doc.add(new SortedNumericDocValuesField(name, 0));
        }
        AggregatorFactories.Builder builders = new AggregatorFactories.Builder().addAggregator(histograms);
        // A level is built once on the path of the document, and once below the empty buckets of each level above that has any.
        int distinctBuckets = 0;
        int timesBuilt = 1;
        for (int levelKeys : keys) {
            distinctBuckets += levelKeys * timesBuilt;
            if (levelKeys > 1) {
                timesBuilt++;
            }
        }
        int expectedDistinctBuckets = distinctBuckets;

        withAggregator(histograms, Queries.ALL_DOCS_INSTANCE, w -> w.addDocument(doc), (reader, aggregator) -> {
            aggregator.preCollection();
            new IndexSearcher(reader).search(Queries.ALL_DOCS_INSTANCE, singleThreadedCollectorManager(aggregator.asCollector()));
            aggregator.postCollection();
            InternalAggregations shardResult = InternalAggregations.from(aggregator.buildTopLevel());

            InternalAggregations reduced = InternalAggregations.topLevelReduce(
                List.of(shardResult),
                new AggregationReduceContext.ForFinal(BigArrays.NON_RECYCLING_INSTANCE, null, () -> false, builders, b -> {}, null)
            );
            InternalHistogram outermost = reduced.get("l0");
            assertThat(outermost.getBuckets(), hasSize(keys[0]));
            assertEquals(expectedDistinctBuckets, countDistinctBuckets(outermost));
        }, fieldTypes);
    }

    /**
     * {@code outer > mid > inner} histograms with {@code min_doc_count: 0} over one document, so all but one bucket per level is empty.
     */
    private InternalHistogram searchAndReduceNested(
        @Nullable PipelineAggregationBuilder outerPipeline,
        @Nullable PipelineAggregationBuilder innerPipeline
    ) throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter w = new RandomIndexWriter(random(), dir)) {
            Document doc = new Document();
            doc.add(new SortedNumericDocValuesField("outer", 0));
            doc.add(new SortedNumericDocValuesField("mid", 0));
            doc.add(new SortedNumericDocValuesField("inner", 0));
            w.addDocument(doc);

            HistogramAggregationBuilder inner = new HistogramAggregationBuilder("inner").field("inner")
                .interval(1)
                .minDocCount(0)
                .extendedBounds(0, 4)
                .subAggregation(new MinAggregationBuilder("min").field("inner"));
            if (innerPipeline != null) {
                inner.subAggregation(innerPipeline);
            }
            HistogramAggregationBuilder mid = new HistogramAggregationBuilder("mid").field("mid")
                .interval(1)
                .minDocCount(0)
                .extendedBounds(0, 4)
                .subAggregation(inner);
            HistogramAggregationBuilder outer = new HistogramAggregationBuilder("outer").field("outer")
                .interval(1)
                .minDocCount(0)
                .extendedBounds(0, 9)
                .subAggregation(mid);
            if (outerPipeline != null) {
                outer.subAggregation(outerPipeline);
            }

            try (IndexReader reader = w.getReader()) {
                InternalHistogram histogram = searchAndReduce(
                    reader,
                    new AggTestConfig(outer, longField("outer"), longField("mid"), longField("inner"))
                );
                assertThat(histogram.getBuckets(), hasSize(10));
                return histogram;
            }
        }
    }

    /**
     * The default check compares the consumer against the logical bucket count, which counts the shared empty
     * sub-aggregation tree once per bucket. Compare against the buckets actually allocated instead.
     */
    @Override
    protected void doAssertReducedMultiBucketConsumer(Aggregation agg, MultiBucketConsumer bucketConsumer) {
        assertEquals(countDistinctBuckets((InternalAggregation) agg), bucketConsumer.getCount());
    }

    private static int countDistinctBuckets(InternalAggregation agg) {
        return countDistinctBuckets(agg, Collections.newSetFromMap(new IdentityHashMap<>()));
    }

    private static int countDistinctBuckets(InternalAggregation agg, Set<Object> seen) {
        int count = 0;
        if (agg instanceof InternalMultiBucketAggregation<?, ?> multi) {
            for (InternalMultiBucketAggregation.InternalBucket bucket : multi.getBuckets()) {
                if (seen.add(bucket)) {
                    count++;
                    for (InternalAggregation sub : bucket.getAggregations()) {
                        count += countDistinctBuckets(sub, seen);
                    }
                }
            }
        }
        return count;
    }
}
