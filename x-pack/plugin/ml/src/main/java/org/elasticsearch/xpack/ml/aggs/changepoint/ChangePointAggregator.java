/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.aggs.changepoint;

import org.elasticsearch.search.aggregations.AggregationReduceContext;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.pipeline.BucketHelpers;
import org.elasticsearch.search.aggregations.pipeline.SiblingPipelineAggregator;
import org.elasticsearch.xpack.core.ml.aggs.MlAggsHelper;
import org.elasticsearch.xpack.core.ml.aggs.changepoint.ChangeType;
import org.elasticsearch.xpack.core.ml.aggs.changepoint.EventDetector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.elasticsearch.xpack.core.ml.aggs.MlAggsHelper.extractBucket;
import static org.elasticsearch.xpack.core.ml.aggs.MlAggsHelper.extractDoubleBucketedValues;

public class ChangePointAggregator extends SiblingPipelineAggregator {

    private final BucketHelpers.GapPolicy gapPolicy;

    public ChangePointAggregator(String name, String bucketsPath, BucketHelpers.GapPolicy gapPolicy, Map<String, Object> metadata) {
        super(name, new String[] { bucketsPath }, metadata);
        this.gapPolicy = gapPolicy;
    }

    @Override
    public InternalAggregation doReduce(InternalAggregations aggregations, AggregationReduceContext context) {
        Optional<MlAggsHelper.DoubleBucketValues> maybeBucketValues = extractDoubleBucketedValues(
            bucketsPaths()[0],
            aggregations,
            gapPolicy,
            true
        );
        if (maybeBucketValues.isEmpty()) {
            return new InternalChangePointAggregation(
                name(),
                metadata(),
                List.of((ChangePointBucket) null),
                List.of(new ChangeType.Indeterminable("unable to find valid bucket values in bucket path [" + bucketsPaths()[0] + "]"))
            );
        }
        MlAggsHelper.DoubleBucketValues bucketValues = maybeBucketValues.get();

        EventDetector eventDetector = new EventDetector();
        List<ChangeType> events = eventDetector.detect(bucketValues);
        List<ChangePointBucket> changePointBuckets = new ArrayList<>();
        for (ChangeType c : events) {
            // It's important we preserve a one-to-one correspondence between the events and the
            // buckets, so we add null for any non-change events.
            if (c.isChange()) {
                changePointBuckets.add(
                    extractBucket(bucketsPaths()[0], aggregations, c.changePoint()).map(
                        b -> new ChangePointBucket(b.getKey(), b.getDocCount(), b.getAggregations())
                    ).orElse(null)
                );
            } else {
                changePointBuckets.add(null);
            }
        }

        return new InternalChangePointAggregation(name(), metadata(), changePointBuckets, events);
    }
}
