/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.analytics.aggregations;

import org.apache.lucene.index.IndexableField;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramTestUtils;
import org.elasticsearch.plugins.SearchPlugin;
import org.elasticsearch.search.aggregations.AggregatorTestCase;
import org.elasticsearch.xpack.analytics.AnalyticsPlugin;
import org.elasticsearch.xpack.analytics.mapper.ExponentialHistogramFieldMapper;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

public abstract class ExponentialHistogramAggregatorTestCase extends AggregatorTestCase {

    @Override
    protected List<SearchPlugin> getSearchPlugins() {
        return List.of(new AnalyticsPlugin());
    }

    protected static List<ExponentialHistogram> createRandomHistograms(int count) {
        return IntStream.range(0, count).mapToObj(i -> ExponentialHistogramTestUtils.randomHistogram()).toList();
    }

    public static void addHistogramDoc(
        RandomIndexWriter iw,
        String fieldName,
        @Nullable ExponentialHistogram histogram,
        IndexableField... additionalFields
    ) {
        try {
            if (histogram == null) {
                iw.addDocument(List.of(additionalFields));
            } else {
                List<IndexableField> docValues = ExponentialHistogramFieldMapper.buildDocValueFields(fieldName, histogram);
                iw.addDocument(Stream.concat(docValues.stream(), Arrays.stream(additionalFields)).toList());
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

}
