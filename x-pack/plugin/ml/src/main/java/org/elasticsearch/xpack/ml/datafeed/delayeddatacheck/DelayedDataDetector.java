/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.delayeddatacheck;

import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor.DocCounts;

import java.util.List;
import java.util.Map;

public interface DelayedDataDetector {
    List<DelayedDataDetectorFactory.BucketWithMissingData> detectMissingData(long endingTimeStamp);

    long getWindow();

    /**
     * Records the documents counted at search time by a search run that finished without an error. The run covers {@code [startMs, ...)}
     * and the counts are keyed by job bucket start. A detector that cannot use them ignores them.
     */
    default void recordSearchRun(long startMs, Map<Long, DocCounts> countsByBucket) {}

    /**
     * Records that a run failed and may have posted part of its data. The check treats its buckets as it does without counts.
     */
    default void markCountsUnknown(long startMs, long endMs) {}
}
