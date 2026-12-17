/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;

import java.util.Map;

/// Information read from a subset of the segments of a commit.
///
/// @param timestampFieldValueRange the range of the values of the timestamp field across the segments, or `null` if no segment
///                                 contributes any value (or if there is no timestamp field)
/// @param mergedSegmentSizesInBytes the segments that were created by a merge, i.e. whose `source` diagnostic is
///                                  [org.apache.lucene.index.IndexWriter#SOURCE_MERGE], keyed by segment name (the common prefix of all
///                                  the segment's files, e.g. `_0`) and valued by the total size in bytes of the segment's own files, as
///                                  returned by [org.apache.lucene.index.SegmentInfo#files()]. Generational files (e.g. deletes or doc
///                                  values updates) are excluded on purpose: they can be flushed after the merged segment is warmed and
///                                  before the commit is created, so including them would make the size inconsistent with the one seen
///                                  when the merged segment was warmed.
public record LuceneSegmentsMetadata(
    @Nullable TimestampFieldValueRange timestampFieldValueRange,
    Map<String, Long> mergedSegmentSizesInBytes
) {

    public static final LuceneSegmentsMetadata EMPTY = new LuceneSegmentsMetadata(null, Map.of());

    public LuceneSegmentsMetadata {
        assert mergedSegmentSizesInBytes.values().stream().allMatch(size -> size > 0)
            : "non-positive merged segment size in " + mergedSegmentSizesInBytes;
        mergedSegmentSizesInBytes = Map.copyOf(mergedSegmentSizesInBytes);
    }
}
