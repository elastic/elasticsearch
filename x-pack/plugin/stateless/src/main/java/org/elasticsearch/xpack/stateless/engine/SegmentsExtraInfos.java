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
///                                  the segment's files, e.g. `_0`) and valued by the segment's total size in bytes, as returned by
///                                  [org.apache.lucene.index.SegmentCommitInfo#sizeInBytes()]. The size accounts for all the files of the
///                                  segment, as returned by [org.apache.lucene.index.SegmentCommitInfo#files()]: the files of the segment
///                                  itself, and the generational files (e.g. deletes) that apply to it. Keeping the segments separate
///                                  (rather than a flat set of files) lets callers distinguish one merged segment from another.
public record SegmentsExtraInfos(@Nullable TimestampFieldValueRange timestampFieldValueRange, Map<String, Long> mergedSegmentSizesInBytes) {

    public static final SegmentsExtraInfos EMPTY = new SegmentsExtraInfos(null, Map.of());

    public SegmentsExtraInfos {
        assert mergedSegmentSizesInBytes.values().stream().allMatch(size -> size >= 0)
            : "negative merged segment size in " + mergedSegmentSizesInBytes;
        mergedSegmentSizesInBytes = Map.copyOf(mergedSegmentSizesInBytes);
    }
}
