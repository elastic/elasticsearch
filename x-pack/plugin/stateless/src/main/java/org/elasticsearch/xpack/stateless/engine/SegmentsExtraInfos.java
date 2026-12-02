/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.stateless.commits.TimestampFieldValueRange;

import java.util.Set;

/// Information read from a subset of the segments of a commit.
///
/// @param timestampFieldValueRange the range of the values of the timestamp field across the segments, or `null` if no segment
///                                 contributes any value (or if there is no timestamp field)
/// @param mergedSegmentFiles the names of the files of the segments that were created by a merge, i.e. whose `source` diagnostic is
///                           [org.apache.lucene.index.IndexWriter#SOURCE_MERGE]. These are all the files of such a segment, as returned
///                           by [org.apache.lucene.index.SegmentCommitInfo#files()]: the files of the segment itself, and the generational
///                           files (e.g. deletes) that apply to it.
/// @param mergedSegmentFilesSizeInBytes the total size of the `mergedSegmentFiles`, as returned by
///                                      [org.apache.lucene.index.SegmentCommitInfo#sizeInBytes()] for each of the merged segments
public record SegmentsExtraInfos(
    @Nullable TimestampFieldValueRange timestampFieldValueRange,
    Set<String> mergedSegmentFiles,
    long mergedSegmentFilesSizeInBytes
) {

    public static final SegmentsExtraInfos EMPTY = new SegmentsExtraInfos(null, Set.of(), 0L);

    public SegmentsExtraInfos {
        assert mergedSegmentFilesSizeInBytes >= 0 : mergedSegmentFilesSizeInBytes;
        assert mergedSegmentFiles.isEmpty() == false || mergedSegmentFilesSizeInBytes == 0L
            : "no merged segment files but a size of [" + mergedSegmentFilesSizeInBytes + "]";
        mergedSegmentFiles = Set.copyOf(mergedSegmentFiles);
    }
}
