/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReader;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.core.Nullable;

import java.util.Arrays;

/**
 * The windows of a segment: runs of consecutive documents that its doc values fetch and decode as a whole, such as the row groups of a
 * segment that serves a Parquet file. Two slices that share a window both pay for all of it, so {@link LuceneSliceQueue} cuts a segment
 * that has windows at their boundaries (see {@link LuceneSliceQueue.PartitioningStrategy#DOC}).
 *
 * <p>A format that decodes in windows records their sizes on the segment when it writes it, with {@link #record}. The record is an
 * attribute of the {@link SegmentInfo}, which a format may set while it writes, so reading it costs nothing when slices are planned:
 * no doc values are opened. A segment without the record has no windows, and is cut anywhere.
 */
public final class DocWindows {

    /** The attribute of the {@link SegmentInfo}: the number of documents of each window, in document order, comma separated. */
    public static final String ATTRIBUTE = "es.doc_windows";

    private DocWindows() {}

    /**
     * Records the windows of a segment that is being written.
     *
     * @param windowDocs the number of documents of each window, in document order; together they are all documents of the segment
     */
    public static void record(SegmentInfo info, int[] windowDocs) {
        StringBuilder value = new StringBuilder();
        for (int i = 0; i < windowDocs.length; i++) {
            if (i > 0) {
                value.append(',');
            }
            value.append(windowDocs[i]);
        }
        info.putAttribute(ATTRIBUTE, value.toString());
    }

    /**
     * The first document of each window of the segment of {@code reader}, ascending and starting at {@code 0}, or {@code null} if the
     * reader is not a segment or its segment has no windows.
     */
    @Nullable
    public static int[] starts(LeafReader reader) {
        SegmentReader segment = Lucene.tryUnwrapSegmentReader(reader);
        if (segment == null) {
            return null;
        }
        return parse(segment.getSegmentInfo().info.getAttribute(ATTRIBUTE), reader.maxDoc());
    }

    /**
     * The starts of the windows of a recorded value, or {@code null} if there is none or it does not describe exactly
     * {@code maxDoc} documents: a record that disagrees with its segment is ignored rather than trusted.
     */
    @Nullable
    static int[] parse(@Nullable String value, int maxDoc) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        String[] sizes = value.split(",");
        int[] starts = new int[sizes.length];
        long next = 0;
        int count = 0;
        try {
            for (String size : sizes) {
                int docs = Integer.parseInt(size);
                if (docs < 0) {
                    return null;
                }
                if (docs > 0) {
                    // an empty window has no documents to cut at
                    starts[count++] = (int) next;
                }
                next += docs;
            }
        } catch (NumberFormatException e) {
            return null;
        }
        return next == maxDoc && count > 0 ? Arrays.copyOf(starts, count) : null;
    }
}
