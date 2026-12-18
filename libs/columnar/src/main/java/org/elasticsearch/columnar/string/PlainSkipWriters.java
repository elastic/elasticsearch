/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;

import java.io.Closeable;
import java.io.IOException;

/**
 * The writers of the skip regions of one plain column: the one that serves terms and order, and the one that bounds the
 * chunks. Both take the same slots, so the column is read once.
 */
final class PlainSkipWriters implements Closeable {

    /** Where the regions went, each null where the column records none. */
    record Regions(StringColumnMetadata.Plain.Skipper skipper, StringColumnMetadata.Plain.Skipper chunkRanges) {}

    private final PlainSkipKind.Writer region;
    private final PlainSkipKind.Writer chunkRanges;

    private PlainSkipWriters(PlainSkipKind.Writer region, PlainSkipKind.Writer chunkRanges) {
        this.region = region;
        this.chunkRanges = chunkRanges;
    }

    /** The writers the plan asks for, or null if it asks for none. */
    static PlainSkipWriters open(
        PlainWritePlan plan,
        StringColumnOptions options,
        Directory directory,
        IOContext context,
        String dataName,
        long numValues
    ) throws IOException {
        if (plan.capturesBounds() == false) {
            return null;
        }
        PlainSkipKind.Writer region = null;
        PlainSkipKind.Writer chunkRanges = null;
        try {
            if (plan.skipKind() != null) {
                region = plan.skipKind().newWriter(directory, context, dataName, numValues);
            }
            if (plan.chunkRanges()) {
                chunkRanges = ChunkRangeSkip.forWriting(options.chunkRangeOptions().boundBytes())
                    .newWriter(directory, context, dataName, numValues);
            }
        } catch (IOException | RuntimeException e) {
            IOUtils.closeWhileHandlingException(region, chunkRanges);
            throw e;
        }
        return new PlainSkipWriters(region, chunkRanges);
    }

    void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException {
        if (region != null) {
            region.add(address, doc, chunk, value, repeat);
        }
        if (chunkRanges != null) {
            chunkRanges.add(address, doc, chunk, value, repeat);
        }
    }

    void addRepeat(long address, int doc, int chunk, BytesRef previous) throws IOException {
        if (region != null) {
            region.addRepeat(address, doc, chunk, previous);
        }
        if (chunkRanges != null) {
            chunkRanges.addRepeat(address, doc, chunk, previous);
        }
    }

    /** Whether the values taken so far are in ascending order. */
    boolean ascending() {
        return region != null ? region.ascending() : chunkRanges.ascending();
    }

    /** Appends the regions to {@code skipIndex}, the one that serves terms and order first. */
    Regions finish(IndexOutput skipIndex) throws IOException {
        final StringColumnMetadata.Plain.Skipper skipper = region == null ? null : region.finish(skipIndex);
        final StringColumnMetadata.Plain.Skipper ranges = chunkRanges == null ? null : chunkRanges.finish(skipIndex);
        return new Regions(skipper, ranges);
    }

    @Override
    public void close() throws IOException {
        IOUtils.close(region, chunkRanges);
    }
}
