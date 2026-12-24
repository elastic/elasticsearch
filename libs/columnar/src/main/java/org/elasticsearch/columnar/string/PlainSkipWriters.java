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
import java.util.Arrays;

/**
 * The writers of the skip regions of one plain column. They take the same slots, so the column is read once.
 */
final class PlainSkipWriters implements Closeable {

    private final PlainSkipKind.Writer[] writers;

    private PlainSkipWriters(PlainSkipKind.Writer[] writers) {
        this.writers = writers;
    }

    /** The writers the plan asks for, or null if it asks for none. */
    static PlainSkipWriters open(PlainWritePlan plan, Directory directory, IOContext context, String dataName, long numValues)
        throws IOException {
        if (plan.capturesValues() == false) {
            return null;
        }
        final PlainSkipKind.Writer[] writers = new PlainSkipKind.Writer[plan.skipKinds().length];
        try {
            for (int i = 0; i < writers.length; i++) {
                writers[i] = plan.skipKinds()[i].newWriter(directory, context, dataName, numValues);
            }
        } catch (IOException | RuntimeException e) {
            IOUtils.closeWhileHandlingException(writers);
            throw e;
        }
        return new PlainSkipWriters(writers);
    }

    void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException {
        for (int i = 0; i < writers.length; i++) {
            writers[i].add(address, doc, chunk, value, repeat);
        }
    }

    void addRepeat(long address, int doc, int chunk, BytesRef previous) throws IOException {
        for (int i = 0; i < writers.length; i++) {
            writers[i].addRepeat(address, doc, chunk, previous);
        }
    }

    /** Whether the values taken so far are in ascending order. */
    boolean ascending() {
        // Every writer takes the same slots and tracks the same order, so the first answers for all. open() makes one at least.
        return writers[0].ascending();
    }

    /**
     * Appends the regions to {@code skipIndex} in the order of the plan.
     *
     * @param searchBisects whether a search can bisect the column, so its order serves it and it needs no bounds
     * @return where each region went; a kind that records none for this column is left out
     */
    StringColumnMetadata.Plain.Skipper[] finish(IndexOutput skipIndex, boolean searchBisects) throws IOException {
        final StringColumnMetadata.Plain.Skipper[] skippers = new StringColumnMetadata.Plain.Skipper[writers.length];
        int count = 0;
        for (PlainSkipKind.Writer writer : writers) {
            final StringColumnMetadata.Plain.Skipper skipper = writer.finish(skipIndex, searchBisects);
            if (skipper != null) {
                skippers[count++] = skipper;
            }
        }
        return count == skippers.length ? skippers : Arrays.copyOf(skippers, count);
    }

    @Override
    public void close() throws IOException {
        IOUtils.close(writers);
    }
}
