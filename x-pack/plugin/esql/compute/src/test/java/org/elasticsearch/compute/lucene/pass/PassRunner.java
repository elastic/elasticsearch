/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.Bits;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.Selection;
import org.elasticsearch.compute.pass.SourcePass;

import java.io.IOException;

/**
 * Runs a source pass over a shard in windows. Each segment is cut into windows of doc ids. A window starts with every live doc in play,
 * the root stage rejects some, and the consumer receives what is left. The deleted docs of a window are removed with
 * {@link Bits#applyMask}, so a live-docs implementation that can mask a bit set in bulk does.
 */
public final class PassRunner {
    private PassRunner() {}

    /** Receives the docs of a window that passed. The selection is reused for the next window. */
    @FunctionalInterface
    public interface WindowConsumer {
        void accept(DocWindow window, Selection passing) throws IOException;
    }

    public static void run(IndexReader reader, SourcePass pass, int windowSize, WindowConsumer consumer) throws IOException {
        Batch batch = pass.batch(windowSize);
        for (LeafReaderContext leaf : reader.leaves()) {
            Bits live = leaf.reader().getLiveDocs();
            int maxDoc = leaf.reader().maxDoc();
            for (int from = 0; from < maxDoc; from += windowSize) {
                batch.reset(new DocWindow(leaf, from, Math.min(maxDoc, from + windowSize)), live);
                pass.root().run(batch);
                consumer.accept(DocWindow.of(batch), batch.selection());
            }
        }
    }

    /** The number of docs that pass the filter, the way {@code COUNT(*)} sees them. */
    public static long count(IndexReader reader, SourcePass pass, int windowSize) throws IOException {
        long[] count = new long[1];
        run(reader, pass, windowSize, (window, passing) -> count[0] += passing.count());
        return count[0];
    }
}
