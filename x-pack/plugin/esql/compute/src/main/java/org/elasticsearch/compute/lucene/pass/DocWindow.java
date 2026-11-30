/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.Window;

/** The docs {@code [from, to)} of one segment. Bit {@code i} of a bit set over this window stands for doc {@code from + i}. */
public record DocWindow(LeafReaderContext leaf, int from, int to) implements Window {
    /** The window of {@code batch}, which a Lucene source always resets with a {@link DocWindow}. */
    public static DocWindow of(Batch batch) {
        return (DocWindow) batch.window();
    }
}
