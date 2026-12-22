/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import com.carrotsearch.hppc.IntArrayList;

/**
 * The documents {@link NumberColumnTransform#toSortableLongColumn} left without a value because the row path would reject their number,
 * as {@code ignore_malformed} skips them. The converter that judges a value finds them, so the two cannot disagree.
 */
public final class MalformedSink {
    private final IntArrayList docs;
    private final boolean skipOnly;

    /** A sink that collects the malformed documents of a conversion. */
    public MalformedSink() {
        this.docs = new IntArrayList();
        this.skipOnly = false;
    }

    private MalformedSink(IntArrayList docs) {
        this.docs = docs;
        this.skipOnly = true;
    }

    /**
     * A sink for converting a column again, for another type of the same field: it leaves out exactly {@code docs}, as an earlier
     * conversion found them, and reports no others, as a value that fails now is a bug.
     */
    public static MalformedSink skipping(IntArrayList docs) {
        return new MalformedSink(docs);
    }

    /** The malformed documents in ascending order. */
    public IntArrayList docs() {
        return docs;
    }

    public boolean isEmpty() {
        return docs.isEmpty();
    }

    boolean isSkipOnly() {
        return skipOnly;
    }

    void add(int doc) {
        assert skipOnly == false : "a skipping sink does not collect";
        docs.add(doc);
    }
}
