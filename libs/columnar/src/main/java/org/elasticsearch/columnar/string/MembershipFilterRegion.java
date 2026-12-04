/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.IndexInput;

import java.io.IOException;

/** The bytes that membership filters take in a skip index, for a report of where a segment's space goes. */
public final class MembershipFilterRegion {

    private MembershipFilterRegion() {}

    /** The bytes of the Bloom filters of the column, or zero for a column that has none. */
    public static long bytes(StringColumnMetadata metadata, IndexInput skipIndex) throws IOException {
        if (metadata instanceof StringColumnMetadata.Plain plain && plain.skipper() != null && plain.skipper().kind() == BloomSkip.ID) {
            final StringColumnMetadata.Plain.Skipper skipper = plain.skipper();
            final int filterBytes = skipIndex.randomAccessSlice(skipper.dataOffset(), BloomSkip.HEADER_BYTES).readInt(0);
            return BloomSkip.HEADER_BYTES + skipper.entryCount() * BloomSkip.entryBytes(filterBytes);
        }
        if (metadata instanceof StringColumnMetadata.Dictionary dictionary && dictionary.escapeFilters() != null) {
            return dictionary.escapeFilters().regionBytes();
        }
        return 0L;
    }
}
