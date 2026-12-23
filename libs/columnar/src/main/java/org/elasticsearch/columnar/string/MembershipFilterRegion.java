/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

/** The bytes that membership filters take in a skip index, for a report of where a segment's space goes. */
public final class MembershipFilterRegion {

    private MembershipFilterRegion() {}

    /** The bytes of the Bloom filters of the column, or zero for a column that has none. */
    public static long bytes(StringColumnMetadata metadata) {
        if (metadata instanceof StringColumnMetadata.Plain plain) {
            long bytes = 0L;
            for (StringColumnMetadata.Plain.Skipper skipper : plain.skippers()) {
                if (skipper.kind() == BloomSkip.ID) {
                    bytes += skipper.regionLength();
                }
            }
            return bytes;
        }
        if (metadata instanceof StringColumnMetadata.Dictionary dictionary && dictionary.escapeFilters() != null) {
            return dictionary.escapeFilters().regionLength();
        }
        return 0L;
    }
}
