/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

/**
 * Holds the parameters that determine how a plain column is written.
 *
 * @param skipKind            the kind that writes the skip region of the column, or null where the column writes none
 * @param streamsValues       whether bytes are copied from the cursor a piece at a time instead of read as values
 * @param checksOrder         whether each value is compared with the one before it to find out whether the column is sorted
 * @param skipsRepeatedValueReads whether a value the cursor reports as a repeat is written without being read
 */
record PlainWritePlan(PlainSkipKind skipKind, boolean streamsValues, boolean checksOrder, boolean skipsRepeatedValueReads) {

    /**
     * Returns the plan for a column, given the kind of skip region it asks for and what its cursor offers. Exactly one
     * of three holds: a skip kind captures the column, or {@code streamsValues} is true, or {@code checksOrder} is true.
     *
     * <p>Capturing needs the values, whether they feed separators, bounds or filters, so it does not stream. Where the
     * cursor reports repeats, a repeat of a value already seen cannot change a bound and is not read. A column that does
     * not capture streams only if its inputs cannot be ascending, because an ascending column must be read to be found
     * out.
     *
     * @param requested                the kind of region the column's options ask for, or null for none
     * @param skipIndexOutputAvailable whether the caller gave an output to write the region to
     * @param inputsStream             whether the cursor can hand over values without a caller holding them, and report
     *                                 which ones repeat the value before
     * @param inputsMayBeSorted        whether the values may arrive in ascending term order
     */
    static PlainWritePlan of(PlainSkipKind requested, boolean skipIndexOutputAvailable, boolean inputsStream, boolean inputsMayBeSorted) {
        final PlainSkipKind skipKind = skipIndexOutputAvailable ? requested : null;
        final boolean captures = skipKind != null;
        final boolean streamsValues = inputsStream && inputsMayBeSorted == false && captures == false;
        final boolean checksOrder = streamsValues == false && captures == false;
        final boolean skipsRepeatedValueReads = captures && inputsStream;
        return new PlainWritePlan(skipKind, streamsValues, checksOrder, skipsRepeatedValueReads);
    }

    /** Whether the bounds of each chunk are captured for a skip region. */
    boolean capturesBounds() {
        return skipKind != null;
    }
}
