/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import java.util.Arrays;
import java.util.Objects;

/**
 * Holds the parameters that determine how a plain column is written.
 *
 * @param skipKinds           the kinds that write the skip regions of the column, such as the separators of an ordered
 *                            column, or the filters and the bounds of the chunks; empty where the column writes none
 * @param streamsValues       whether bytes are copied from the cursor a piece at a time instead of read as values
 * @param checksOrder         whether each value is compared with the one before it to find out whether the column is sorted
 * @param skipsRepeatedValueReads whether a value the cursor reports as a repeat is written without being read
 */
record PlainWritePlan(PlainSkipKind[] skipKinds, boolean streamsValues, boolean checksOrder, boolean skipsRepeatedValueReads) {

    static final PlainSkipKind[] NO_KINDS = new PlainSkipKind[0];

    /**
     * Returns the plan for a column, given the regions it asks for and what its cursor offers. Exactly one of three
     * holds: a region captures the column, or {@code streamsValues} is true, or {@code checksOrder} is true.
     *
     * <p>Capturing needs the values, whether they feed separators, filters or bounds, so it does not stream. Where the
     * cursor reports repeats, a repeat of a value already seen cannot change a bound and is not read. A column that does
     * not capture streams only if its inputs cannot be ascending, because an ascending column must be read to be found
     * out.
     *
     * @param requested                the kinds of region the column's options ask for
     * @param skipIndexOutputAvailable whether the caller gave an output to write the regions to
     * @param inputsStream             whether the cursor can hand over values without a caller holding them, and report
     *                                 which ones repeat the value before
     * @param inputsMayBeSorted        whether the values may arrive in ascending term order
     */
    static PlainWritePlan of(PlainSkipKind[] requested, boolean skipIndexOutputAvailable, boolean inputsStream, boolean inputsMayBeSorted) {
        final PlainSkipKind[] skipKinds = skipIndexOutputAvailable ? requested : NO_KINDS;
        final boolean captures = skipKinds.length > 0;
        final boolean streamsValues = inputsStream && inputsMayBeSorted == false && captures == false;
        final boolean checksOrder = streamsValues == false && captures == false;
        final boolean skipsRepeatedValueReads = captures && inputsStream;
        return new PlainWritePlan(skipKinds, streamsValues, checksOrder, skipsRepeatedValueReads);
    }

    /** Whether the values of each chunk are captured for a skip region. */
    boolean capturesValues() {
        return skipKinds.length > 0;
    }

    // A record compares an array component by identity, so these compare the kinds by content.
    @Override
    public boolean equals(Object o) {
        return o instanceof PlainWritePlan other
            && streamsValues == other.streamsValues
            && checksOrder == other.checksOrder
            && skipsRepeatedValueReads == other.skipsRepeatedValueReads
            && Arrays.equals(skipKinds, other.skipKinds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(skipKinds), streamsValues, checksOrder, skipsRepeatedValueReads);
    }

    @Override
    public String toString() {
        return "PlainWritePlan[skipKinds="
            + Arrays.toString(skipKinds)
            + ", streamsValues="
            + streamsValues
            + ", checksOrder="
            + checksOrder
            + ", skipsRepeatedValueReads="
            + skipsRepeatedValueReads
            + "]";
    }
}
