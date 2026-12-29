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
 * The order in which the writer of a skip region takes the slots of a column: each address once and in turn, with the chunk
 * that owns a slot never going back. A writer that is handed anything else has a bug in its caller and fails at once, and
 * not with a region that does not match the column.
 */
final class SlotSequence {

    private long nextAddress;
    private int ownerChunk = -1;

    /**
     * Takes the slot at {@code address}, owned by {@code chunk}.
     *
     * @return whether the slot is the first of its chunk
     * @throws IllegalStateException if the address is not the next one or the chunk is before the one of the slot before
     */
    boolean take(long address, int chunk) {
        if (address != nextAddress) {
            throw new IllegalStateException("slot [" + address + "] arrived when [" + nextAddress + "] was expected");
        }
        if (chunk < ownerChunk) {
            throw new IllegalStateException("slot [" + address + "] is owned by the chunk [" + chunk + "] after [" + ownerChunk + "]");
        }
        nextAddress++;
        final boolean opensChunk = chunk != ownerChunk;
        ownerChunk = chunk;
        return opensChunk;
    }

    /**
     * @throws IllegalStateException if the slots taken are not the {@code numValues} of the column, unless the writer was
     *                               told that it does not know how many there are
     */
    void requireAll(long numValues) {
        if (numValues != PlainSkipKind.UNKNOWN_VALUES && nextAddress != numValues) {
            throw new IllegalStateException("took [" + nextAddress + "] slots for [" + numValues + "] expected");
        }
    }
}
