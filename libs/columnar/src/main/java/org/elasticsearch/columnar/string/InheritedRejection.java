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
 * Whether a merged column takes over from its inputs that bounds on its chunks are not worth having, so that the merge
 * does not work them out again. It does when no input holds a region of any kind, at least one records a rejection, and
 * the inputs that record nothing hold at most a quarter of the slots. Such inputs are mostly the small segments a flush
 * leaves behind, which have too few chunks to be judged, and one of them should not make a large merge start over. The
 * quarter is a heuristic.
 *
 * <p>The merged column records the rejection again. Locality that appears only across inputs, for example segments that
 * each cover their own range of random values, is therefore not found. The rejection is also taken over when the merged
 * column is written with other chunk bounds or bound length than its inputs.
 *
 * <p>A merged column can be in order, when deletes remove what put its inputs out of order. It records the rejection
 * all the same. This does no harm: a reader searches a column in order by bisection and never reads bounds for it.
 */
public final class InheritedRejection {

    private long rejectedSlots;
    private long unjudgedSlots;
    private boolean vetoed;

    /** Takes a column that a merge reads. */
    public void add(StringColumnReader column) {
        add(column instanceof PlainStringColumnReader plain ? plain.recordedSkipper() : null, column.numValues());
    }

    void add(StringColumnMetadata.Plain.Skipper recorded, long numValues) {
        if (recorded == null) {
            unjudgedSlots += numValues;
        } else if (recorded.hasRegion()) {
            vetoed = true;
        } else {
            rejectedSlots += numValues;
        }
    }

    /** Takes an input that is not a ColumNAR string column, about which nothing is known. */
    public void addForeign() {
        vetoed = true;
    }

    /** Whether the merged column takes over the rejection, given the inputs added so far. */
    public boolean holds() {
        return vetoed == false && rejectedSlots > 0 && unjudgedSlots <= rejectedSlots / 3;
    }
}
