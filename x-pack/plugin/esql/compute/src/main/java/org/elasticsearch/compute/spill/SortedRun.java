/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.spill;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A sealed run of rows in ascending order of their key bytes, as {@link SortedRunWriter} wrote it: what a
 * {@link SortedRunMerger} reads. It holds a reference on every shard its rows name, since their document references
 * are decoded only when the merge emits them; {@link #delete} drops those and the object together.
 */
public final class SortedRun {
    private final FramedRun run;
    private final long rows;
    @Nullable
    private final BytesRef lastKey;
    private final List<RefCounted> pins;
    private final AtomicBoolean released = new AtomicBoolean();

    SortedRun(FramedRun run, long rows, @Nullable BytesRef lastKey, List<RefCounted> pins) {
        this.run = run;
        this.rows = rows;
        this.lastKey = lastKey;
        this.pins = pins;
    }

    public FramedRun run() {
        return run;
    }

    public String name() {
        return run.name();
    }

    public long rows() {
        return rows;
    }

    /**
     * The key of the last row, the run's worst: at least {@link #rows} rows are no worse than it, which is the bound a
     * limited sort can prune its input with. Null for an empty run.
     */
    @Nullable
    public BytesRef lastKey() {
        return lastKey;
    }

    /**
     * Payload bytes of the run, as its writer counted them.
     */
    public long bytes() {
        return run.footer().logicalBytes();
    }

    /**
     * Frames in the run, each one record of it: what its reader's index holds, see {@link SortedRunMerger.Options#bytesHeld}.
     */
    public long frames() {
        return run.footer().records();
    }

    List<RefCounted> pins() {
        return pins;
    }

    /**
     * Releases the shard references and deletes the object; nothing may read the run afterwards. Idempotent as to the
     * references.
     */
    public void delete(ActionListener<Void> listener) {
        releasePins();
        run.delete(listener);
    }

    void releasePins() {
        if (released.compareAndSet(false, true)) {
            for (RefCounted pin : pins) {
                pin.decRef();
            }
        }
    }

    @Override
    public String toString() {
        return "SortedRun[" + run.name() + ", rows=" + rows + ", bytes=" + bytes() + "]";
    }
}
