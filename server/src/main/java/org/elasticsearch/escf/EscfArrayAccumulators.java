/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import java.util.Arrays;

/**
 * Element buffers reused across arrays. One set per array depth (a nested array is accumulated while the parent array is still open).
 *
 * <p><strong>Not thread-safe.</strong>
 */
final class EscfArrayAccumulators {

    static final int INITIAL_CAPACITY = 16;
    /** Larger buffers are dropped when their array finishes, which bounds what is retained between arrays. */
    static final int MAX_RETAINED_CAPACITY = 1024;

    static final class Level {
        byte[] types = new byte[INITIAL_CAPACITY];
        long[] numerics = new long[INITIAL_CAPACITY];
        Object[] vars = new Object[INITIAL_CAPACITY];

        void grow() {
            int newCap = types.length * 2;
            types = Arrays.copyOf(types, newCap);
            numerics = Arrays.copyOf(numerics, newCap);
            vars = Arrays.copyOf(vars, newCap);
        }

        void finish(int count) {
            if (types.length > MAX_RETAINED_CAPACITY) {
                types = new byte[INITIAL_CAPACITY];
                numerics = new long[INITIAL_CAPACITY];
                vars = new Object[INITIAL_CAPACITY];
            } else {
                Arrays.fill(vars, 0, count, null);
            }
        }
    }

    private Level[] levels = new Level[4];

    Level level(int depth) {
        if (depth >= levels.length) {
            levels = Arrays.copyOf(levels, Math.max(levels.length * 2, depth + 1));
        }
        Level level = levels[depth];
        if (level == null) {
            level = new Level();
            levels[depth] = level;
        }
        return level;
    }

    /** Drops the element references an unfinished array leaves behind; a finished array drops its own. */
    void clear() {
        for (Level level : levels) {
            if (level != null) {
                Arrays.fill(level.vars, null);
            }
        }
    }
}
