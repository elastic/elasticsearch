/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;

/**
 * Follows whether the values of a column keep one term order, ascending or descending. The direction is fixed by the
 * first two values that differ. Every writer of a skip region uses it, so they agree on which columns are sorted.
 */
final class ValueOrder {

    private final BytesRefBuilder previous = new BytesRefBuilder();
    private boolean hasValue;
    private int direction;
    private boolean broken;

    /** Takes the next value that does not repeat the one before it, and returns whether the values are still in order. */
    boolean accept(BytesRef value) {
        if (broken) {
            return false;
        }
        if (hasValue) {
            final int comparison = value.compareTo(previous.get());
            if (comparison != 0) {
                final int step = comparison > 0 ? 1 : -1;
                if (direction == 0) {
                    direction = step;
                }
                if (direction != step) {
                    broken = true;
                    return false;
                }
            }
        }
        previous.copyBytes(value);
        hasValue = true;
        return true;
    }

    boolean hasValue() {
        return hasValue;
    }

    /** The last value accepted while the values were in order. The next call of {@link #accept} may overwrite it. */
    BytesRef last() {
        return previous.get();
    }

    boolean ordered() {
        return broken == false;
    }

    boolean ascending() {
        return broken == false && direction >= 0;
    }

    /** Whether the first two values that differ went down. It says nothing about order once {@link #ordered} is false. */
    boolean descending() {
        return direction < 0;
    }
}
