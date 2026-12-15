/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.test.ESTestCase;

public class EscfArrayAccumulatorsTests extends ESTestCase {

    public void testEachDepthHasItsOwnReusedBuffers() {
        EscfArrayAccumulators accumulators = new EscfArrayAccumulators();
        EscfArrayAccumulators.Level top = accumulators.level(0);
        EscfArrayAccumulators.Level deep = accumulators.level(9);
        assertNotSame(top, accumulators.level(1));
        assertNotSame(top, deep);
        assertSame(top, accumulators.level(0));
        assertSame(deep, accumulators.level(9));
    }

    public void testGrowDoublesAndKeepsElements() {
        EscfArrayAccumulators.Level level = new EscfArrayAccumulators().level(0);
        int capacity = level.types.length;
        Object element = new Object();
        level.types[capacity - 1] = 7;
        level.numerics[capacity - 1] = 42;
        level.vars[capacity - 1] = element;
        level.grow();
        assertEquals(2 * capacity, level.types.length);
        assertEquals(2 * capacity, level.numerics.length);
        assertEquals(2 * capacity, level.vars.length);
        assertEquals(7, level.types[capacity - 1]);
        assertEquals(42, level.numerics[capacity - 1]);
        assertSame(element, level.vars[capacity - 1]);
    }

    public void testFinishClearsElementsAndKeepsBuffersUpToTheCap() {
        EscfArrayAccumulators.Level level = new EscfArrayAccumulators().level(0);
        while (level.types.length < EscfArrayAccumulators.MAX_RETAINED_CAPACITY) {
            level.grow();
        }
        byte[] types = level.types;
        level.vars[0] = new Object();
        level.vars[level.vars.length - 1] = new Object();
        level.finish(level.vars.length);
        assertSame(types, level.types);
        assertNull(level.vars[0]);
        assertNull(level.vars[level.vars.length - 1]);
    }

    public void testFinishClearsElementsAndReplacesBuffersPastTheCap() {
        EscfArrayAccumulators.Level level = new EscfArrayAccumulators().level(0);
        while (level.types.length <= EscfArrayAccumulators.MAX_RETAINED_CAPACITY) {
            level.grow();
        }
        Object[] vars = level.vars;
        vars[0] = new Object();
        vars[vars.length - 1] = new Object();
        level.finish(vars.length);
        assertNull(vars[0]);
        assertNull(vars[vars.length - 1]);
        assertEquals(EscfArrayAccumulators.INITIAL_CAPACITY, level.types.length);
        assertEquals(EscfArrayAccumulators.INITIAL_CAPACITY, level.numerics.length);
        assertEquals(EscfArrayAccumulators.INITIAL_CAPACITY, level.vars.length);
    }

    public void testClearDropsElementsAtEveryDepth() {
        EscfArrayAccumulators accumulators = new EscfArrayAccumulators();
        accumulators.level(0).vars[0] = new Object();
        EscfArrayAccumulators.Level deep = accumulators.level(9);
        deep.grow();
        deep.vars[deep.vars.length - 1] = new Object();
        accumulators.clear();
        assertNull(accumulators.level(0).vars[0]);
        assertNull(deep.vars[deep.vars.length - 1]);
    }
}
