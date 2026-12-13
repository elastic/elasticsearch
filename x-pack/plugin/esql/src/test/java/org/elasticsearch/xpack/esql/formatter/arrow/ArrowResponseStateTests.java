/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.arrow.memory.ArrowBuf;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

public class ArrowResponseStateTests extends ESTestCase {

    /** Scratch space never grows with the number of rows, as it isn't accounted for by any circuit breaker. */
    public void testScratchIsBounded() {
        ArrowResponseState state = new ArrowResponseState();
        int rows = between(ArrowResponseState.SCRATCH_VALUES + 1, 1_000_000);
        assertEquals(ArrowResponseState.SCRATCH_VALUES, state.longs(rows).length);
        assertEquals(ArrowResponseState.SCRATCH_VALUES, state.ints(rows).length);
        assertEquals(ArrowResponseState.SCRATCH_VALUES, state.doubles(rows).length);
    }

    public void testScratchIsSmallForFewValuesAndReused() {
        ArrowResponseState state = new ArrowResponseState();
        long[] small = state.longs(3);
        assertEquals(3, small.length);
        assertSame("a smaller request reuses the array", small, state.longs(2));
        long[] bigger = state.longs(10);
        assertEquals(10, bigger.length);
        assertSame(bigger, state.longs(10));
        assertSame("a larger array serves smaller requests", bigger, state.longs(3));
    }

    public void testScratchArraysAreIndependent() {
        ArrowResponseState state = new ArrowResponseState();
        long[] longs = state.longs(4);
        int[] ints = state.ints(4);
        double[] doubles = state.doubles(4);
        longs[0] = 1;
        ints[0] = 2;
        doubles[0] = 3;
        assertEquals(1, state.longs(4)[0]);
        assertEquals(2, state.ints(4)[0]);
        assertEquals(3.0, state.doubles(4)[0], 0.0);
    }

    public void testCursorAndChunkAreShared() {
        ArrowResponseState state = new ArrowResponseState();
        assertSame(state.cursor(), state.cursor());
        assertSame(state.chunk(), state.chunk());
    }

    public void testCloseDropsScratchAndStaysUsable() {
        ArrowResponseState state = new ArrowResponseState();
        long[] longs = state.longs(8);
        var cursor = state.cursor();
        state.close();
        assertNotSame(longs, state.longs(8));
        assertNotSame(cursor, state.cursor());
    }

    public void testSizeHandlesOnlyHaveASize() {
        ArrowResponseState state = new ArrowResponseState();
        ArrowBuf handle = state.sizeHandle(123);
        assertEquals(123, handle.writerIndex());
        assertEquals("no memory behind the handle", 0, handle.capacity());
        assertNull("no allocator or reference counting", handle.getReferenceManager());
    }

    public void testSizeHandlesAreDistinctInAPageAndReusedByTheNext() {
        ArrowResponseState state = new ArrowResponseState();
        int count = between(1, 100);
        List<ArrowBuf> page = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            page.add(state.sizeHandle(i));
        }
        Set<ArrowBuf> distinct = Collections.newSetFromMap(new IdentityHashMap<>());
        distinct.addAll(page);
        assertEquals("handles of a page are all different", count, distinct.size());
        for (int i = 0; i < count; i++) {
            assertEquals(i, page.get(i).writerIndex());
        }
        state.startPage();
        for (int i = 0; i < count; i++) {
            ArrowBuf handle = state.sizeHandle(1000 + i);
            assertSame(page.get(i), handle);
            assertEquals(1000 + i, handle.writerIndex());
        }
    }
}
