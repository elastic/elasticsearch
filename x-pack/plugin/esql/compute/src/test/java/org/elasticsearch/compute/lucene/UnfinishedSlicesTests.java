/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene;

import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class UnfinishedSlicesTests extends ESTestCase {

    /**
     * A shard whose segments need no split has work in all its windows as long as a slice is left.
     */
    public void testWithoutWindowsAllWindowsHaveWork() {
        UnfinishedSlices slices = new UnfinishedSlices();
        slices.add(2, 0);
        assertTrue(slices.any().getAsBoolean());
        assertThat(slices.windows().getAsLong(), equalTo(ShardSearchStats.ALL_WINDOWS));
        slices.add(-2, 0);
        assertFalse(slices.any().getAsBoolean());
    }

    /**
     * The windows with work are those of the slices not read yet.
     */
    public void testTheWindowsOfTheSlicesLeftHaveWork() {
        UnfinishedSlices slices = new UnfinishedSlices();
        slices.add(1, 0b101);
        slices.add(1, 0b100);
        assertThat(slices.windows().getAsLong(), equalTo(0b101L));
        slices.add(-1, 0b101);
        assertThat(slices.windows().getAsLong(), equalTo(0b100L));
        assertThat(slices.count(), equalTo(1));
        slices.add(-1, 0b100);
        assertThat(slices.windows().getAsLong(), equalTo(0L));
        assertFalse(slices.any().getAsBoolean());
    }
}
