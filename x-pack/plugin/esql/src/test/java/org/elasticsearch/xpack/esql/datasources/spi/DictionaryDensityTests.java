/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.stream.IntStream;

public class DictionaryDensityTests extends ComputeTestCase {
    public void testCountsTheValuesAtPositions() {
        BlockFactory factory = blockFactory();
        // No nulls and one value each: the number of positions is the number of values.
        try (IntBlock ordinals = factory.newIntArrayVector(new int[20], 20).asBlock()) {
            assertTrue(DictionaryDensity.isDense(ordinals, new int[10], 5));
            assertFalse(DictionaryDensity.isDense(ordinals, new int[9], 1));
            assertFalse(DictionaryDensity.isDense(ordinals, new int[10], 6));
        }
        // Twenty positions, but two values: a null gives a dictionary nothing to work on.
        try (IntBlock.Builder builder = factory.newIntBlockBuilder(2)) {
            builder.appendNull().appendInt(0);
            try (IntBlock ordinals = builder.build()) {
                int[] positions = new int[20];
                positions[0] = 1;
                positions[1] = 1;
                assertFalse(DictionaryDensity.isDense(ordinals, positions, 1));
            }
        }
        // Four positions, but twelve values.
        try (IntBlock.Builder builder = factory.newIntBlockBuilder(1)) {
            builder.beginPositionEntry().appendInt(0).appendInt(1).appendInt(2).endPositionEntry();
            try (IntBlock ordinals = builder.build()) {
                assertTrue(DictionaryDensity.isDense(ordinals, new int[4], 6));
                assertFalse(DictionaryDensity.isDense(ordinals, new int[3], 4));
            }
        }
    }

    public void testCountsPastTheFirstChunk() {
        try (IntBlock.Builder builder = blockFactory().newIntBlockBuilder(301)) {
            // A null first position, so that the values are counted and not taken from the number of positions.
            builder.appendNull();
            for (int position = 1; position <= 300; position++) {
                builder.appendInt(position % 140);
            }
            try (IntBlock ordinals = builder.build()) {
                // 299 values over 140 entries, 255 of them at the first 256 positions: dense only with the rest counted.
                assertTrue(DictionaryDensity.isDense(ordinals, IntStream.range(0, 300).toArray(), 140));
                // 269 values over the same entries: never dense, wherever the count is asked.
                assertFalse(DictionaryDensity.isDense(ordinals, IntStream.range(0, 270).toArray(), 140));
                // 598 values: dense after the second chunk of three.
                assertTrue(DictionaryDensity.isDense(ordinals, IntStream.range(0, 600).map(i -> i % 300).toArray(), 140));
            }
        }
    }
}
