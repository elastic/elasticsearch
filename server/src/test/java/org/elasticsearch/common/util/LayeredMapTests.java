/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.util;

import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class LayeredMapTests extends ESTestCase {

    public void testBehavesLikeAMapAndLeavesEarlierVersionsAlone() {
        final var base = Map.of("a", 1L, "b", 2L);
        final var expected = new HashMap<>(base);
        var map = LayeredMap.of(base);
        final var versions = new ArrayList<LayeredMap<String, Long>>();
        final var expectedVersions = new ArrayList<Map<String, Long>>();

        for (int i = 0; i < 200; i++) {
            final String key = randomFrom("a", "b", "c" + between(0, 60));
            final long value = randomLongBetween(0, 5);
            map = map.with(key, value);
            expected.put(key, value);
            versions.add(map);
            expectedVersions.add(new HashMap<>(expected));
            assertThat(map.get(key), equalTo(value));
            assertThat(map.size(), equalTo(expected.size()));
        }

        for (int i = 0; i < versions.size(); i++) {
            assertThat(versions.get(i), equalTo(expectedVersions.get(i)));
            assertThat(versions.get(i).hashCode(), equalTo(expectedVersions.get(i).hashCode()));
            assertThat(versions.get(i).get("missing"), nullValue());
            assertThat(versions.get(i).containsKey("missing"), equalTo(false));
        }
        assertThat(base, equalTo(Map.of("a", 1L, "b", 2L)));
    }

    public void testMutationIsNotSupported() {
        // the default Map methods only throw when they would actually mutate, so each call below is one that would
        final var map = LayeredMap.of(Map.of("a", 1L)).with("b", 2L);
        expectThrows(UnsupportedOperationException.class, () -> map.remove("a"));
        expectThrows(UnsupportedOperationException.class, () -> map.remove("b"));
        expectThrows(UnsupportedOperationException.class, () -> map.remove("missing"));
        expectThrows(UnsupportedOperationException.class, () -> map.remove("a", 1L));
        expectThrows(UnsupportedOperationException.class, map::clear);
        expectThrows(UnsupportedOperationException.class, () -> map.put("c", 3L));
        expectThrows(UnsupportedOperationException.class, () -> map.putAll(Map.of("c", 3L)));
        expectThrows(UnsupportedOperationException.class, () -> map.putIfAbsent("c", 3L));
        expectThrows(UnsupportedOperationException.class, () -> map.replace("a", 5L));
        expectThrows(UnsupportedOperationException.class, () -> map.replace("a", 1L, 5L));
        expectThrows(UnsupportedOperationException.class, () -> map.replaceAll((k, v) -> v + 1));
        expectThrows(UnsupportedOperationException.class, () -> map.compute("a", (k, v) -> 5L));
        expectThrows(UnsupportedOperationException.class, () -> map.computeIfAbsent("c", k -> 3L));
        expectThrows(UnsupportedOperationException.class, () -> map.computeIfPresent("a", (k, v) -> 5L));
        expectThrows(UnsupportedOperationException.class, () -> map.merge("a", 5L, Long::sum));
        assertThat(map, equalTo(Map.of("a", 1L, "b", 2L)));

        // with no layers the entries come straight from the base, which may be mutable
        final var base = new HashMap<>(Map.of("a", 1L));
        final var noLayers = LayeredMap.of(base);
        expectThrows(UnsupportedOperationException.class, () -> noLayers.replaceAll((k, v) -> v + 1));
        assertThat(base, equalTo(Map.of("a", 1L)));
    }

    public void testEntrySetWithNoLayersIsAnUnmodifiableViewOfTheBase() {
        final var base = new HashMap<>(Map.of("a", 1L, "b", 2L));
        final var entries = LayeredMap.of(base).entrySet();
        assertThat(entries, equalTo(base.entrySet()));
        final var iterator = entries.iterator();
        iterator.next();
        expectThrows(UnsupportedOperationException.class, iterator::remove);
        expectThrows(UnsupportedOperationException.class, () -> entries.add(Map.entry("c", 3L)));
        assertThat(base, equalTo(Map.of("a", 1L, "b", 2L)));
    }

    public void testOfALayeredMapReturnsItWithoutNesting() {
        final var map = LayeredMap.of(Map.of("a", 1L)).with("b", 2L);
        assertThat(LayeredMap.of(map), sameInstance(map));
    }

    public void testBaseMustNotBeNull() {
        expectThrows(NullPointerException.class, () -> LayeredMap.of(null));
    }

    public void testAddingAnEntryItAlreadyHasReturnsTheSameMap() {
        final var map = LayeredMap.of(Map.of("a", 1L)).with("b", 2L);
        assertThat(map.with("a", 1L), sameInstance(map));
        assertThat(map.with("b", 2L), sameInstance(map));
    }

    public void testLayersStayFewWhenEntriesAreOverwritten() {
        final var base = new HashMap<String, Long>();
        for (int i = 0; i < 100; i++) {
            base.put("base-" + i, (long) i);
        }
        var map = LayeredMap.of(Map.copyOf(base));
        final var expected = new HashMap<>(base);
        // a few keys written over and over, each write with a value that changes it, so merged layers are far smaller than their weight
        final int keys = between(2, 20);
        final int writes = between(2_000, 5_000);
        int maxLayers = 0;
        for (int i = 0; i < writes; i++) {
            final String key = "key-" + (i % keys);
            map = map.with(key, (long) i);
            expected.put(key, (long) i);
            maxLayers = Math.max(maxLayers, map.layerCount());
        }
        // the base plus at most one layer per power of two
        assertThat(maxLayers, lessThanOrEqualTo(2 + (int) Math.ceil(Math.log(writes) / Math.log(2))));
        assertThat(map, equalTo(expected));
    }

    public void testLayersStayFewAsEntriesAreAdded() {
        var map = LayeredMap.of(Map.of("base", 0L));
        final int entries = between(1_000, 5_000);
        final List<Integer> layerCounts = new ArrayList<>();
        for (int i = 0; i < entries; i++) {
            map = map.with("key-" + i, (long) i);
            layerCounts.add(map.layerCount());
        }
        // the base plus at most one layer per power of two
        final int bound = 2 + (int) Math.ceil(Math.log(entries) / Math.log(2));
        assertThat(layerCounts.stream().mapToInt(Integer::intValue).max().orElseThrow(), lessThanOrEqualTo(bound));
        assertThat(map.size(), equalTo(entries + 1));
        assertThat(map.get("key-" + (entries - 1)), equalTo((long) entries - 1));
    }
}
