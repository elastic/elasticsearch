/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An immutable map of shard sizes in which each version shares its entries with the version it was derived from, so that a simulation
 * which records the size of many new shards can hand out a snapshot after each one without copying the whole map every time.
 *
 * <p>It is a large base map that is never copied, and on top of it a few layers of recorded entries whose sizes shrink towards the newest,
 * like a binary counter. Adding an entry merges the layers that are no bigger than the new one, so each entry is copied about
 * {@code log(n)} times over {@code n} additions, and a lookup checks at most {@code log(n) + 1} layers.
 */
final class LayeredSizeMap extends AbstractMap<String, Long> {

    /** The base map first, then the layers of recorded entries from oldest to newest. A newer layer's entry wins. */
    private final List<Map<String, Long>> layers;
    private final int size;
    private volatile Map<String, Long> flattened;

    private LayeredSizeMap(List<Map<String, Long>> layers, int size) {
        this.layers = layers;
        this.size = size;
    }

    /** @param base an immutable map, which is shared and never copied */
    static LayeredSizeMap of(Map<String, Long> base) {
        return new LayeredSizeMap(List.of(base), base.size());
    }

    /** @return this map with the entry added or replaced, or this map if it already has it */
    LayeredSizeMap with(String key, long value) {
        final Long current = get(key);
        if (current != null && current == value) {
            return this;
        }
        final var newLayers = new ArrayList<>(layers);
        Map<String, Long> added = Map.of(key, value);
        // The base is never merged. Beyond it, merge the newest layer into the new one while it is no bigger, so sizes shrink towards the
        // newest.
        while (newLayers.size() > 1 && newLayers.getLast().size() <= added.size()) {
            final var merged = new HashMap<>(newLayers.removeLast());
            merged.putAll(added);
            added = Collections.unmodifiableMap(merged);
        }
        newLayers.add(added);
        return new LayeredSizeMap(Collections.unmodifiableList(newLayers), current == null ? size + 1 : size);
    }

    int layerCount() {
        return layers.size();
    }

    @Override
    public Long get(Object key) {
        for (int i = layers.size() - 1; i >= 0; i--) {
            final Long value = layers.get(i).get(key);
            if (value != null) {
                return value;
            }
        }
        return null;
    }

    @Override
    public boolean containsKey(Object key) {
        return get(key) != null;
    }

    @Override
    public int size() {
        return size;
    }

    /** Iterating needs every entry in one place, so this is built on first use, unlike lookups. */
    @Override
    public Set<Entry<String, Long>> entrySet() {
        Map<String, Long> result = flattened;
        if (result == null) {
            final var all = new HashMap<String, Long>(size);
            for (var layer : layers) {
                all.putAll(layer);
            }
            result = flattened = Collections.unmodifiableMap(all);
        }
        return result.entrySet();
    }
}
