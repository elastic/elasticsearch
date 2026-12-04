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
 * <p>It is a large base map that is never copied, and on top of it a few layers of recorded entries, each weighted by the number of writes
 * it represents, which shrink towards the newest like a binary counter. Adding an entry merges the layers that weigh no more than the new
 * one, so each write is copied about {@code log(n)} times over {@code n} writes, and a lookup checks at most {@code log(n) + 1} layers.
 * The weight is the number of writes and not the number of distinct keys, because overwriting keys makes a merged layer smaller than the
 * layers it replaces, which would break the bound.
 */
final class LayeredSizeMap extends AbstractMap<String, Long> {

    /** @param writes how many writes the entries represent, counting each overwrite */
    private record Layer(Map<String, Long> entries, long writes) {}

    private final Map<String, Long> base;
    /** The layers of recorded entries from oldest to newest, with weights that strictly decrease. A newer layer's entry wins. */
    private final List<Layer> layers;
    private final int size;
    private volatile Map<String, Long> flattened;

    private LayeredSizeMap(Map<String, Long> base, List<Layer> layers, int size) {
        this.base = base;
        this.layers = layers;
        this.size = size;
    }

    /** @param base an immutable map, which is shared and never copied */
    static LayeredSizeMap of(Map<String, Long> base) {
        return new LayeredSizeMap(base, List.of(), base.size());
    }

    /** @return this map with the entry added or replaced, or this map if it already has it */
    LayeredSizeMap with(String key, long value) {
        final Long current = get(key);
        if (current != null && current == value) {
            return this;
        }
        final var newLayers = new ArrayList<>(layers);
        Layer added = new Layer(Map.of(key, value), 1);
        while (newLayers.isEmpty() == false && newLayers.getLast().writes() <= added.writes()) {
            final Layer last = newLayers.removeLast();
            final var merged = new HashMap<>(last.entries());
            merged.putAll(added.entries());
            added = new Layer(Collections.unmodifiableMap(merged), last.writes() + added.writes());
        }
        newLayers.add(added);
        return new LayeredSizeMap(base, Collections.unmodifiableList(newLayers), current == null ? size + 1 : size);
    }

    /** The number of maps a lookup may have to check, the base included. */
    int layerCount() {
        return layers.size() + 1;
    }

    @Override
    public Long get(Object key) {
        for (int i = layers.size() - 1; i >= 0; i--) {
            final Long value = layers.get(i).entries().get(key);
            if (value != null) {
                return value;
            }
        }
        return base.get(key);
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
            all.putAll(base);
            for (var layer : layers) {
                all.putAll(layer.entries());
            }
            result = flattened = Collections.unmodifiableMap(all);
        }
        return result.entrySet();
    }
}
