/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.util;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An immutable map in which each version shares its entries with the version it was derived from, so that a caller which adds many
 * entries one at a time, and wants to keep a snapshot after each, does not copy the whole map every time. Entries can be added or replaced
 * but not removed, because a removal would have to hide an entry in a lower layer.
 *
 * <p>It is a large base map that is never copied, and on top of it a few layers of recorded entries, each weighted by the number of writes
 * it represents, which shrink towards the newest like a binary counter. Adding an entry merges the layers that weigh no more than the new
 * one, so each write is copied about {@code log(n)} times over {@code n} writes, and a lookup checks at most {@code log(n) + 1} layers.
 * The weight is the number of writes and not the number of distinct keys, because overwriting keys makes a merged layer smaller than the
 * layers it replaces, which would break the bound.
 *
 * <p>This pays off when the base is large compared with the number of writes and a snapshot is wanted after each write, because the base is
 * never copied and the alternative copies it for every snapshot. When no snapshots are needed, or the base is small compared with the
 * number of writes, a mutable map such as {@link CopyOnFirstWriteMap} is cheaper: the layers cost about {@code log(n)} copies per write and
 * {@code log(n)} lookups per read whatever the size of the base, so there it is several times slower and allocates several times more.
 *
 * <p>Values must not be {@code null}.
 */
public final class LayeredMap<K, V> extends AbstractMap<K, V> {

    /** @param writes how many writes the entries represent, counting each overwrite */
    private record Layer<K, V>(Map<K, V> entries, long writes) {}

    private final Map<K, V> base;
    /** The layers of recorded entries from oldest to newest, with weights that strictly decrease. A newer layer's entry wins. */
    private final List<Layer<K, V>> layers;
    private final int size;
    private volatile Map<K, V> flattened;

    private LayeredMap(Map<K, V> base, List<Layer<K, V>> layers, int size) {
        this.base = base;
        this.layers = layers;
        this.size = size;
    }

    /** @param base an immutable map, which is shared and never copied. A {@link LayeredMap} is returned as it is, rather than nested. */
    public static <K, V> LayeredMap<K, V> of(Map<K, V> base) {
        if (base instanceof LayeredMap<K, V> layered) {
            return layered;
        }
        return new LayeredMap<>(base, List.of(), base.size());
    }

    /** @return this map with the entry added or replaced, or this map if it already has it */
    public LayeredMap<K, V> with(K key, V value) {
        final V current = get(key);
        if (value.equals(current)) {
            return this;
        }
        final var newLayers = new ArrayList<Layer<K, V>>(layers.size() + 1);
        newLayers.addAll(layers);
        Layer<K, V> added = new Layer<>(Map.of(key, value), 1);
        while (newLayers.isEmpty() == false && newLayers.getLast().writes() <= added.writes()) {
            final Layer<K, V> last = newLayers.removeLast();
            final var merged = new HashMap<>(last.entries());
            merged.putAll(added.entries());
            added = new Layer<>(Collections.unmodifiableMap(merged), last.writes() + added.writes());
        }
        newLayers.add(added);
        return new LayeredMap<>(base, Collections.unmodifiableList(newLayers), current == null ? size + 1 : size);
    }

    /** The number of maps a lookup may have to check, the base included. */
    public int layerCount() {
        return layers.size() + 1;
    }

    @Override
    public V get(Object key) {
        for (int i = layers.size() - 1; i >= 0; i--) {
            final V value = layers.get(i).entries().get(key);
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

    /** Not supported, whether or not the key is present, rather than only failing once the entries have been flattened. */
    @Override
    public V remove(Object key) {
        throw new UnsupportedOperationException();
    }

    /** Not supported, to match {@link #remove}. */
    @Override
    public void clear() {
        throw new UnsupportedOperationException();
    }

    @Override
    public int size() {
        return size;
    }

    /**
     * Iterating needs every entry in one place, so this is built on first use, unlike lookups.
     * <p>
     * Warning: executing this will produce and store a flattened copy of the map, so up-to-doubling the memory
     * consumption of the map. Avoid doing unless you're OK with that cost. No copy is made if nothing has been added to the base.
     */
    @Override
    public Set<Entry<K, V>> entrySet() {
        if (layers.isEmpty()) {
            // unmodifiableMap rather than unmodifiableSet, because only the former also stops Entry#setValue
            return Collections.unmodifiableMap(base).entrySet();
        }
        Map<K, V> result = flattened;
        if (result == null) {
            final var all = new HashMap<K, V>(size);
            all.putAll(base);
            for (var layer : layers) {
                all.putAll(layer.entries());
            }
            result = flattened = Collections.unmodifiableMap(all);
        }
        return result.entrySet();
    }
}
