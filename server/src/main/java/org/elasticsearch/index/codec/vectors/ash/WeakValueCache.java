/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.elasticsearch.common.CheckedSupplier;

import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Values shared, by key, for as long as something else holds them. Each is generated once, under its key's lock rather
 * than the map's, so that generating one does not hold up lookups of other keys, and a lookup of a cached value takes no
 * lock. Generating may do I/O, such as reading a learned W^T to quantize it: concurrent first lookups of a key wait for it
 * rather than each doing it. Values are held weakly, and the entry of a released value is removed, so that keys that are
 * not used again, such as the ids of learned projections, do not accumulate.
 * <p>
 * Weak rather than soft references: soft ones would keep unused values until the heap is nearly full, where the
 * real-memory circuit breaker counts them.
 */
final class WeakValueCache<K, V> {

    private final ConcurrentHashMap<K, Entry<K, V>> entries = new ConcurrentHashMap<>();
    private final ReferenceQueue<V> released = new ReferenceQueue<>();

    /**
     * Returns the value for {@code key}, generating it with {@code generator}, which must not return {@code null}, if it is
     * not cached or was released.
     */
    <E extends Exception> V get(K key, CheckedSupplier<V, E> generator) throws E {
        removeReleased();
        while (true) {
            V value = entries.computeIfAbsent(key, Entry::new).get(generator, released);
            if (value != null) {
                return value;
            }
            // the entry was removed, as its value was released, before this lookup locked it: look the key up again
        }
    }

    /** The number of entries, after removing those of released values, for tests. */
    int size() {
        removeReleased();
        return entries.size();
    }

    private void removeReleased() {
        Reference<? extends V> reference;
        while ((reference = released.poll()) != null) {
            @SuppressWarnings("unchecked") // this cache's queue holds only its own references
            ValueRef<K, V> ref = (ValueRef<K, V>) reference;
            synchronized (ref.entry) {
                // unless the value was generated again since
                if (ref.entry.value == ref) {
                    ref.entry.removed = true;
                    entries.remove(ref.entry.key, ref.entry);
                }
            }
        }
    }

    private static final class Entry<K, V> {
        private final K key;
        private volatile ValueRef<K, V> value;
        // guarded by this; set once the entry is removed from the map, so that a lookup that still holds it looks again
        private boolean removed;

        Entry(K key) {
            this.key = key;
        }

        <E extends Exception> V get(CheckedSupplier<V, E> generator, ReferenceQueue<V> released) throws E {
            ValueRef<K, V> ref = value;
            V v = ref == null ? null : ref.get();
            if (v != null) {
                return v;
            }
            synchronized (this) {
                if (removed) {
                    return null;
                }
                ref = value;
                v = ref == null ? null : ref.get();
                if (v == null) {
                    v = Objects.requireNonNull(generator.get());
                    value = new ValueRef<>(this, v, released);
                }
                return v;
            }
        }
    }

    private static final class ValueRef<K, V> extends WeakReference<V> {
        private final Entry<K, V> entry;

        ValueRef(Entry<K, V> entry, V value, ReferenceQueue<V> released) {
            super(value, released);
            this.entry = entry;
        }
    }
}
