/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.analysis.common;

import org.apache.lucene.analysis.synonym.SynonymMap;

import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Node-level interner for {@link SynonymMap}s, so that indices on a node that parse the same rules through the same chain hold
 * one map rather than one each. A map is immutable, so sharing it cannot leak a load or reload of one index into another: each
 * index still owns its analyzer and swaps in whatever map its own rules produce.
 *
 * <p>Values are weakly held, so a map is dropped once no analyzer uses it. Concurrent builds of one key are coalesced: one caller
 * builds while the others wait for its result. A failed build is not cached, and callers waiting on it get its exception.
 */
final class SynonymMapCache {

    private final ConcurrentHashMap<Object, Object> maps = new ConcurrentHashMap<>();
    private final ReferenceQueue<SynonymMap> collected = new ReferenceQueue<>();
    private volatile boolean enabled;

    SynonymMapCache(boolean enabled) {
        this.enabled = enabled;
    }

    /** While disabled every call builds its own map. Maps already handed out stay in use. */
    void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    boolean isEnabled() {
        return enabled;
    }

    /** A map built for {@link #key}, cleared once the map is unreachable. */
    private static final class Built extends WeakReference<SynonymMap> {
        private final Object key;

        Built(Object key, SynonymMap map, ReferenceQueue<SynonymMap> queue) {
            super(map, queue);
            this.key = key;
        }
    }

    /** A build in progress. Waiting callers hold the result strongly through the future. */
    private static final class Building {
        private final CompletableFuture<SynonymMap> future = new CompletableFuture<>();
    }

    @FunctionalInterface
    interface Builder {
        SynonymMap build() throws Exception;
    }

    /**
     * Returns the live map cached under {@code key}, or builds one with {@code builder}. {@code key} must capture everything the
     * map's content depends on.
     */
    SynonymMap getOrBuild(Object key, Builder builder) throws Exception {
        if (enabled == false) {
            return builder.build();
        }
        expungeCollected();
        while (true) {
            Building mine = new Building();
            Object current = maps.compute(key, (k, existing) -> {
                if (existing instanceof Building || (existing instanceof Built built && built.get() != null)) {
                    return existing;
                }
                return mine;
            });
            if (current == mine) {
                return build(key, mine, builder);
            }
            if (current instanceof Built built) {
                SynonymMap map = built.get();
                if (map != null) {
                    return map;
                }
                // Collected after compute() returned it; the next pass replaces it.
                continue;
            }
            try {
                return ((Building) current).future.join();
            } catch (CompletionException e) {
                if (e.getCause() instanceof Exception cause) {
                    throw cause;
                }
                if (e.getCause() instanceof Error error) {
                    throw error;
                }
                throw e;
            }
        }
    }

    private SynonymMap build(Object key, Building mine, Builder builder) throws Exception {
        SynonymMap map;
        try {
            map = builder.build();
        } catch (Throwable t) {
            maps.remove(key, mine);
            mine.future.completeExceptionally(t);
            throw t;
        }
        maps.replace(key, mine, new Built(key, map, collected));
        mine.future.complete(map);
        return map;
    }

    private void expungeCollected() {
        for (Object ref = collected.poll(); ref != null; ref = collected.poll()) {
            Built built = (Built) ref;
            maps.remove(built.key, built);
        }
    }

    /** The number of keys held, including builds in progress and maps not yet expunged after collection. */
    int size() {
        expungeCollected();
        return maps.size();
    }
}
