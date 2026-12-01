/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.elasticsearch.test.ESTestCase;

import java.lang.ref.WeakReference;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class WeakValueCacheTests extends ESTestCase {

    public void testSharesValueWhileHeld() {
        WeakValueCache<String, Object> cache = new WeakValueCache<>();
        AtomicInteger generated = new AtomicInteger();
        Object value = cache.get("a", () -> new Object[] { generated.incrementAndGet() });
        assertThat(cache.get("a", () -> new Object[] { generated.incrementAndGet() }), sameInstance(value));
        assertThat(generated.get(), equalTo(1));
        assertThat(cache.get("b", Object::new), not(sameInstance(value)));
    }

    public void testConcurrentLookupsGenerateOnce() throws Exception {
        WeakValueCache<String, Object> cache = new WeakValueCache<>();
        AtomicInteger generated = new AtomicInteger();
        int threads = between(2, 8);
        Object[] values = new Object[threads];
        runInParallel(threads, i -> values[i] = cache.get("a", () -> {
            generated.incrementAndGet();
            return new Object();
        }));
        assertThat(generated.get(), equalTo(1));
        for (Object value : values) {
            assertThat(value, sameInstance(values[0]));
        }
    }

    /** Once nothing holds a value, its entry is removed, and a later lookup generates the value again. */
    public void testReleasedValueIsRemovedAndGeneratedAgain() throws Exception {
        WeakValueCache<String, Object> cache = new WeakValueCache<>();
        Object value = cache.get("a", Object::new);
        WeakReference<Object> released = new WeakReference<>(value);
        assertThat(cache.size(), equalTo(1));
        value = null;
        assertBusy(() -> {
            System.gc();
            assertThat(released.get(), nullValue());
            assertThat(cache.size(), equalTo(0));
        });

        Object again = cache.get("a", Object::new);
        assertThat(cache.get("a", Object::new), sameInstance(again));
        assertThat(cache.size(), equalTo(1));
    }
}
