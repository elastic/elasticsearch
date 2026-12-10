/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import java.util.concurrent.atomic.AtomicLong;

public final class HashAggregationKeyStats {
    private final AtomicLong totalKeys = new AtomicLong();
    private final AtomicLong totalBytes = new AtomicLong();

    public Tracker newTracker() {
        return new Tracker();
    }

    public final class Tracker {
        private int batchKeys;
        private long batchBytes;

        private Tracker() {}

        void update(int keys, long bytes) {
            if (keys != batchKeys) {
                totalKeys.addAndGet(keys - batchKeys);
                batchKeys = keys;
            }
            if (bytes != batchBytes) {
                totalBytes.addAndGet(bytes - batchBytes);
                batchBytes = bytes;
            }
        }

        void batchEmitted() {
            batchKeys = 0;
            batchBytes = 0;
        }

        long totalKeys() {
            return totalKeys.get();
        }

        long totalBytes() {
            return totalBytes.get();
        }
    }
}
