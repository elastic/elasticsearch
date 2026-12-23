/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

/**
 * Thread-scoped observer notified when a cache entry is actually inserted (not on hits or refused
 * oversized/unservable writes). Used by background dataset warming to record true cache-entry counts.
 */
public interface CacheInsertionObserver {

    ThreadLocal<CacheInsertionObserver> CURRENT = new ThreadLocal<>();

    void onListingInserted();

    void onSchemaInserted();

    void onFooterBytesInserted();

    void onParsedFooterInserted();

    @Nullable
    static CacheInsertionObserver current() {
        return CURRENT.get();
    }

    static Releasable activate(@Nullable CacheInsertionObserver observer) {
        CacheInsertionObserver previous = CURRENT.get();
        if (observer == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(observer);
        }
        return () -> {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    static void recordListingInserted() {
        CacheInsertionObserver observer = CURRENT.get();
        if (observer != null) {
            observer.onListingInserted();
        }
    }

    static void recordSchemaInserted() {
        CacheInsertionObserver observer = CURRENT.get();
        if (observer != null) {
            observer.onSchemaInserted();
        }
    }

    static void recordFooterBytesInserted() {
        CacheInsertionObserver observer = CURRENT.get();
        if (observer != null) {
            observer.onFooterBytesInserted();
        }
    }

    static void recordParsedFooterInserted() {
        CacheInsertionObserver observer = CURRENT.get();
        if (observer != null) {
            observer.onParsedFooterInserted();
        }
    }
}
